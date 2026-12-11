package ring

import (
	"context"
	"flag"
	"fmt"
	mathrand "math/rand"
	"os"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/go-kit/log"
	"github.com/go-kit/log/level"
	"github.com/pkg/errors"
	"github.com/prometheus/client_golang/prometheus"
	"go.uber.org/atomic"

	"github.com/cortexproject/cortex/pkg/ring/kv"
	"github.com/cortexproject/cortex/pkg/util/flagext"
	"github.com/cortexproject/cortex/pkg/util/services"
	utiltimer "github.com/cortexproject/cortex/pkg/util/timer"
)

var (
	errInvalidTokensGeneratorStrategy = errors.New("invalid token generator strategy")
	errNoWaitNeedsMinimizeSpread      = errors.New("tokens-generator-no-wait requires the minimize-spread tokens generator strategy")
	errNoWaitNeedsJoinAfter           = errors.New("tokens-generator-no-wait requires join-after to be longer than 1s")
	errOrderByInstanceIDNeedsNoWait   = errors.New("tokens-generator-order-by-instance-id requires tokens-generator-no-wait")
)

type LifecyclerDelegate interface {
	// OnRingInstanceHeartbeat is called while the instance is updating its heartbeat
	// in the ring.
	OnRingInstanceHeartbeat(lifecycler *Lifecycler, ringDesc *Desc)
}

type DefaultLifecyclerDelegate struct{}

func (d DefaultLifecyclerDelegate) OnRingInstanceHeartbeat(lifecycler *Lifecycler, ringDesc *Desc) {
}

// LifecyclerConfig is the config to build a Lifecycler.
type LifecyclerConfig struct {
	RingConfig Config `yaml:"ring"`

	// Config for the ingester lifecycle control
	NumTokens               int    `yaml:"num_tokens"`
	TokensGeneratorStrategy string `yaml:"tokens_generator_strategy"`

	TokensGeneratorNoWait            bool `yaml:"tokens_generator_no_wait"`
	TokensGeneratorOrderByInstanceID bool `yaml:"tokens_generator_order_by_instance_id"`

	HeartbeatPeriod          time.Duration `yaml:"heartbeat_period"`
	ObservePeriod            time.Duration `yaml:"observe_period"`
	JoinAfter                time.Duration `yaml:"join_after"`
	MinReadyDuration         time.Duration `yaml:"min_ready_duration"`
	InfNames                 []string      `yaml:"interface_names"`
	FinalSleep               time.Duration `yaml:"final_sleep"`
	TokensFilePath           string        `yaml:"tokens_file_path"`
	Zone                     string        `yaml:"availability_zone"`
	UnregisterOnShutdown     bool          `yaml:"unregister_on_shutdown"`
	ReadinessCheckRingHealth bool          `yaml:"readiness_check_ring_health"`

	// For testing, you can override the address and ID of this ingester
	Addr string `yaml:"address" doc:"hidden"`
	Port int    `doc:"hidden"`
	ID   string `doc:"hidden"`

	// Injected internally
	ListenPort int `yaml:"-"`
}

// RegisterFlags adds the flags required to config this to the given FlagSet
func (cfg *LifecyclerConfig) RegisterFlags(f *flag.FlagSet) {
	cfg.RegisterFlagsWithPrefix("", f)
}

// RegisterFlagsWithPrefix adds the flags required to config this to the given FlagSet.
func (cfg *LifecyclerConfig) RegisterFlagsWithPrefix(prefix string, f *flag.FlagSet) {
	cfg.RingConfig.RegisterFlagsWithPrefix(prefix, f)

	// In order to keep backwards compatibility all of these need to be prefixed
	// with "ingester."
	if prefix == "" {
		prefix = "ingester."
	}

	f.IntVar(&cfg.NumTokens, prefix+"num-tokens", 128, "Number of tokens for each ingester.")
	f.StringVar(&cfg.TokensGeneratorStrategy, prefix+"tokens-generator-strategy", randomTokenStrategy, fmt.Sprintf("EXPERIMENTAL: Algorithm used to generate new ring tokens. Supported Values: %s", strings.Join(supportedTokenStrategy, ",")))
	f.BoolVar(&cfg.TokensGeneratorNoWait, prefix+"tokens-generator-no-wait", false, "EXPERIMENTAL: With the minimize-spread strategy, an instance does not wait for the instances of its zone that registered before it. It works out their tokens first and then its own, which gives the same tokens as joining one after the other. An instance must see the instances that registered before it when it takes its tokens, so join-after must be longer than 1s plus the time that a registration takes to reach every instance and the difference between their clocks. From 1s before an instance registers until it has its tokens, the other instances of its zone must not leave the ring, register again, change their tokens, or change from READONLY to ACTIVE. An instance works out the tokens of the instances ahead of it inside its update of the ring, so with a KV store that retries an update when another instance changed the ring in between, a large batch can fail to join. All the instances that join together must have the same value and the same num-tokens.")
	f.BoolVar(&cfg.TokensGeneratorOrderByInstanceID, prefix+"tokens-generator-order-by-instance-id", false, "EXPERIMENTAL: Only with tokens-generator-no-wait. The instances of a zone whose IDs differ only in the ordinal at the end, such as ingester-zone-a-5 and ingester-zone-a-6, take their tokens in the order of the ordinal instead of the order of their registration. A scale-down that removes the highest ordinals then leaves an even ring. An instance whose registration time is half of join-after or more after that of a higher ordinal goes behind it, so the instances of a batch should register less than that half apart. The half is rounded down to whole seconds, as the registration times are, and instances that register in the same second always go in the order of the ordinal. The other half of join-after must also be longer than the time that a registration takes to reach every instance plus the difference between their clocks. An instance with a higher ordinal than the instances that join must not get a new registration time, as registering again or a change from READONLY to ACTIVE gives it, that is less than that half or less than 1s before the earliest of theirs. In return, one with a lower ordinal can get one that is less than that half after the earliest of theirs. The instance ID must end in a '-' and an ordinal without a sign or padding. The instances of a zone that have no tokens must all have the same value and the same join-after, so change either only when every instance of the zone has its tokens and the last one registered longer ago than the new join-after.")
	f.DurationVar(&cfg.HeartbeatPeriod, prefix+"heartbeat-period", 5*time.Second, "Period at which to heartbeat to consul. 0 = disabled.")
	f.DurationVar(&cfg.JoinAfter, prefix+"join-after", 0*time.Second, "Period to wait for a claim from another member; will join automatically after this.")
	f.DurationVar(&cfg.ObservePeriod, prefix+"observe-period", 0*time.Second, "Observe tokens after generating to resolve collisions. Useful when using gossiping ring.")
	f.DurationVar(&cfg.MinReadyDuration, prefix+"min-ready-duration", 15*time.Second, "Minimum duration to wait after the internal readiness checks have passed but before succeeding the readiness endpoint. This is used to slowdown deployment controllers (eg. Kubernetes) after an instance is ready and before they proceed with a rolling update, to give the rest of the cluster instances enough time to receive ring updates.")
	f.DurationVar(&cfg.FinalSleep, prefix+"final-sleep", 30*time.Second, "Duration to sleep for before exiting, to ensure metrics are scraped.")
	f.StringVar(&cfg.TokensFilePath, prefix+"tokens-file-path", "", "File path where tokens are stored. If empty, tokens are not stored at shutdown and restored at startup.")

	hostname, err := os.Hostname()
	if err != nil {
		panic(fmt.Errorf("failed to get hostname %s", err))
	}

	cfg.InfNames = []string{"eth0", "en0"}
	f.Var((*flagext.StringSlice)(&cfg.InfNames), prefix+"lifecycler.interface", "Name of network interface to read address from.")
	f.StringVar(&cfg.Addr, prefix+"lifecycler.addr", "", "IP address to advertise in the ring.")
	f.IntVar(&cfg.Port, prefix+"lifecycler.port", 0, "port to advertise in consul (defaults to server.grpc-listen-port).")
	f.StringVar(&cfg.ID, prefix+"lifecycler.ID", hostname, "ID to register in the ring.")
	f.StringVar(&cfg.Zone, prefix+"availability-zone", "", "The availability zone where this instance is running.")
	f.BoolVar(&cfg.UnregisterOnShutdown, prefix+"unregister-on-shutdown", true, "Unregister from the ring upon clean shutdown. It can be useful to disable for rolling restarts with consistent naming in conjunction with -distributor.extend-writes=false.")
	f.BoolVar(&cfg.ReadinessCheckRingHealth, prefix+"readiness-check-ring-health", true, "When enabled the readiness probe succeeds only after all instances are ACTIVE and healthy in the ring, otherwise only the instance itself is checked. This option should be disabled if in your cluster multiple instances can be rolled out simultaneously, otherwise rolling updates may be slowed down.")
}

func (cfg *LifecyclerConfig) Validate() error {
	if cfg.TokensGeneratorStrategy != "" && !slices.Contains(supportedTokenStrategy, strings.ToLower(cfg.TokensGeneratorStrategy)) {
		return errInvalidTokensGeneratorStrategy
	}

	if cfg.TokensGeneratorOrderByInstanceID && !cfg.TokensGeneratorNoWait {
		return errOrderByInstanceIDNeedsNoWait
	}

	if cfg.TokensGeneratorNoWait {
		if !strings.EqualFold(cfg.TokensGeneratorStrategy, minimizeSpreadTokenStrategy) {
			return errNoWaitNeedsMinimizeSpread
		}
		// An instance must see the instances ahead of it when it takes its tokens, join-after after it
		// registered or later. They registered in the same second at the latest, or less than half of
		// join-after after it with the order by instance ID, so one check covers both orders.
		if cfg.JoinAfter <= time.Second {
			return errNoWaitNeedsJoinAfter
		}
	}

	return nil
}

// Lifecycler is responsible for managing the lifecycle of entries in the ring.
type Lifecycler struct {
	*services.BasicService

	cfg             LifecyclerConfig
	flushTransferer FlushTransferer
	KVStore         kv.Client
	delegate        LifecyclerDelegate

	actorChan    chan func()
	autojoinChan chan struct{}

	// These values are initialised at startup, and never change
	ID       string
	Addr     string
	RingName string
	RingKey  string
	Zone     string

	// Whether to flush if transfer fails on shutdown.
	flushOnShutdown      *atomic.Bool
	unregisterOnShutdown *atomic.Bool

	// Whether to auto join on ring on startup. If set to false, Join should be called.
	autoJoinOnStartup bool

	// We need to remember the ingester state, tokens and registered timestamp just in case the KV store
	// goes away and comes back empty. The state changes during lifecycle of instance.
	stateMtx     sync.RWMutex
	state        InstanceState
	tokenFile    *TokenFile
	registeredAt time.Time

	// Controls the ready-reporting
	readyLock  sync.Mutex
	ready      bool
	readySince time.Time

	// Keeps stats updated at every heartbeat period
	countersLock          sync.RWMutex
	healthyInstancesCount int
	zonesCount            int
	zones                 []string

	lifecyclerMetrics *LifecyclerMetrics
	logger            log.Logger

	tg TokenGenerator
}

func NewLifecyclerWithDelegate(
	cfg LifecyclerConfig,
	flushTransferer FlushTransferer,
	ringName, ringKey string,
	autoJoinOnStartup, flushOnShutdown bool,
	logger log.Logger,
	reg prometheus.Registerer,
	delegate LifecyclerDelegate,
) (*Lifecycler, error) {
	l, err := NewLifecycler(cfg, flushTransferer, ringName, ringKey, autoJoinOnStartup, flushOnShutdown, logger, reg)
	if l != nil {
		l.delegate = delegate
	}
	return l, err
}

// NewLifecycler creates new Lifecycler. It must be started via StartAsync.
func NewLifecycler(
	cfg LifecyclerConfig,
	flushTransferer FlushTransferer,
	ringName, ringKey string,
	autoJoinOnStartup, flushOnShutdown bool,
	logger log.Logger,
	reg prometheus.Registerer,
) (*Lifecycler, error) {
	addr, err := GetInstanceAddr(cfg.Addr, cfg.InfNames, logger)
	if err != nil {
		return nil, err
	}
	port := GetInstancePort(cfg.Port, cfg.ListenPort)
	codec := GetCodec()
	// Suffix all client names with "-lifecycler" to denote this kv client is used by the lifecycler
	store, err := kv.NewClient(
		cfg.RingConfig.KVStore,
		codec,
		kv.RegistererWithKVName(reg, ringName+"-lifecycler"),
		logger,
	)
	if err != nil {
		return nil, err
	}

	zone := cfg.Zone

	// We do allow a nil FlushTransferer, but to keep the ring logic easier we assume
	// it's always set, so we use a noop FlushTransferer
	if flushTransferer == nil {
		flushTransferer = NewNoopFlushTransferer()
	}

	tg := NewRandomTokenGenerator()

	if strings.EqualFold(cfg.TokensGeneratorStrategy, minimizeSpreadTokenStrategy) {
		tg = NewMinimizeSpreadTokenGenerator()
		if cfg.TokensGeneratorNoWait {
			if cfg.TokensGeneratorOrderByInstanceID {
				if _, _, ok := instanceOrdinal(cfg.ID); !ok {
					return nil, fmt.Errorf("tokens-generator-order-by-instance-id: the instance ID %q does not end in a '-' and an ordinal without a sign or padding", cfg.ID)
				}
			}
			tg = NewMinimizeSpreadNoWaitTokenGenerator(cfg.TokensGeneratorOrderByInstanceID, cfg.JoinAfter)
		}
	}

	l := &Lifecycler{
		cfg:                  cfg,
		flushTransferer:      flushTransferer,
		KVStore:              store,
		Addr:                 fmt.Sprintf("%s:%d", addr, port),
		ID:                   cfg.ID,
		RingName:             ringName,
		RingKey:              ringKey,
		autoJoinOnStartup:    autoJoinOnStartup,
		flushOnShutdown:      atomic.NewBool(flushOnShutdown),
		unregisterOnShutdown: atomic.NewBool(cfg.UnregisterOnShutdown),
		Zone:                 zone,
		actorChan:            make(chan func()),
		autojoinChan:         make(chan struct{}, 1),
		state:                PENDING,
		tokenFile:            &TokenFile{PreviousState: ACTIVE},
		lifecyclerMetrics:    NewLifecyclerMetrics(ringName, reg),
		logger:               logger,
		tg:                   tg,
		delegate:             &DefaultLifecyclerDelegate{},
	}

	l.lifecyclerMetrics.tokensToOwn.Set(float64(cfg.NumTokens))

	l.BasicService = services.
		NewBasicService(nil, l.loop, l.stopping).
		WithName(fmt.Sprintf("%s ring lifecycler", ringName))

	return l, nil
}

// CheckReady is used to rate limit the number of ingesters that can be coming or
// going at any one time, by only returning true if all ingesters are active.
// The state latches: once we have gone ready we don't go un-ready
func (i *Lifecycler) CheckReady(ctx context.Context) error {
	i.readyLock.Lock()
	defer i.readyLock.Unlock()

	if i.ready {
		return nil
	}

	if err := i.checkRingHealthForReadiness(ctx); err != nil {
		// Reset the min ready duration counter.
		i.readySince = time.Time{}

		return err
	}

	// Honor the min ready duration. The duration counter start after all readiness checks have
	// passed.
	if i.readySince.IsZero() {
		i.readySince = time.Now()
	}
	if time.Since(i.readySince) < i.cfg.MinReadyDuration {
		return fmt.Errorf("waiting for %v after being ready", i.cfg.MinReadyDuration)
	}

	i.ready = true
	return nil
}

func (i *Lifecycler) checkRingHealthForReadiness(ctx context.Context) error {
	// Ensure the instance holds some tokens.
	if len(i.getTokens()) == 0 {
		return fmt.Errorf("this instance owns no tokens")
	}

	// If ring health checking is enabled we make sure all instances in the ring are ACTIVE and healthy,
	// otherwise we just check this instance, and we read only this instance when the KV store can.
	var (
		desc any
		err  error
	)
	if i.cfg.ReadinessCheckRingHealth {
		desc, err = i.KVStore.Get(ctx, i.RingKey)
	} else {
		desc, err = i.KVStore.GetInstance(ctx, i.RingKey, i.ID)
	}
	if err != nil {
		level.Error(i.logger).Log("msg", "error talking to the KV store", "ring", i.RingName, "err", err)
		return fmt.Errorf("error talking to the KV store: %s", err)
	}

	ringDesc, ok := desc.(*Desc)
	if !ok || ringDesc == nil {
		return fmt.Errorf("no ring returned from the KV store")
	}

	if i.cfg.ReadinessCheckRingHealth {
		if err := ringDesc.IsReady(i.KVStore.LastUpdateTime(i.RingKey), i.cfg.RingConfig.HeartbeatTimeout); err != nil {
			level.Warn(i.logger).Log("msg", "found an existing instance(s) with a problem in the ring, "+
				"this instance cannot become ready until this problem is resolved. "+
				"The /ring http endpoint on the distributor (or single binary) provides visibility into the ring.",
				"ring", i.RingName, "err", err)
			return err
		}
	} else {
		instance, ok := ringDesc.Ingesters[i.ID]
		if !ok {
			return fmt.Errorf("instance %s not found in the ring", i.ID)
		}

		// The read above just observed this instance, so the heartbeat age is measured from now.
		// GetInstance might not refresh LastUpdateTime, which can then be older, or unset,
		// and it would make an expired heartbeat look healthy.
		if err := instance.IsReady(time.Now(), i.cfg.RingConfig.HeartbeatTimeout); err != nil {
			return err
		}
	}

	return nil
}

// GetState returns the state of this ingester.
func (i *Lifecycler) GetState() InstanceState {
	i.stateMtx.RLock()
	defer i.stateMtx.RUnlock()
	return i.state
}

func (i *Lifecycler) setState(state InstanceState) {
	i.stateMtx.Lock()
	defer i.stateMtx.Unlock()
	level.Info(i.logger).Log("msg", "set state", "old_state", i.state, "new_state", state)
	i.state = state
}

func (i *Lifecycler) sendToLifecyclerLoop(fn func()) error {
	sc := i.ServiceContext()
	if sc == nil {
		return errors.New("lifecycler not running")
	}

	select {
	case <-sc.Done():
		return errors.New("lifecycler not running")
	case i.actorChan <- fn:
		return nil
	}
}

// ChangeState of the ingester, for use off of the loop() goroutine.
func (i *Lifecycler) ChangeState(ctx context.Context, state InstanceState) error {
	errCh := make(chan error)
	fn := func() {
		errCh <- i.changeState(ctx, state)
	}

	if err := i.sendToLifecyclerLoop(fn); err != nil {
		return err
	}
	return <-errCh
}

func (i *Lifecycler) getTokens() Tokens {
	i.stateMtx.RLock()
	defer i.stateMtx.RUnlock()
	return i.tokenFile.Tokens
}

func (i *Lifecycler) setTokens(tokens Tokens) {
	i.lifecyclerMetrics.tokensOwned.Set(float64(len(tokens)))

	i.stateMtx.Lock()
	defer i.stateMtx.Unlock()

	i.tokenFile.Tokens = tokens
	if i.cfg.TokensFilePath != "" {
		if err := i.tokenFile.StoreToFile(i.cfg.TokensFilePath); err != nil {
			level.Error(i.logger).Log("msg", "error storing tokens to disk", "path", i.cfg.TokensFilePath, "err", err)
		}
	}
}

func (i *Lifecycler) getPreviousState() InstanceState {
	i.stateMtx.RLock()
	defer i.stateMtx.RUnlock()
	return i.tokenFile.PreviousState
}

func (i *Lifecycler) setPreviousState(state InstanceState) {
	i.stateMtx.Lock()
	defer i.stateMtx.Unlock()

	if !(state == ACTIVE || state == READONLY) { //nolint:staticcheck
		level.Error(i.logger).Log("msg", "cannot store unsupported state to disk", "new_state", state, "old_state", i.tokenFile.PreviousState)
		return
	}

	i.tokenFile.PreviousState = state
	if i.cfg.TokensFilePath != "" {
		if err := i.tokenFile.StoreToFile(i.cfg.TokensFilePath); err != nil {
			level.Error(i.logger).Log("msg", "error storing state to disk", "path", i.cfg.TokensFilePath, "err", err)
		} else {
			level.Info(i.logger).Log("msg", "saved state to disk", "state", state, "path", i.cfg.TokensFilePath)
		}
	}
}

func (i *Lifecycler) loadTokenFile() (*TokenFile, error) {

	t, err := LoadTokenFile(i.cfg.TokensFilePath)
	if err != nil {
		return nil, err
	}

	i.stateMtx.Lock()
	defer i.stateMtx.Unlock()

	i.tokenFile = t
	level.Info(i.logger).Log("msg", "loaded token file", "state", i.tokenFile.PreviousState, "num_tokens", len(i.tokenFile.Tokens), "path", i.cfg.TokensFilePath)
	return i.tokenFile, nil
}

func (i *Lifecycler) getRegisteredAt() time.Time {
	i.stateMtx.RLock()
	defer i.stateMtx.RUnlock()
	return i.registeredAt
}

func (i *Lifecycler) setRegisteredAt(registeredAt time.Time) {
	i.stateMtx.Lock()
	defer i.stateMtx.Unlock()
	i.registeredAt = registeredAt
}

// getRenewedAt returns when the instance last renewed its tokens, zero if never. It's kept
// in the tokens file, so it survives a restart that removes the instance from the ring.
func (i *Lifecycler) getRenewedAt() time.Time {
	if ts := i.renewedTimestamp(); ts != 0 {
		return time.Unix(ts, 0)
	}
	return time.Time{}
}

func (i *Lifecycler) setRenewedAt(renewedAt time.Time) {
	i.stateMtx.Lock()
	defer i.stateMtx.Unlock()

	i.tokenFile.RenewedTimestamp = 0
	if !renewedAt.IsZero() {
		i.tokenFile.RenewedTimestamp = renewedAt.Unix()
	}
	if i.cfg.TokensFilePath != "" {
		if err := i.tokenFile.StoreToFile(i.cfg.TokensFilePath); err != nil {
			level.Error(i.logger).Log("msg", "error storing renewed timestamp to disk", "path", i.cfg.TokensFilePath, "err", err)
		}
	}
}

// renewedTimestamp returns the instance's renewed timestamp as stored in the ring.
func (i *Lifecycler) renewedTimestamp() int64 {
	i.stateMtx.RLock()
	defer i.stateMtx.RUnlock()
	return i.tokenFile.RenewedTimestamp
}

// addToRing adds or replaces this instance's entry in the ring from its local state:
// state, registered and renewed timestamps. Update the local state before calling it.
// Use it instead of Desc.AddIngester, which leaves the renewed timestamp unset.
func (i *Lifecycler) addToRing(ringDesc *Desc, tokens []uint32) InstanceDesc {
	instanceDesc := ringDesc.AddIngester(i.ID, i.Addr, i.Zone, tokens, i.GetState(), i.getRegisteredAt())
	instanceDesc.RenewedTimestamp = i.renewedTimestamp()
	ringDesc.Ingesters[i.ID] = instanceDesc
	return instanceDesc
}

// ClaimTokensFor takes all the tokens for the supplied ingester and assigns them to this ingester.
//
// For this method to work correctly (especially when using gossiping), source ingester (specified by
// ingesterID) must be in the LEAVING state, otherwise ring's merge function may detect token conflict and
// assign token to the wrong ingester. While we could check for that state here, when this method is called,
// transfers have already finished -- it's better to check for this *before* transfers start.
func (i *Lifecycler) ClaimTokensFor(ctx context.Context, ingesterID string) error {
	errCh := make(chan error)

	fn := func() {
		var tokens Tokens

		claimTokens := func(in any) (out any, retry bool, err error) {
			ringDesc, ok := in.(*Desc)
			if !ok || ringDesc == nil {
				return nil, false, fmt.Errorf("cannot claim tokens in an empty ring")
			}

			tokens = ringDesc.ClaimTokens(ingesterID, i.ID)
			// update timestamp to give gossiping client a chance register ring change.
			ing := ringDesc.Ingesters[i.ID]
			ing.Timestamp = time.Now().Unix()

			// Tokens of the leaving ingester may have been generated by an older version which
			// doesn't guarantee sorted tokens, so we enforce sorting here.
			sort.Sort(tokens)
			ing.Tokens = tokens

			ringDesc.Ingesters[i.ID] = ing
			return ringDesc, true, nil
		}

		if err := i.KVStore.CAS(ctx, i.RingKey, claimTokens); err != nil {
			level.Error(i.logger).Log("msg", "Failed to write to the KV store", "ring", i.RingName, "err", err)
		}

		i.setTokens(tokens)
		errCh <- nil
	}

	if err := i.sendToLifecyclerLoop(fn); err != nil {
		return err
	}
	return <-errCh
}

// HealthyInstancesCount returns the number of healthy instances for the Write operation
// in the ring, updated during the last heartbeat period.
func (i *Lifecycler) HealthyInstancesCount() int {
	i.countersLock.RLock()
	defer i.countersLock.RUnlock()

	return i.healthyInstancesCount
}

// ZonesCount returns the number of zones for which there's at least 1 instance registered
// in the ring.
func (i *Lifecycler) ZonesCount() int {
	i.countersLock.RLock()
	defer i.countersLock.RUnlock()

	return i.zonesCount
}

// Zones returns the zones for which there's at least 1 instance registered
// in the ring.
func (i *Lifecycler) Zones() []string {
	i.countersLock.RLock()
	defer i.countersLock.RUnlock()

	return i.zones
}

// Join trigger the instance to join the ring, if autoJoinOnStartup is set to false.
func (i *Lifecycler) Join() {
	select {
	case i.autojoinChan <- struct{}{}:
	default:
		level.Warn(i.logger).Log("msg", "join was called more than one time", "ring", i.RingName)
	}
}

func (i *Lifecycler) loop(ctx context.Context) error {
	joined := false
	// First, see if we exist in the cluster, update our state to match if we do,
	// and add ourselves (without tokens) if we don't.
	addedInRing, err := i.initRing(context.Background())
	if err != nil {
		return errors.Wrapf(err, "failed to join the ring %s", i.RingName)
	}

	// We do various period tasks
	var autoJoinTimer *time.Timer
	var autoJoinAfter <-chan time.Time
	var observeTimer *time.Timer
	var observeChan <-chan time.Time

	setAutoJoinAfter := func(d time.Duration) {
		if autoJoinTimer == nil {
			autoJoinTimer = time.NewTimer(d)
		} else {
			utiltimer.ResetTimer(autoJoinTimer, d)
		}
		autoJoinAfter = autoJoinTimer.C
	}

	setObserveAfter := func(d time.Duration) {
		if observeTimer == nil {
			observeTimer = time.NewTimer(d)
		} else {
			utiltimer.ResetTimer(observeTimer, d)
		}
		observeChan = observeTimer.C
	}

	defer utiltimer.StopAndDrainTimer(autoJoinTimer)
	defer utiltimer.StopAndDrainTimer(observeTimer)

	if i.autoJoinOnStartup {
		setAutoJoinAfter(i.cfg.JoinAfter)
	}

	var heartbeatTickerChan <-chan time.Time
	startHeartbeat := func() {
		if uint64(i.cfg.HeartbeatPeriod) > 0 {
			heartbeatTicker := time.NewTicker(i.cfg.HeartbeatPeriod)
			heartbeatTicker.Stop()
			// We are jittering for at least half of the time and max the time of the heartbeat.
			// If we jitter too soon, we can have problems of concurrency with autoJoin leaving the instance on ACTIVE without tokens
			time.AfterFunc(time.Duration(uint64(i.cfg.HeartbeatPeriod/2)+uint64(mathrand.Int63())%uint64(i.cfg.HeartbeatPeriod/2)), func() {
				i.heartbeat(ctx)
				heartbeatTicker.Reset(i.cfg.HeartbeatPeriod)
			})
			defer heartbeatTicker.Stop()

			heartbeatTickerChan = heartbeatTicker.C
		}
	}
	if addedInRing {
		startHeartbeat()
	}

	for {
		select {
		case <-i.autojoinChan:
			setAutoJoinAfter(i.cfg.JoinAfter)
		case <-autoJoinAfter:
			if joined {
				continue
			}
			joined = true
			level.Debug(i.logger).Log("msg", "JoinAfter expired", "ring", i.RingName)
			// Will only fire once, after auto join timeout.  If we haven't entered "JOINING" state,
			// then pick some tokens and enter ACTIVE state.
			if i.GetState() == PENDING {
				level.Info(i.logger).Log("msg", "auto-joining cluster after timeout", "ring", i.RingName)

				if i.cfg.ObservePeriod > 0 {
					// let's observe the ring. By using JOINING state, this ingester will be ignored by LEAVING
					// ingesters, but we also signal that it is not fully functional yet.
					if err := i.autoJoin(context.Background(), JOINING, addedInRing); err != nil {
						return errors.Wrapf(err, "failed to pick tokens in the KV store, ring: %s", i.RingName)
					}

					level.Info(i.logger).Log("msg", "observing tokens before going ACTIVE", "ring", i.RingName)
					setObserveAfter(i.cfg.ObservePeriod)
				} else {
					if err := i.autoJoin(context.Background(), i.getPreviousState(), addedInRing); err != nil {
						return errors.Wrapf(err, "failed to pick tokens in the KV store, ring: %s, state: %s", i.RingName, i.getPreviousState())
					}
				}

				if !addedInRing {
					startHeartbeat()
				}
			}

		case <-observeChan:
			// if observeChan is nil, this case is ignored. We keep updating observeChan while observing the ring.
			// When observing is done, observeChan is set to nil.

			observeChan = nil
			utiltimer.StopAndDrainTimer(observeTimer)
			if s := i.GetState(); s != JOINING {
				level.Error(i.logger).Log("msg", "unexpected state while observing tokens", "state", s, "ring", i.RingName)
			}

			if i.verifyTokens(context.Background()) {
				level.Info(i.logger).Log("msg", "token verification successful", "ring", i.RingName)

				err := i.changeState(context.Background(), i.getPreviousState())
				if err != nil {
					level.Error(i.logger).Log("msg", "failed to set state", "ring", i.RingName, "state", i.getPreviousState(), "err", err)
				}

				if !addedInRing {
					startHeartbeat()
				}
			} else {
				level.Info(i.logger).Log("msg", "token verification failed, observing", "ring", i.RingName)
				// keep observing
				setObserveAfter(i.cfg.ObservePeriod)
			}

		case <-heartbeatTickerChan:
			i.heartbeat(ctx)
		case f := <-i.actorChan:
			f()

		case <-ctx.Done():
			level.Info(i.logger).Log("msg", "lifecycler loop() exited gracefully", "ring", i.RingName)
			return nil
		}
	}
}

func (i *Lifecycler) heartbeat(ctx context.Context) {
	i.lifecyclerMetrics.consulHeartbeats.Inc()
	ctx, cancel := context.WithTimeout(ctx, i.cfg.HeartbeatPeriod)
	defer cancel()
	if err := i.updateConsul(ctx); err != nil {
		level.Error(i.logger).Log("msg", "failed to write to the KV store, sleeping", "ring", i.RingName, "err", err)
	}
}

// Shutdown the lifecycle.  It will:
// - send chunks to another ingester, if it can.
// - otherwise, flush chunks to the chunk store.
// - remove config from Consul.
func (i *Lifecycler) stopping(runningError error) error {
	if runningError != nil {
		// previously lifecycler just called os.Exit (from loop method)...
		// now it stops more gracefully, but also without doing any cleanup
		return nil
	}

	heartbeatTickerStop, heartbeatTickerChan := newDisableableTicker(i.cfg.HeartbeatPeriod)
	defer heartbeatTickerStop()

	// save current state into file
	if i.cfg.TokensFilePath != "" {
		currentState := i.GetState()
		i.setPreviousState(currentState)
	}

	// We dont need to mark us as leaving if READONLY. There is not request sent to us.
	// Also important to avoid this change so we dont have resharding(for querier) happen when READONLY restart as we extended shard on READONLY but not on LEAVING
	// Query also keeps calling pods on LEAVING or JOINING not causing any difference if left on READONLY
	if i.GetState() != READONLY {
		// Mark ourselved as Leaving so no more samples are send to us.
		err := i.changeState(context.Background(), LEAVING)
		if err != nil {
			level.Error(i.logger).Log("msg", "failed to set state to LEAVING", "ring", i.RingName, "err", err)
		}
	}

	// Do the transferring / flushing on a background goroutine so we can continue
	// to heartbeat to consul.
	done := make(chan struct{})
	go func() {
		i.processShutdown(context.Background())
		close(done)
	}()

heartbeatLoop:
	for {
		select {
		case <-heartbeatTickerChan:
			i.lifecyclerMetrics.consulHeartbeats.Inc()
			if err := i.updateConsul(context.Background()); err != nil {
				level.Error(i.logger).Log("msg", "failed to write to the KV store, sleeping", "ring", i.RingName, "err", err)
			}

		case <-done:
			break heartbeatLoop
		}
	}

	if i.ShouldUnregisterOnShutdown() {
		if err := i.unregister(context.Background()); err != nil {
			return errors.Wrapf(err, "failed to unregister from the KV store, ring: %s", i.RingName)
		}
		level.Info(i.logger).Log("msg", "instance removed from the KV store", "ring", i.RingName)
	}

	return nil
}

// initRing is the first thing we do when we start. It:
// - add an ingester entry to the ring
// - copies out our state and tokens if they exist
func (i *Lifecycler) initRing(ctx context.Context) (bool, error) {
	var (
		ringDesc       *Desc
		tokensFromFile Tokens
		err            error
	)
	addedInRing := true

	if i.cfg.TokensFilePath != "" {
		tokenFile, err := i.loadTokenFile()
		if err != nil && !os.IsNotExist(err) {
			level.Error(i.logger).Log("msg", "error loading tokens and previous state from file", "err", err)
		}

		if tokenFile != nil {
			tokensFromFile = tokenFile.Tokens
		}
	} else {
		level.Info(i.logger).Log("msg", "not loading tokens from file, tokens file path is empty")
	}

	err = i.KVStore.CAS(ctx, i.RingKey, func(in any) (out any, retry bool, err error) {
		if in == nil {
			ringDesc = NewDesc()
		} else {
			ringDesc = in.(*Desc)
		}

		instanceDesc, ok := ringDesc.Ingesters[i.ID]
		if !ok {
			// The instance doesn't exist in the ring, so it's safe to set the registered timestamp
			// as of now.
			registeredAt := time.Now()
			i.setRegisteredAt(registeredAt)

			// We use the tokens from the file only if it does not exist in the ring yet.
			if len(tokensFromFile) > 0 {
				level.Info(i.logger).Log("msg", "adding tokens from file", "num_tokens", len(tokensFromFile))
				if len(tokensFromFile) >= i.cfg.NumTokens && i.autoJoinOnStartup {
					i.setState(i.getPreviousState())
					state := i.GetState()
					i.addToRing(ringDesc, tokensFromFile)
					level.Info(i.logger).Log("msg", "auto join on startup, adding with token and state", "ring", i.RingName, "state", state)
					return ringDesc, true, nil
				}
				i.setTokens(tokensFromFile)
				// Do not return ring to CAS call since instance has not been added to ring yet.
				addedInRing = false
				return nil, true, nil
			}

			// Either we are a new ingester, or consul must have restarted
			level.Info(i.logger).Log("msg", "instance not found in ring, adding with no tokens", "ring", i.RingName)
			i.addToRing(ringDesc, []uint32{})
			return ringDesc, true, nil
		}

		// The instance already exists in the ring, so we can't change the registered timestamp (even if it's zero)
		// but we need to update the local state accordingly.
		i.setRegisteredAt(instanceDesc.GetRegisteredAt())
		// The ring is authoritative, but an entry written by a version without the renewed
		// timestamp has none, so keep the one from the tokens file then.
		if renewedAt := instanceDesc.GetRenewedAt(); !renewedAt.IsZero() {
			i.setRenewedAt(renewedAt)
		}

		// If the ingester is in the JOINING state this means it crashed due to
		// a failed token transfer or some other reason during startup. We want
		// to set it back to PENDING in order to start the lifecycle from the
		// beginning.
		if instanceDesc.State == JOINING {
			level.Warn(i.logger).Log("msg", "instance found in ring as JOINING, setting to PENDING",
				"ring", i.RingName)
			instanceDesc.State = PENDING
			return ringDesc, true, nil
		}

		// An instance registered in the ring without tokens owns no part of the ring, so
		// it can neither receive writes nor pass its readiness check. Unless it is
		// PENDING it will also never run autoJoin to acquire tokens (see loop()), so it
		// stays unusable for as long as the process lives. Reset it to PENDING in order
		// to start the lifecycle from the beginning.
		if len(instanceDesc.Tokens) == 0 && instanceDesc.State != PENDING {
			level.Warn(i.logger).Log("msg", "instance found in ring without tokens, setting to PENDING",
				"ring", i.RingName, "state", instanceDesc.State)
			if instanceDesc.State == READONLY {
				i.setPreviousState(READONLY)
			}
			instanceDesc.State = PENDING
			instanceDesc.Timestamp = time.Now().Unix()
			ringDesc.Ingesters[i.ID] = instanceDesc
			return ringDesc, true, nil
		}

		// If the ingester failed to clean its ring entry up in can leave its state in LEAVING
		// OR unregister_on_shutdown=false
		// if autoJoinOnStartup, move it into previous state based on token file (default: ACTIVE)
		// to ensure the ingester joins the ring. else set to PENDING
		if instanceDesc.State == LEAVING && len(instanceDesc.Tokens) != 0 {
			if i.autoJoinOnStartup {
				instanceDesc.State = i.getPreviousState()
			} else {
				instanceDesc.State = PENDING
			}
		}

		// We exist in the ring, so assume the ring is right and copy out tokens & state out of there.
		i.setState(instanceDesc.State)
		tokens, _ := ringDesc.TokensFor(i.ID)
		i.setTokens(tokens)

		level.Info(i.logger).Log("msg", "existing entry found in ring", "state", i.GetState(), "tokens", len(tokens), "ring", i.RingName)

		// Update the address if it has changed
		instanceDesc.Addr = i.Addr

		// Update the ring if the instance has been changed and the heartbeat is disabled.
		// We dont need to update KV here when heartbeat is enabled as this info will eventually be update on KV
		// on the next heartbeat
		if i.cfg.HeartbeatPeriod == 0 && !instanceDesc.Equal(ringDesc.Ingesters[i.ID]) {
			// Update timestamp to give gossiping client a chance register ring change.
			instanceDesc.Timestamp = time.Now().Unix()
			ringDesc.Ingesters[i.ID] = instanceDesc
			return ringDesc, true, nil
		}

		// we haven't modified the ring, don't try to store it.
		return nil, true, nil
	})

	// Update counters
	if err == nil {
		i.updateCounters(ringDesc)
	}

	return addedInRing, err
}

func (i *Lifecycler) RenewTokens(ratio float64, ctx context.Context) {
	if ratio > 1 {
		ratio = 1
	}
	err := i.KVStore.CAS(ctx, i.RingKey, func(in any) (out any, retry bool, err error) {
		if in == nil {
			return in, false, nil
		}

		ringDesc := in.(*Desc)
		_, ok := ringDesc.Ingesters[i.ID]

		if !ok {
			return in, false, nil
		}

		tokensToBeRenewed := int(float64(i.cfg.NumTokens) * ratio)
		ringTokens, _ := ringDesc.TokensFor(i.ID)

		// Removing random tokens
		for range tokensToBeRenewed {
			if len(ringTokens) == 0 {
				break
			}
			index := mathrand.Int() % len(ringTokens)
			ringTokens = append(ringTokens[:index], ringTokens[index+1:]...)
		}

		needTokens := i.cfg.NumTokens - len(ringTokens)
		level.Info(i.logger).Log("msg", "renewing new tokens", "count", needTokens, "ring", i.RingName)
		i.addToRing(ringDesc, ringTokens)
		newTokens := i.tg.GenerateTokens(ringDesc, i.ID, i.Zone, needTokens, true, true)

		ringTokens = append(ringTokens, newTokens...)
		sort.Sort(ringTokens)

		// Mark the instance as renewed. For the lookback period, shuffle sharding with
		// lookback then keeps including the previous owners of its new tokens' ranges, as
		// for a newly registered instance, and includes it in every subring, since it may
		// still hold data of the tenants whose subring it left.
		//
		// The local state is updated before the CAS commits: the heartbeat writes the
		// renewed timestamp from it, so updating it afterwards would let a heartbeat in
		// between revert it in the ring. A retry only moves it to a later time, and if the
		// CAS fails the instance is just included in more subrings than needed.
		i.setRenewedAt(time.Now())
		i.addToRing(ringDesc, ringTokens)
		i.setTokens(ringTokens)
		return ringDesc, true, nil
	})

	if err != nil {
		level.Error(i.logger).Log("msg", "failed to regenerate tokens", "ring", i.RingName, "err", err)
	}
}

// Verifies that tokens that this ingester has registered to the ring still belong to it.
// Gossiping ring may change the ownership of tokens in case of conflicts.
// If ingester doesn't own its tokens anymore, this method generates new tokens and puts them to the ring.
func (i *Lifecycler) verifyTokens(ctx context.Context) bool {
	result := false

	err := i.KVStore.CAS(ctx, i.RingKey, func(in any) (out any, retry bool, err error) {
		var ringDesc *Desc
		if in == nil {
			ringDesc = NewDesc()
		} else {
			ringDesc = in.(*Desc)
		}

		// At this point, we should have the same tokens as we have registered before
		ringTokens, _ := ringDesc.TokensFor(i.ID)

		if !i.compareTokens(ringTokens) {
			// uh, oh... our tokens are not our anymore. Let's try new ones.
			needTokens := i.cfg.NumTokens - len(ringTokens)

			level.Info(i.logger).Log("msg", "generating new tokens", "count", needTokens, "ring", i.RingName)
			newTokens := i.tg.GenerateTokens(ringDesc, i.ID, i.Zone, needTokens, true, false)

			ringTokens = append(ringTokens, newTokens...)
			sort.Sort(ringTokens)

			i.addToRing(ringDesc, ringTokens)

			i.setTokens(ringTokens)

			return ringDesc, true, nil
		}

		// all is good, this ingester owns its tokens
		result = true
		return nil, true, nil
	})

	if err != nil {
		level.Error(i.logger).Log("msg", "failed to verify tokens", "ring", i.RingName, "err", err)
		return false
	}

	return result
}

func (i *Lifecycler) compareTokens(fromRing Tokens) bool {
	sort.Sort(fromRing)

	tokens := i.getTokens()
	sort.Sort(tokens)

	if len(tokens) != len(fromRing) {
		return false
	}

	for i := range tokens {
		if tokens[i] != fromRing[i] {
			return false
		}
	}
	return true
}

// autoJoin selects random tokens & moves state to targetState
func (i *Lifecycler) autoJoin(ctx context.Context, targetState InstanceState, alreadyInRing bool) error {
	var ringDesc *Desc

	err := i.KVStore.CAS(ctx, i.RingKey, func(in any) (out any, retry bool, err error) {
		if in == nil {
			ringDesc = NewDesc()
		} else {
			ringDesc = in.(*Desc)
		}

		// At this point, we should not have any tokens, and we should be in PENDING state.
		// Need to make sure we didn't change the num of tokens configured
		myTokens, _ := ringDesc.TokensFor(i.ID)
		if !alreadyInRing {
			myTokens = i.getTokens()
		}
		needTokens := i.cfg.NumTokens - len(myTokens)

		if needTokens == 0 && myTokens.Equals(i.getTokens()) {
			// Tokens have been verified. No need to change them.
			i.setState(targetState)
			state := i.GetState()
			i.addToRing(ringDesc, i.getTokens())
			level.Info(i.logger).Log("msg", "auto joined with existing tokens", "ring", i.RingName, "state", state)
			return ringDesc, true, nil
		}

		newTokens := i.tg.GenerateTokens(ringDesc, i.ID, i.Zone, needTokens, false, false)
		if len(newTokens) != needTokens {
			// Leave the instance in its current state: it still owns no tokens. Moving it
			// to targetState here would let a concurrent heartbeat persist a tokenless
			// instance in targetState, and on the next startup initRing adopts that state
			// from the ring. Since autoJoin only runs while the instance is PENDING, the
			// instance would then never be able to acquire tokens again.
			level.Warn(i.logger).Log("msg", "retrying generate tokens")
			return ringDesc, true, errors.New("could not generate tokens")
		}

		myTokens = append(myTokens, newTokens...)
		sort.Sort(myTokens)
		i.setTokens(myTokens)

		i.setState(targetState)
		state := i.GetState()
		i.addToRing(ringDesc, i.getTokens())
		level.Info(i.logger).Log("msg", "auto joined with new tokens", "ring", i.RingName, "state", state)

		return ringDesc, true, nil
	})

	// Update counters
	if err == nil {
		i.updateCounters(ringDesc)
	}

	return err
}

// updateConsul updates our entries in consul, heartbeating and dealing with
// consul restarts.
func (i *Lifecycler) updateConsul(ctx context.Context) error {
	var ringDesc *Desc

	err := i.KVStore.CAS(ctx, i.RingKey, func(in any) (out any, retry bool, err error) {
		if in == nil {
			ringDesc = NewDesc()
		} else {
			ringDesc = in.(*Desc)
		}

		instanceDesc, ok := ringDesc.Ingesters[i.ID]
		if !ok {
			// consul must have restarted
			level.Info(i.logger).Log("msg", "found empty ring, inserting tokens", "ring", i.RingName)
			i.addToRing(ringDesc, i.getTokens())
		} else {
			instanceDesc.Timestamp = time.Now().Unix()
			instanceDesc.State = i.GetState()
			instanceDesc.Addr = i.Addr
			instanceDesc.Zone = i.Zone
			instanceDesc.RegisteredTimestamp = i.getRegisteredAt().Unix()
			instanceDesc.RenewedTimestamp = i.renewedTimestamp()
			ringDesc.Ingesters[i.ID] = instanceDesc
		}
		i.delegate.OnRingInstanceHeartbeat(i, ringDesc)

		return ringDesc, true, nil
	})

	// Update counters
	if err == nil {
		i.updateCounters(ringDesc)
	}

	return err
}

// changeState updates consul with state transitions for us.  NB this must be
// called from loop()!  Use ChangeState for calls from outside of loop().
func (i *Lifecycler) changeState(ctx context.Context, state InstanceState) error {
	currState := i.GetState()
	// Only the following state transitions can be triggered externally
	//nolint:staticcheck
	if !((currState == PENDING && state == JOINING) ||
		(currState == JOINING && state == PENDING) ||
		(currState == JOINING && state == ACTIVE) ||
		(currState == JOINING && state == READONLY) ||
		(currState == PENDING && state == ACTIVE) || // triggered by autoJoin
		(currState == PENDING && state == READONLY) || // triggered by autoJoin
		(currState == ACTIVE && state == LEAVING) || // triggered by shutdown
		(currState == ACTIVE && state == READONLY) || // triggered by ingester mode
		(currState == READONLY && state == ACTIVE) || // triggered by ingester mode
		(currState == READONLY && state == LEAVING)) { // triggered by shutdown
		return fmt.Errorf("changing instance state from %v -> %v is disallowed", currState, state)
	}

	level.Info(i.logger).Log("msg", "changing instance state from", "old_state", currState, "new_state", state, "ring", i.RingName)
	i.setState(state)

	//The instances is rejoining the ring. It should reset its registered time.
	if currState == READONLY && state == ACTIVE {
		registeredAt := time.Now()
		i.setRegisteredAt(registeredAt)
	}
	return i.updateConsul(ctx)
}

func (i *Lifecycler) updateCounters(ringDesc *Desc) {
	healthyInstancesCount := 0
	zonesMap := map[string]struct{}{}

	if ringDesc != nil {
		lastUpdated := i.KVStore.LastUpdateTime(i.RingKey)

		for _, ingester := range ringDesc.Ingesters {
			zonesMap[ingester.Zone] = struct{}{}

			// Count the number of healthy instances for Write operation.
			if ingester.IsHealthy(Write, i.cfg.RingConfig.HeartbeatTimeout, lastUpdated) {
				healthyInstancesCount++
			}
		}
	}

	zones := make([]string, 0, len(zonesMap))
	for z := range zonesMap {
		zones = append(zones, z)
	}

	slices.Sort(zones)

	// Update counters
	i.countersLock.Lock()
	i.healthyInstancesCount = healthyInstancesCount
	i.zonesCount = len(zones)
	i.zones = zones
	i.countersLock.Unlock()
}

// FlushOnShutdown returns if flushing is enabled if transfer fails on a shutdown.
func (i *Lifecycler) FlushOnShutdown() bool {
	return i.flushOnShutdown.Load()
}

// SetFlushOnShutdown enables/disables flush on shutdown if transfer fails.
// Passing 'true' enables it, and 'false' disabled it.
func (i *Lifecycler) SetFlushOnShutdown(flushOnShutdown bool) {
	i.flushOnShutdown.Store(flushOnShutdown)
}

// ShouldUnregisterOnShutdown returns if unregistering should be skipped on shutdown.
func (i *Lifecycler) ShouldUnregisterOnShutdown() bool {
	return i.unregisterOnShutdown.Load()
}

// SetUnregisterOnShutdown enables/disables unregistering on shutdown.
func (i *Lifecycler) SetUnregisterOnShutdown(enabled bool) {
	i.unregisterOnShutdown.Store(enabled)
}

func (i *Lifecycler) processShutdown(ctx context.Context) {
	flushRequired := i.flushOnShutdown.Load()

	if flushRequired {
		flushStart := time.Now()
		i.flushTransferer.Flush()
		i.lifecyclerMetrics.shutdownDuration.WithLabelValues("flush", "success").Observe(time.Since(flushStart).Seconds())
	}

	// Sleep so the shutdownDuration metric can be collected.
	level.Info(i.logger).Log("msg", "lifecycler entering final sleep before shutdown", "final_sleep", i.cfg.FinalSleep)
	time.Sleep(i.cfg.FinalSleep)
}

// unregister removes our entry from consul.
func (i *Lifecycler) unregister(ctx context.Context) error {
	level.Debug(i.logger).Log("msg", "unregistering instance from ring", "ring", i.RingName)

	return i.KVStore.CAS(ctx, i.RingKey, func(in any) (out any, retry bool, err error) {
		if in == nil {
			return nil, false, fmt.Errorf("found empty ring when trying to unregister")
		}

		ringDesc := in.(*Desc)
		ringDesc.RemoveIngester(i.ID)
		return ringDesc, true, nil
	})
}
