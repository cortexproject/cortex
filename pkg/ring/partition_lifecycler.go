package ring

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math/rand"
	"os"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/go-kit/log"
	"github.com/go-kit/log/level"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"go.uber.org/atomic"

	"github.com/cortexproject/cortex/pkg/ring/kv"
	"github.com/cortexproject/cortex/pkg/util/services"
	utiltimer "github.com/cortexproject/cortex/pkg/util/timer"
)

// partitionLifecyclerKVName is appended to the KV client name, so a process
// running both lifecyclers registers two distinct clients.
const partitionLifecyclerKVName = "-partition-lifecycler"

// KV store names as kv.Config spells them in its store and multi fields.
const (
	memberlistKVStoreName = "memberlist"
	multiKVStoreName      = "multi"
)

// PartitionLifecycler registers one instance in the partition ring and keeps
// that registration current: it resolves which partition the instance owns,
// moves its member through the states it can serve in, heartbeats, and removes
// the member on shutdown.
//
// Tokens belong to the partition, not the instance, so the config's NumTokens,
// TokensGeneratorStrategy and ObservePeriod are ignored. A partition takes one
// member per zone and needs RingConfig.ReplicationFactor zones before it takes
// writes. An instance never changes partition, because its
// write-ahead log holds that partition's series. Every compare-and-swap writes
// at most one partition, because DynamoDB conditions only the rows it writes.
//
// A new instance's partition is resolved inside one compare-and-swap, so only a
// store whose CAS rejects a concurrent write to the ring key will do: consul,
// etcd and DynamoDB do, and NewPartitionLifecycler refuses memberlist.
type PartitionLifecycler struct {
	*services.BasicService

	cfg             LifecyclerConfig
	flushTransferer FlushTransferer
	KVStore         kv.Client

	actorChan    chan func()
	autojoinChan chan struct{}

	// These values are initialised at startup, and never change.
	ID       string
	Addr     string
	RingName string
	RingKey  string
	Zone     string

	// requiredZones is how many zones a partition needs covered to take writes.
	requiredZones int

	// instancePartitionID is the partition the instance ID names, and is empty
	// unless LifecyclerConfig.PartitionFromInstanceID is set.
	instancePartitionID string

	// tokenFileErr is why the token file could not be read, and is nil when there
	// is no path, no file, or it was read. It is set before the ring write.
	tokenFileErr error

	// Whether to flush if transfer fails on shutdown.
	flushOnShutdown      *atomic.Bool
	unregisterOnShutdown *atomic.Bool

	// Whether to join the ring on startup. If false, Join should be called.
	autoJoinOnStartup bool

	// heartbeatJitter picks how long the first heartbeat waits.
	heartbeatJitter func(period time.Duration) time.Duration

	// The state, partition and token file are remembered locally, so a KV store
	// that comes back empty can be re-registered with the same identity.
	stateMtx    sync.RWMutex
	state       InstanceState
	partitionID string
	tokenFile   *TokenFile

	// registeredAt is when the ring first took this instance, zero until then.
	registeredAt time.Time

	// Controls the ready-reporting.
	readyLock  sync.Mutex
	ready      bool
	readySince time.Time

	// Taken from the last committed ring at every heartbeat period.
	countersLock          sync.RWMutex
	healthyInstancesCount int
	zonesCount            int
	zones                 []string

	metrics *partitionLifecyclerMetrics
	logger  log.Logger
}

// PartitionLifecycler is a LifecyclerInterface implementation.
var _ LifecyclerInterface = &PartitionLifecycler{}

// NewPartitionLifecycler creates a new PartitionLifecycler. It must be started
// via StartAsync.
func NewPartitionLifecycler(
	cfg LifecyclerConfig,
	flushTransferer FlushTransferer,
	ringName, ringKey string,
	autoJoinOnStartup, flushOnShutdown bool,
	logger log.Logger,
	reg prometheus.Registerer,
) (*PartitionLifecycler, error) {
	if err := validatePartitionLifecyclerConfig(cfg); err != nil {
		return nil, err
	}
	if !cfg.RingConfig.ZoneAwarenessEnabled {
		level.Warn(logger).Log("msg", fmt.Sprintf("zone awareness is disabled: queries fail once %d or more ingesters are unhealthy, so they don't survive a zone outage", cfg.RingConfig.ReplicationFactor/2+1),
			"ring", ringName)
	}

	// Parsed once here, so an instance whose ID names no partition fails to start.
	instancePartitionID := ""
	if cfg.PartitionFromInstanceID {
		id, err := partitionIDFromInstanceID(cfg.ID)
		if err != nil {
			return nil, fmt.Errorf("%s takes each instance's partition from its instance ID: %w", partitionFromInstanceIDFlag, err)
		}
		instancePartitionID = id
	}

	addr, err := GetInstanceAddr(cfg.Addr, cfg.InfNames, logger)
	if err != nil {
		return nil, err
	}
	port := GetInstancePort(cfg.Port, cfg.ListenPort)

	store, err := kv.NewClient(
		partitionRingKVConfig(cfg.RingConfig.KVStore),
		GetPartitionRingCodec(),
		kv.RegistererWithKVName(reg, ringName+partitionLifecyclerKVName),
		logger,
	)
	if err != nil {
		return nil, err
	}

	// A nil FlushTransferer is allowed and is replaced with a no-op one.
	if flushTransferer == nil {
		flushTransferer = NewNoopFlushTransferer()
	}

	l := &PartitionLifecycler{
		cfg:                  cfg,
		flushTransferer:      flushTransferer,
		KVStore:              store,
		ID:                   cfg.ID,
		Addr:                 fmt.Sprintf("%s:%d", addr, port),
		RingName:             ringName,
		RingKey:              ringKey,
		Zone:                 cfg.Zone,
		requiredZones:        cfg.RingConfig.ReplicationFactor,
		instancePartitionID:  instancePartitionID,
		autoJoinOnStartup:    autoJoinOnStartup,
		heartbeatJitter:      partitionHeartbeatJitter,
		flushOnShutdown:      atomic.NewBool(flushOnShutdown),
		unregisterOnShutdown: atomic.NewBool(cfg.UnregisterOnShutdown),
		actorChan:            make(chan func()),
		autojoinChan:         make(chan struct{}, 1),
		state:                PENDING,
		tokenFile:            &TokenFile{PreviousState: ACTIVE},
		metrics:              newPartitionLifecyclerMetrics(ringName, reg),
		logger:               logger,
	}

	l.BasicService = services.
		NewBasicService(l.starting, l.loop, l.stopping).
		WithName(fmt.Sprintf("%s partition ring lifecycler", ringName))

	return l, nil
}

// validatePartitionLifecyclerConfig rejects a config that cannot place a member.
func validatePartitionLifecyclerConfig(cfg LifecyclerConfig) error {
	switch {
	case cfg.ID == "":
		return errors.New("the partition ring lifecycler requires an instance ID")
	case cfg.Zone == "":
		return errors.New("the partition ring lifecycler requires an availability zone")
	case cfg.RingConfig.ReplicationFactor < 1:
		return fmt.Errorf("the partition ring lifecycler requires a replication factor of at least 1, got %d", cfg.RingConfig.ReplicationFactor)
	case usesMemberlistKVStore(cfg.RingConfig.KVStore):
		return errors.New("the partition ring lifecycler does not support the memberlist KV store, where two instances claiming at the same time can take the same zone slot in a partition")
	}
	return nil
}

// usesMemberlistKVStore reports whether cfg writes to memberlist, directly or
// as either side of a multi store, whose secondary takes mirrored writes. It
// reads the configured store names, so a kv.Config.Mock client is not checked.
func usesMemberlistKVStore(cfg kv.Config) bool {
	switch cfg.Store {
	case memberlistKVStoreName:
		return true
	case multiKVStoreName:
		return cfg.Multi.Primary == memberlistKVStoreName || cfg.Multi.Secondary == memberlistKVStoreName
	}
	return false
}

// partitionIDFromInstanceID returns the partition numbered by the ordinal at the
// end of the instance ID, so ingester-zone-a-5 owns p-5. The ordinal is the text
// after the last "-", and only the form FormatPartitionID produces is accepted.
func partitionIDFromInstanceID(instanceID string) (string, error) {
	_, ordinal, found := strings.CutLast(instanceID, "-")
	if !found {
		return "", fmt.Errorf("instance ID %q does not end in a %q followed by an ordinal", instanceID, "-")
	}

	id := partitionIDPrefix + ordinal
	if _, err := ParsePartitionID(id); err != nil {
		return "", fmt.Errorf("instance ID %q does not end in an ordinal from 0 to %d, written without padding or a sign: %w", instanceID, maxPartitionIndex, err)
	}
	return id, nil
}

// starting registers this instance in the ring before the service reports
// itself running, so an instance that cannot take its zone slot fails to start.
func (i *PartitionLifecycler) starting(ctx context.Context) error {
	if err := i.initRing(ctx); err != nil {
		return fmt.Errorf("failed to join the partition ring %s: %w", i.RingName, err)
	}
	return nil
}

// loop runs the periodic work: promoting the member once it may take writes,
// heartbeating, and serving calls sent in from outside the goroutine.
func (i *PartitionLifecycler) loop(ctx context.Context) error {
	var (
		autoJoinTimer *time.Timer
		autoJoinAfter <-chan time.Time
	)
	setAutoJoinAfter := func(d time.Duration) {
		if autoJoinTimer == nil {
			autoJoinTimer = time.NewTimer(d)
		} else {
			utiltimer.ResetTimer(autoJoinTimer, d)
		}
		autoJoinAfter = autoJoinTimer.C
	}
	// A closure, so the timer setAutoJoinAfter creates later is the one stopped.
	defer func() { utiltimer.StopAndDrainTimer(autoJoinTimer) }()

	if i.autoJoinOnStartup {
		setAutoJoinAfter(i.cfg.JoinAfter)
	}

	// The first heartbeat is jittered, so a fleet does not heartbeat in phase.
	var (
		firstHeartbeat      <-chan time.Time
		heartbeatTicker     *time.Ticker
		heartbeatTickerChan <-chan time.Time
	)
	if i.cfg.HeartbeatPeriod > 0 {
		firstHeartbeatTimer := time.NewTimer(i.heartbeatJitter(i.cfg.HeartbeatPeriod))
		defer firstHeartbeatTimer.Stop()
		firstHeartbeat = firstHeartbeatTimer.C
	}
	defer func() {
		if heartbeatTicker != nil {
			heartbeatTicker.Stop()
		}
	}()

	joined := false
	for {
		select {
		case <-i.autojoinChan:
			setAutoJoinAfter(i.cfg.JoinAfter)

		case <-autoJoinAfter:
			if joined {
				continue
			}
			// A member restored in a state it can serve in has nothing to auto-join.
			if i.GetState() != PENDING {
				joined = true
				continue
			}

			level.Info(i.logger).Log("msg", "auto-joining the partition after timeout", "ring", i.RingName)
			if err := i.autoJoin(context.Background(), i.getPreviousState()); err != nil {
				// A failed write must not take the instance down: a failed service
				// skips flush and unregister.
				level.Error(i.logger).Log("msg", "failed to join the partition, retrying", "ring", i.RingName,
					"partition", i.getPartitionID(), "state", i.getPreviousState(), "err", err)
				setAutoJoinAfter(partitionAutoJoinRetryPeriod(i.cfg.HeartbeatPeriod))
				continue
			}
			joined = true

		case <-firstHeartbeat:
			firstHeartbeat = nil
			heartbeatTicker = time.NewTicker(i.cfg.HeartbeatPeriod)
			heartbeatTickerChan = heartbeatTicker.C
			i.heartbeat(ctx)

		case <-heartbeatTickerChan:
			i.heartbeat(ctx)

		case f := <-i.actorChan:
			f()

		case <-ctx.Done():
			level.Info(i.logger).Log("msg", "partition lifecycler loop() exited gracefully", "ring", i.RingName)
			return nil
		}
	}
}

// stopping drains this instance out of the ring: it stops taking writes, flushes
// or transfers what it holds, and then removes its member if configured to.
func (i *PartitionLifecycler) stopping(runningError error) error {
	if runningError != nil {
		// Never registered, or failed while running, so nothing can be cleaned up.
		return nil
	}

	heartbeatTickerStop, heartbeatTickerChan := newDisableableTicker(i.cfg.HeartbeatPeriod)
	defer heartbeatTickerStop()

	// Defensive: changeState already persisted the state this writes.
	if i.cfg.TokensFilePath != "" && partitionStateCanBeSaved(i.GetState()) {
		i.setPreviousState(i.GetState())
	}

	// A READONLY member already takes no writes, and moving it to LEAVING would
	// reshard reads for no gain.
	if i.GetState() != READONLY {
		if err := i.changeState(context.Background(), LEAVING); err != nil {
			// A member something else removed has no state left to change.
			logFailedLeaving := level.Error
			if errors.Is(err, errPartitionMemberNotLive) {
				logFailedLeaving = level.Info
			}
			logFailedLeaving(i.logger).Log("msg", "failed to set state to LEAVING", "ring", i.RingName, "err", err)
		}
	}

	// Flush on a background goroutine so this one can keep heartbeating.
	done := make(chan struct{})
	go func() {
		i.processShutdown()
		close(done)
	}()

heartbeatLoop:
	for {
		select {
		case <-heartbeatTickerChan:
			i.metrics.heartbeats.Inc()
			// Shutting down, so a membership that is gone is left gone.
			if _, err := i.updateRing(context.Background(), false); err != nil {
				level.Error(i.logger).Log("msg", "failed to write to the KV store, sleeping", "ring", i.RingName, "err", err)
			}

		case <-done:
			break heartbeatLoop
		}
	}

	if i.ShouldUnregisterOnShutdown() {
		removed, err := i.unregister(context.Background())
		if err != nil {
			return fmt.Errorf("failed to unregister from the KV store, ring %s: %w", i.RingName, err)
		}
		if removed {
			level.Info(i.logger).Log("msg", "instance removed from the partition ring", "ring", i.RingName)
		}
	}

	return nil
}

// initRing registers this instance in the partition ring, resolving which
// partition it owns inside one compare-and-swap.
func (i *PartitionLifecycler) initRing(ctx context.Context) error {
	if i.cfg.TokensFilePath == "" {
		level.Info(i.logger).Log("msg", "not loading the partition from file, tokens file path is empty", "ring", i.RingName)
	} else if _, err := i.loadTokenFile(); err != nil && !os.IsNotExist(err) {
		// Kept for the resolution, which refuses an instance whose ID names its
		// partition only when the ring holds no live member for it.
		i.tokenFileErr = err
		level.Error(i.logger).Log("msg", "error loading the partition and previous state from file", "path", i.cfg.TokensFilePath, "err", err)
	}

	var (
		desc       *PartitionRingDesc
		membership partitionMembership
	)
	err := i.KVStore.CAS(ctx, i.RingKey, func(in any) (any, bool, error) {
		desc = partitionRingDescFrom(in)
		stored := desc.Clone().(*PartitionRingDesc)
		now := time.Now()

		resolved, err := i.joinRing(desc, now)
		if err != nil {
			// Do not retry: resolution is deterministic given the committed ring.
			return nil, false, err
		}
		membership = resolved

		// The resolution leaves a member the ring already matches alone, timestamp
		// included, so this is what says the instance is alive now.
		if err := desc.HeartbeatMember(membership.partitionID, i.ID, now); err != nil {
			return nil, false, err
		}

		if desc.Equal(stored) {
			// Nothing to write, and nothing to retry, as in casMemberState.
			return nil, false, nil
		}
		return desc, true, nil
	})
	if err != nil {
		return err
	}

	i.setState(membership.state)
	if inst, ok := desc.Partitions[membership.partitionID].Instances[i.ID]; ok && inst.RegisteredTimestamp > 0 {
		i.setRegisteredAt(time.Unix(inst.RegisteredTimestamp, 0))
	}
	// Written once the ring has accepted the membership, partition and state
	// together, so a crash cannot pair a freshly claimed partition with an old drain.
	i.setMembership(membership.partitionID, i.previousStateAfterJoin(membership))
	i.updateCounters(desc)

	level.Info(i.logger).Log("msg", "registered in the partition ring", "ring", i.RingName, "partition", membership.partitionID, "state", membership.state)
	return nil
}

// partitionMembership is how a startup resolution turned out: the partition
// this instance owns, its member state, and whether the saved state applies.
type partitionMembership struct {
	partitionID string
	state       InstanceState
	savedState  bool
}

// previousStateAfterJoin returns the state to record as the one this instance
// would come back in: ACTIVE when the saved state no longer applies, otherwise
// the state the ring granted, or the saved state when the granted one is not one
// an instance can come back in.
func (i *PartitionLifecycler) previousStateAfterJoin(m partitionMembership) InstanceState {
	switch {
	case !m.savedState:
		return ACTIVE
	case partitionStateCanBeSaved(m.state):
		return m.state
	default:
		return i.getPreviousState()
	}
}

// savedStateApplies reports whether the state the token file saved still
// describes the partition the file names. This instance's tombstone in the
// partition records it retired from there and drops the saved state. A draining
// partition, one the ring no longer holds, and one holding no entry for this
// instance all keep it.
//
// It has to be read before the join writes to the partition, because adding a
// member reconciles the partition's state.
func savedStateApplies(desc *PartitionRingDesc, partitionID, instanceID string) bool {
	p, found := desc.Partitions[partitionID]
	if !found || p.State == PARTITION_READONLY {
		return true
	}

	// Only an instance with no live member reaches this, so any entry the
	// partition does hold for it is its tombstone.
	_, retired := p.Instances[instanceID]
	return !retired
}

// joinRing writes this instance's membership into desc and returns the
// partition it owns with its member state. It resolves the partition from the
// ring's own record of this instance, then the token file, then a fresh claim.
// An instance whose ID names its partition resolves it from that ID instead.
func (i *PartitionLifecycler) joinRing(desc *PartitionRingDesc, now time.Time) (partitionMembership, error) {
	if i.instancePartitionID != "" {
		return i.joinPartitionFromInstanceID(desc, now)
	}

	// The ring already knows where this instance belongs.
	id, err := desc.PartitionForMember(i.ID)
	switch {
	case err == nil:
		// Two entries for one instance resolve on the greater timestamp, so the
		// token file breaks the tie while it names a partition this instance is
		// still a live member of.
		fromFile := i.partitionIDFromFile()
		keepFromFile := false
		if fromFile != "" && fromFile != id {
			if _, live := partitionLiveMember(desc.Partitions[fromFile], i.ID); live {
				level.Warn(i.logger).Log("msg", "the partition ring lists this instance in a partition it does not own, keeping the one the token file names and leaving that entry alone",
					"ring", i.RingName, "partition", fromFile, "other_partition", id)
				id, keepFromFile = fromFile, true
			}
		}

		stored := desc.Partitions[id].Instances[i.ID]
		state := restoredMemberState(stored.State, i.getPreviousState(), i.autoJoinOnStartup)

		// A claim would resolve the partition again; AddMember writes into the
		// one already settled on.
		var writeErr error
		if keepFromFile {
			writeErr = desc.AddMember(id, i.member(state), i.requiredZones, now)
		} else {
			_, _, writeErr = desc.ClaimPartition(i.member(state), i.requiredZones, now)
		}
		if writeErr != nil {
			return partitionMembership{}, i.withZoneChangeRemedy(writeErr, id, stored.Zone)
		}

		level.Info(i.logger).Log("msg", "existing member found in the partition ring", "ring", i.RingName, "partition", id, "state", state)
		// Retiring a partition needs every member forgotten, so one still holding
		// this instance cannot have been retired.
		return partitionMembership{partitionID: id, state: state, savedState: true}, nil

	case !errors.Is(err, ErrPartitionMemberNotFound):
		return partitionMembership{}, err
	}

	// Both steps below add a new member.
	if err := i.checkZoneFits(desc); err != nil {
		return partitionMembership{}, err
	}

	if fromFile := i.partitionIDFromFile(); fromFile != "" {
		savedState := savedStateApplies(desc, fromFile, i.ID)
		joined, err := i.joinPartitionFromFile(desc, fromFile, now)
		if err != nil {
			return partitionMembership{}, err
		}
		if joined {
			return partitionMembership{partitionID: fromFile, state: PENDING, savedState: savedState}, nil
		}
	}

	// A new member joins PENDING: an ACTIVE one would count towards its partition
	// taking writes this instance cannot serve yet.
	id, created, err := desc.ClaimPartition(i.member(PENDING), i.requiredZones, now)
	if err != nil {
		return partitionMembership{}, err
	}
	level.Info(i.logger).Log("msg", "claimed a partition", "ring", i.RingName, "partition", id, "created", created)
	return partitionMembership{partitionID: id, state: PENDING, savedState: false}, nil
}

// joinPartitionFromInstanceID writes this instance's membership into the
// partition its instance ID names, and returns that partition with the state
// its member holds. That partition is the only one this instance owns in this
// mode, so a ring entry or token file placing it in another refuses the start.
// One the ring lacks, or holds DELETED, is recreated at its own index.
func (i *PartitionLifecycler) joinPartitionFromInstanceID(desc *PartitionRingDesc, now time.Time) (partitionMembership, error) {
	target := i.instancePartitionID

	// The token file names the partition whose series this instance's disk holds.
	fromFile := i.partitionIDFromFile()
	if fromFile != "" && fromFile != target {
		return partitionMembership{}, fmt.Errorf("%s assigns instance %s partition %s, but %s names partition %s, whose series its disk may hold: %s",
			partitionFromInstanceIDFlag, i.ID, target, i.cfg.TokensFilePath, fromFile, partitionMismatchRefusal)
	}

	// The ring already holds it where it belongs, so only its address and state
	// are written through.
	if stored, live := partitionLiveMember(desc.Partitions[target], i.ID); live {
		state := restoredMemberState(stored.State, i.getPreviousState(), i.autoJoinOnStartup)
		if err := desc.AddMember(target, i.member(state), i.requiredZones, now); err != nil {
			return partitionMembership{}, i.withZoneChangeRemedy(err, target, stored.Zone)
		}

		level.Info(i.logger).Log("msg", "existing member found in the partition its instance ID names", "ring", i.RingName, "partition", target, "state", state)
		return partitionMembership{partitionID: target, state: state, savedState: true}, nil
	}

	// Live in some other partition, so joining the one its ID names would serve
	// a token range it does not hold.
	switch other, err := desc.PartitionForMember(i.ID); {
	case err == nil:
		return partitionMembership{}, fmt.Errorf("%s assigns instance %s partition %s, but the partition ring holds it live in partition %s, whose series its disk may hold: %s",
			partitionFromInstanceIDFlag, i.ID, target, other, partitionMismatchRefusal)
	case !errors.Is(err, ErrPartitionMemberNotFound):
		return partitionMembership{}, err
	}

	// With no live member in the ring, an unreadable token file leaves nothing to
	// check the instance ID against. StoreToFile renames a temporary file without
	// an fsync, so a node crash can leave a short one.
	if i.tokenFileErr != nil {
		return partitionMembership{}, fmt.Errorf("%s assigns instance %s partition %s, and the partition ring holds no live member for it, but %s cannot be read, so nothing says which partition's series its disk holds: %w; if its disk holds no series, or only %s's, remove %s and start it again",
			partitionFromInstanceIDFlag, i.ID, target, i.cfg.TokensFilePath, i.tokenFileErr, target, i.cfg.TokensFilePath)
	}

	if err := i.checkZoneFits(desc); err != nil {
		return partitionMembership{}, err
	}

	// Read before anything writes to the partition, because recreating it and
	// adding a member both reconcile its state.
	savedState := fromFile == target && savedStateApplies(desc, target, i.ID)

	// A deleted partition has given up its tokens, so recreating it is the only
	// way the instance that owns it comes back to the same token range. Only a
	// start recreates one, as in the default mode: a heartbeat never does.
	if desc.Partitions[target].State == PARTITION_DELETED {
		index, err := ParsePartitionID(target)
		if err != nil {
			return partitionMembership{}, err
		}
		if _, err := desc.createPartition(index, now); err != nil {
			return partitionMembership{}, err
		}
		level.Warn(i.logger).Log("msg", "the partition this instance's ID names was deleted, recreating it", "ring", i.RingName, "partition", target)
	}

	if err := i.rejoinPartition(desc, target, now); err != nil {
		if errors.Is(err, errPartitionZoneHeld) {
			return partitionMembership{}, fmt.Errorf("%w; %s assigns instance %s partition %s, so it cannot start while another instance holds its zone there",
				err, partitionFromInstanceIDFlag, i.ID, target)
		}
		return partitionMembership{}, err
	}

	level.Info(i.logger).Log("msg", "joined the partition its instance ID names", "ring", i.RingName, "partition", target)
	return partitionMembership{partitionID: target, state: PENDING, savedState: savedState}, nil
}

// partitionFromInstanceIDFlag turns on taking the partition from the instance
// ID. Every refusal the mode adds names it.
const partitionFromInstanceIDFlag = "-ingester.partition-ring.partition-from-instance-id"

// partitionMismatchRefusal ends the refusals of an instance the ring or its
// token file places in another partition. It names no fix, because the safe one
// depends on how the process restarts and on what its disk holds.
const partitionMismatchRefusal = "it cannot start while the partition ring or its token file places it in another partition"

// checkZoneFits refuses to add this instance's zone to a ring that already has
// live members in as many zones as a partition takes, because an extra zone's
// instances would each sit alone in a partition that never takes writes.
func (i *PartitionLifecycler) checkZoneFits(desc *PartitionRingDesc) error {
	zones := partitionRingLiveZones(desc)
	if _, ok := zones[i.Zone]; ok || len(zones) < i.requiredZones {
		return nil
	}
	return fmt.Errorf("instance %s cannot register in zone %s: the partition ring needs exactly %d zones, one per replica, and already has live members in zones %s",
		i.ID, i.Zone, i.requiredZones, strings.Join(slices.Sorted(maps.Keys(zones)), ", "))
}

// partitionRingLiveZones returns the zones holding a live member. Tombstones and
// members of DELETED partitions don't count.
func partitionRingLiveZones(desc *PartitionRingDesc) map[string]struct{} {
	zones := map[string]struct{}{}
	for _, p := range desc.Partitions {
		if p.State == PARTITION_DELETED {
			continue
		}
		for _, inst := range p.Instances {
			if inst.State != LEFT {
				zones[inst.Zone] = struct{}{}
			}
		}
	}
	return zones
}

// withZoneChangeRemedy adds a remedy to err for an instance that came back in a
// zone the ring does not hold its member in, which the ring will not move.
func (i *PartitionLifecycler) withZoneChangeRemedy(err error, partitionID, liveZone string) error {
	// Defensive: the remedy is wrong advice for a refusal that is not about zones.
	if liveZone == i.Zone {
		return err
	}
	return fmt.Errorf("%w; remove instance %s from partition %s and restart it to register it in zone %s",
		err, i.ID, partitionID, i.Zone)
}

// errPartitionZoneHeld reports that another live member holds this instance's
// zone in the partition it has to rejoin.
var errPartitionZoneHeld = errors.New("another instance holds this instance's zone in the partition")

// rejoinPartition adds this instance back to the one partition it names, as
// PENDING, and never to any other. A partition the ring has lost is recreated
// at its own index. A deleted partition, or one whose slot in this instance's
// zone another live member holds, is refused, and the error says which.
func (i *PartitionLifecycler) rejoinPartition(desc *PartitionRingDesc, partitionID string, now time.Time) error {
	if _, found := desc.Partitions[partitionID]; !found {
		index, err := ParsePartitionID(partitionID)
		if err != nil {
			return err
		}
		if _, err := desc.createPartition(index, now); err != nil {
			return err
		}
		level.Warn(i.logger).Log("msg", "the partition this instance owns is not in the ring, recreating it", "ring", i.RingName, "partition", partitionID)
	}

	if holder, held := partitionZoneHolder(desc.Partitions[partitionID], i.ID, i.Zone); held {
		return fmt.Errorf("instance %s cannot rejoin partition %s: instance %s already holds zone %s in it: %w",
			i.ID, partitionID, holder, i.Zone, errPartitionZoneHeld)
	}

	return desc.AddMember(partitionID, i.member(PENDING), i.requiredZones, now)
}

// joinPartitionFromFile rejoins the partition the token file names and reports
// whether it did. A partition that will not take the member is passed over so
// the caller claims a fresh one; one whose zone slot another live instance
// holds refuses the start instead.
func (i *PartitionLifecycler) joinPartitionFromFile(desc *PartitionRingDesc, partitionID string, now time.Time) (bool, error) {
	err := i.rejoinPartition(desc, partitionID, now)
	switch {
	case err == nil:
		level.Info(i.logger).Log("msg", "rejoined the partition named by the token file", "ring", i.RingName, "partition", partitionID)
		return true, nil

	case errors.Is(err, errPartitionZoneHeld):
		return false, fmt.Errorf("%w, and %s names that partition", err, i.cfg.TokensFilePath)

	default:
		level.Warn(i.logger).Log("msg", "cannot rejoin the partition named by the token file, claiming a partition instead", "ring", i.RingName, "partition", partitionID, "err", err)
		return false, nil
	}
}

// autoJoin moves a new member out of PENDING once JoinAfter has elapsed, into
// the state it saved before it last stopped. It keeps that state in a draining
// partition too: a drain belongs to the members that asked for it.
func (i *PartitionLifecycler) autoJoin(ctx context.Context, targetState InstanceState) error {
	partitionID := i.getPartitionID()

	var desc *PartitionRingDesc
	err := i.KVStore.CAS(ctx, i.RingKey, func(in any) (any, bool, error) {
		desc = partitionRingDescFrom(in)
		return i.casMemberState(desc, partitionID, targetState, time.Now())
	})
	if err != nil {
		return err
	}

	i.setState(targetState)
	i.updateCounters(desc)

	level.Info(i.logger).Log("msg", "auto joined the partition", "ring", i.RingName, "partition", partitionID, "state", targetState)
	return nil
}

func (i *PartitionLifecycler) heartbeat(ctx context.Context) {
	i.metrics.heartbeats.Inc()
	ctx, cancel := context.WithTimeout(ctx, i.cfg.HeartbeatPeriod)
	defer cancel()

	stray, err := i.updateRing(ctx, true)
	if err != nil {
		level.Error(i.logger).Log("msg", "failed to write to the KV store, sleeping", "ring", i.RingName, "err", err)
		return
	}

	i.removeStrayMembers(ctx, stray)
}

// updateRing records that this instance is alive, and refreshes its address if
// the one the ring advertises is stale, both in the partition this instance
// owns and nowhere else. Stray partitions are returned rather than written
// here, because one compare-and-swap writes at most one partition. Each call's
// outcome goes to the heartbeat failure counter and the last-success gauge. With
// rejoinIfMissing false a membership that is gone is left alone, which a
// shutdown needs: registering again would leave a partition whose only member
// never heartbeats again.
func (i *PartitionLifecycler) updateRing(ctx context.Context, rejoinIfMissing bool) ([]string, error) {
	partitionID := i.getPartitionID()
	if partitionID == "" {
		// Defensive: both callers run only after initRing recorded a partition.
		i.metrics.heartbeatFailures.Inc()
		return nil, errors.New("instance owns no partition to update")
	}

	var (
		desc  *PartitionRingDesc
		stray []string

		// confirmed records whether the swap left this instance's entry current in
		// the ring. Writing nothing because the entry is already current counts too.
		confirmed bool
	)
	err := i.KVStore.CAS(ctx, i.RingKey, func(in any) (any, bool, error) {
		// Reset per call: the store retries the callback on a conflict, and only
		// the last one decides what is written.
		confirmed = false
		desc = partitionRingDescFrom(in)
		stored := desc.Clone().(*PartitionRingDesc)
		now := time.Now()
		stray = strayPartitions(desc, partitionID, i.ID)

		inst, live := partitionLiveMember(desc.Partitions[partitionID], i.ID)
		switch {
		case !live && !rejoinIfMissing:
			level.Warn(i.logger).Log("msg", "instance is not a member of the partition it owns, and is shutting down rather than registering again",
				"ring", i.RingName, "partition", partitionID)
			return nil, false, nil

		case !live:
			// Returning the error writes nothing, so the next heartbeat retries.
			if err := i.rejoinRing(desc, partitionID, now); err != nil {
				return nil, false, err
			}

		default:
			// Warn when the stored timestamp leads the clock by more than the
			// heartbeat timeout, or the heartbeat period where that is longer: a
			// clock behind the writer's, or a long run of state changes, put it there.
			threshold := i.cfg.HeartbeatPeriod
			if timeout := i.cfg.RingConfig.HeartbeatTimeout; timeout > threshold {
				threshold = timeout
			}
			if ahead := time.Duration(inst.Timestamp-now.Unix()) * time.Second; ahead > threshold {
				level.Warn(i.logger).Log("msg", "stored heartbeat is ahead of the clock, skipping the heartbeat",
					"ring", i.RingName, "partition", partitionID, "ahead", ahead)
			}

			// A reschedule changes the address, not the state the member holds.
			if inst.Addr != i.Addr {
				level.Info(i.logger).Log("msg", "refreshing the address advertised in the partition ring", "ring", i.RingName, "partition", partitionID, "old_addr", inst.Addr, "addr", i.Addr)
				if err := desc.refreshMember(partitionID, i.member(i.GetState()), i.requiredZones, now); err != nil {
					return nil, false, err
				}
			}

			if err := desc.HeartbeatMember(partitionID, i.ID, now); err != nil {
				return nil, false, err
			}
		}

		if desc.Equal(stored) {
			// A stored timestamp at or past the clock leaves a heartbeat nothing to
			// write, and nothing to retry, as in casMemberState.
			confirmed = true
			return nil, false, nil
		}
		confirmed = true
		return desc, true, nil
	})
	if err != nil {
		i.metrics.heartbeatFailures.Inc()
		return nil, err
	}
	if confirmed {
		i.metrics.lastSuccessfulHeartbeat.SetToCurrentTime()
	}

	i.updateCounters(desc)
	return stray, nil
}

// strayPartitions returns the partitions, other than the one this instance owns,
// that list it as a live member, lowest ID first so the removals are ordered.
func strayPartitions(desc *PartitionRingDesc, partitionID, instanceID string) []string {
	var stray []string
	for id, p := range desc.Partitions {
		if id == partitionID {
			continue
		}
		if _, live := partitionLiveMember(p, instanceID); live {
			stray = append(stray, id)
		}
	}

	slices.Sort(stray)
	return stray
}

// removeStrayMembers tombstones this instance's entry in each partition it does
// not own, one compare-and-swap per partition. Such an entry holds a zone slot
// nothing serves, and nothing else reaps it: a member is only ever written by
// its own instance.
func (i *PartitionLifecycler) removeStrayMembers(ctx context.Context, partitionIDs []string) {
	for _, partitionID := range partitionIDs {
		level.Warn(i.logger).Log("msg", "the partition ring lists this instance in a partition it does not own, removing that entry",
			"ring", i.RingName, "partition", partitionID, "own_partition", i.getPartitionID())

		err := i.KVStore.CAS(ctx, i.RingKey, func(in any) (any, bool, error) {
			desc := partitionRingDescFrom(in)

			// Something else may have removed it since the heartbeat read the ring.
			if _, live := partitionLiveMember(desc.Partitions[partitionID], i.ID); !live {
				return nil, false, nil
			}
			if err := desc.RemoveMember(partitionID, i.ID, i.requiredZones, time.Now()); err != nil {
				return nil, false, err
			}
			return desc, true, nil
		})
		if err != nil {
			level.Error(i.logger).Log("msg", "failed to remove this instance's entry from a partition it does not own",
				"ring", i.RingName, "partition", partitionID, "err", err)
		}
	}
}

// partitionAutoJoinMinRetryPeriod is how long a failed auto-join waits with
// heartbeats off, so a failing write is not retried in a tight loop.
const partitionAutoJoinMinRetryPeriod = time.Second

// partitionAutoJoinRetryPeriod returns how long a failed auto-join waits: one
// heartbeat period, or partitionAutoJoinMinRetryPeriod without heartbeats.
func partitionAutoJoinRetryPeriod(heartbeatPeriod time.Duration) time.Duration {
	if heartbeatPeriod <= 0 {
		return partitionAutoJoinMinRetryPeriod
	}
	return heartbeatPeriod
}

// partitionHeartbeatJitter returns how long the first heartbeat waits: at least
// half a period and less than a whole one, so a fleet spreads its heartbeats.
func partitionHeartbeatJitter(period time.Duration) time.Duration {
	half := period / 2
	if half <= 0 {
		return period
	}
	return half + time.Duration(rand.Int63n(int64(half)))
}

// partitionLiveMember returns the instance's record in the partition, and
// whether the partition holds a live one. A tombstone, and any member of a
// deleted partition, record an instance that is gone.
func partitionLiveMember(p PartitionDesc, instanceID string) (InstanceDesc, bool) {
	// A merge resolving metadata and members separately can leave a live member
	// in a DELETED partition.
	if p.State == PARTITION_DELETED {
		return InstanceDesc{}, false
	}

	inst, found := p.Instances[instanceID]
	if !found || inst.State == LEFT {
		return InstanceDesc{}, false
	}
	return inst, true
}

// rejoinRing puts an instance whose membership is gone back into the partition
// it already owns, in the state it was serving in.
func (i *PartitionLifecycler) rejoinRing(desc *PartitionRingDesc, partitionID string, now time.Time) error {
	level.Warn(i.logger).Log("msg", "instance is not a member of any partition, registering it again", "ring", i.RingName, "partition", partitionID)

	if err := i.rejoinPartition(desc, partitionID, now); err != nil {
		return err
	}

	// A member is only ever added as PENDING, so its state is restored here too.
	if state := i.GetState(); state != PENDING {
		if err := desc.SetMemberState(partitionID, i.ID, state, i.requiredZones, now); err != nil {
			return err
		}
	}

	// Adding a member starts its registration clock, so the time the ring first
	// took this instance is written back over it.
	if registered := i.getRegisteredAt(); !registered.IsZero() {
		p := desc.Partitions[partitionID]
		if inst, ok := p.Instances[i.ID]; ok {
			inst.RegisteredTimestamp = registered.Unix()
			p.Instances[i.ID] = inst
		}
	}
	return nil
}

// unregister removes this instance's member from its partition, and never the
// partition itself: one this empties stays NON_READY with the tokens of its own
// index until something deletes it with DeletePartition. It reports whether it
// removed anything.
func (i *PartitionLifecycler) unregister(ctx context.Context) (bool, error) {
	partitionID := i.getPartitionID()
	if partitionID == "" {
		// Defensive: only stopping() unregisters, after initRing recorded one.
		level.Info(i.logger).Log("msg", "instance owns no partition, nothing to unregister", "ring", i.RingName)
		return false, nil
	}

	level.Debug(i.logger).Log("msg", "unregistering instance from the partition ring", "ring", i.RingName, "partition", partitionID)

	removed := false
	err := i.KVStore.CAS(ctx, i.RingKey, func(in any) (any, bool, error) {
		// Reset per attempt, so an attempt that reached the removal and then lost
		// the swap does not report a removal this one did not make.
		removed = false

		// An absent ring key reads as an empty ring, like a removal that already
		// happened.
		desc := partitionRingDescFrom(in)

		// Something else removed it first, by a forget or by deleting its partition,
		// so there is nothing to write.
		if _, live := partitionLiveMember(desc.Partitions[partitionID], i.ID); !live {
			level.Info(i.logger).Log("msg", "instance is already not a live member of its partition, nothing to unregister", "ring", i.RingName, "partition", partitionID)
			return nil, false, nil
		}

		if err := desc.RemoveMember(partitionID, i.ID, i.requiredZones, time.Now()); err != nil {
			return nil, false, err
		}
		removed = true
		return desc, true, nil
	})
	return removed, err
}

// ChangeState of the member, for use off of the loop() goroutine.
func (i *PartitionLifecycler) ChangeState(ctx context.Context, state InstanceState) error {
	errCh := make(chan error)
	fn := func() {
		errCh <- i.changeState(ctx, state)
	}

	if err := i.sendToLifecyclerLoop(fn); err != nil {
		return err
	}
	return <-errCh
}

// changeState writes a member state transition to the ring. It runs on the
// lifecycler's own goroutine, loop() while the service runs and stopping()
// after; use ChangeState from anywhere else, since the transition is checked
// against local state and written without re-reading. A member asking to be
// READONLY drains its whole partition, and ACTIVE again cancels that drain.
func (i *PartitionLifecycler) changeState(ctx context.Context, state InstanceState) error {
	currState := i.GetState()
	if !partitionMemberTransitionAllowed(currState, state) {
		return fmt.Errorf("changing instance state from %v -> %v is disallowed", currState, state)
	}

	level.Info(i.logger).Log("msg", "changing instance state from", "old_state", currState, "new_state", state, "ring", i.RingName)

	partitionID := i.getPartitionID()

	var desc *PartitionRingDesc
	err := i.KVStore.CAS(ctx, i.RingKey, func(in any) (any, bool, error) {
		desc = partitionRingDescFrom(in)
		return i.casMemberState(desc, partitionID, state, time.Now())
	})
	if err != nil {
		return err
	}

	i.setState(state)
	// Durable in the ring, so it has to be durable on disk too.
	if partitionStateCanBeSaved(state) {
		i.setPreviousState(state)
	}
	i.updateCounters(desc)
	return nil
}

// errPartitionMemberNotLive reports that the partition this instance owns holds
// no live member for it, leaving it no member of its own to write.
var errPartitionMemberNotLive = errors.New("instance is not a live member of the partition it owns")

// writeMemberState writes this instance's member state into desc, and reports
// whether that changed the ring.
func (i *PartitionLifecycler) writeMemberState(desc *PartitionRingDesc, partitionID string, state InstanceState, now time.Time) (bool, error) {
	p := desc.Partitions[partitionID]

	inst, live := partitionLiveMember(p, i.ID)
	if !live {
		return false, fmt.Errorf("%w: %s in partition %s", errPartitionMemberNotLive, i.ID, partitionID)
	}
	if inst.State == state && partitionTargetState(p, i.requiredZones) == p.State {
		return false, nil
	}

	if err := desc.SetMemberState(partitionID, i.ID, state, i.requiredZones, now); err != nil {
		return false, err
	}
	return true, nil
}

// casMemberState writes this instance's member state into desc, and returns
// what a compare-and-swap callback returns for it. A swap that changes nothing
// writes nothing, because a store that conditions the write on a change retries
// it until it gives up.
func (i *PartitionLifecycler) casMemberState(desc *PartitionRingDesc, partitionID string, state InstanceState, now time.Time) (any, bool, error) {
	changed, err := i.writeMemberState(desc, partitionID, state, now)
	switch {
	case err != nil:
		return nil, false, err
	case !changed:
		return nil, false, nil
	}
	return desc, true, nil
}

// partitionMemberTransitionAllowed reports whether a member state change may be
// triggered from outside the ring's own startup and shutdown paths.
func partitionMemberTransitionAllowed(from, to InstanceState) bool {
	switch from {
	case PENDING:
		// ACTIVE or READONLY from autoJoin, LEAVING when an instance is stopped
		// before it finished joining.
		return to == ACTIVE || to == READONLY || to == LEAVING
	case ACTIVE:
		// LEAVING on shutdown, READONLY from the ingester's mode endpoint.
		return to == LEAVING || to == READONLY
	case READONLY:
		return to == ACTIVE || to == LEAVING
	default:
		return false
	}
}

// RenewTokens does nothing: a partition's tokens are a pure function of its
// index, so renewing them would hand its series to another partition.
func (i *PartitionLifecycler) RenewTokens(_ float64, _ context.Context) {
	level.Warn(i.logger).Log("msg", "ignoring a request to renew tokens, a partition's tokens are fixed", "ring", i.RingName)
}

// CheckReady is used to rate limit the number of instances that can be coming or
// going at any one time. The state latches: once ready, it does not go un-ready.
func (i *PartitionLifecycler) CheckReady(ctx context.Context) error {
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

	// Honor the min ready duration, counted from when the checks first passed.
	if i.readySince.IsZero() {
		i.readySince = time.Now()
	}
	if time.Since(i.readySince) < i.cfg.MinReadyDuration {
		return fmt.Errorf("waiting for %v after being ready", i.cfg.MinReadyDuration)
	}

	i.ready = true
	return nil
}

// checkRingHealthForReadiness reports whether this instance is ready to serve,
// and with ReadinessCheckRingHealth whether every live member of the ring is.
// Its own partition need not be ACTIVE: that needs the other zones' members, and
// a zone-by-zone rollout that waited for them would never finish.
func (i *PartitionLifecycler) checkRingHealthForReadiness(ctx context.Context) error {
	partitionID := i.getPartitionID()
	if partitionID == "" {
		return errors.New("this instance owns no partition")
	}

	value, err := i.KVStore.Get(ctx, i.RingKey)
	if err != nil {
		level.Error(i.logger).Log("msg", "error talking to the KV store", "ring", i.RingName, "err", err)
		return fmt.Errorf("error talking to the KV store: %s", err)
	}

	desc, ok := value.(*PartitionRingDesc)
	if !ok || desc == nil {
		return errors.New("no partition ring returned from the KV store")
	}

	lastUpdated := i.KVStore.LastUpdateTime(i.RingKey)
	heartbeatTimeout := i.cfg.RingConfig.HeartbeatTimeout

	// This instance's own member has to be live and ready whichever check is
	// configured.
	inst, live := partitionLiveMember(desc.Partitions[partitionID], i.ID)
	if !live {
		return fmt.Errorf("instance %s is not a live member of partition %s", i.ID, partitionID)
	}
	if err := inst.IsReady(lastUpdated, heartbeatTimeout); err != nil {
		return err
	}

	// With ring health checking enabled, every other live member of the ring has
	// to be ready too, which is what rate limits the rollout.
	if !i.cfg.ReadinessCheckRingHealth {
		return nil
	}

	for id, p := range desc.Partitions {
		// Defensive: a DELETED partition holds nothing but tombstones.
		if p.State == PARTITION_DELETED {
			continue
		}
		for instanceID, inst := range p.Instances {
			if inst.State == LEFT {
				continue
			}
			if err := inst.IsReady(lastUpdated, heartbeatTimeout); err != nil {
				level.Warn(i.logger).Log("msg", "found an existing instance with a problem in the partition ring, "+
					"this instance cannot become ready until this problem is resolved",
					"ring", i.RingName, "partition", id, "instance", instanceID, "err", err)
				return err
			}
		}
	}
	return nil
}

// updateCounters takes the ring-wide counts from the last committed ring, leaving
// out tombstones and the members of a deleted partition.
func (i *PartitionLifecycler) updateCounters(desc *PartitionRingDesc) {
	healthyInstancesCount := 0
	zonesMap := map[string]struct{}{}

	if desc != nil {
		lastUpdated := i.KVStore.LastUpdateTime(i.RingKey)

		for _, p := range desc.Partitions {
			if p.State == PARTITION_DELETED {
				continue
			}
			for _, inst := range p.Instances {
				if inst.State == LEFT {
					continue
				}
				zonesMap[inst.Zone] = struct{}{}

				// Count the number of healthy instances for the Write operation.
				if inst.IsHealthy(Write, i.cfg.RingConfig.HeartbeatTimeout, lastUpdated) {
					healthyInstancesCount++
				}
			}
		}

		if p, ok := desc.Partitions[i.getPartitionID()]; ok {
			i.metrics.observePartitionState(p.State)
		} else {
			// Reporting the last state seen would show a partition that is gone.
			i.metrics.clearPartitionState()
		}
	}

	zones := make([]string, 0, len(zonesMap))
	for z := range zonesMap {
		zones = append(zones, z)
	}
	slices.Sort(zones)

	i.countersLock.Lock()
	i.healthyInstancesCount = healthyInstancesCount
	i.zonesCount = len(zones)
	i.zones = zones
	i.countersLock.Unlock()
}

// HealthyInstancesCount returns the number of instances in the ring that are
// healthy for the Write operation, updated during the last heartbeat period.
func (i *PartitionLifecycler) HealthyInstancesCount() int {
	i.countersLock.RLock()
	defer i.countersLock.RUnlock()

	return i.healthyInstancesCount
}

// ZonesCount returns the number of zones for which there's at least 1 instance
// registered in the ring.
func (i *PartitionLifecycler) ZonesCount() int {
	i.countersLock.RLock()
	defer i.countersLock.RUnlock()

	return i.zonesCount
}

// Zones returns the zones for which there's at least 1 instance registered in
// the ring.
func (i *PartitionLifecycler) Zones() []string {
	i.countersLock.RLock()
	defer i.countersLock.RUnlock()

	return i.zones
}

// Join triggers the instance to join its partition, if autoJoinOnStartup is set
// to false.
func (i *PartitionLifecycler) Join() {
	select {
	case i.autojoinChan <- struct{}{}:
	default:
		level.Warn(i.logger).Log("msg", "join was called more than one time", "ring", i.RingName)
	}
}

// GetState returns the state of this instance's member.
func (i *PartitionLifecycler) GetState() InstanceState {
	i.stateMtx.RLock()
	defer i.stateMtx.RUnlock()
	return i.state
}

// GetInstanceID returns the ID this instance registers in the ring with.
func (i *PartitionLifecycler) GetInstanceID() string {
	return i.ID
}

// GetInstanceZone returns the availability zone this instance registers in the
// ring with.
func (i *PartitionLifecycler) GetInstanceZone() string {
	return i.Zone
}

// PartitionID returns the ID of the partition this instance owns, or an empty
// string before it has been registered in the ring.
func (i *PartitionLifecycler) PartitionID() string {
	return i.getPartitionID()
}

// FlushOnShutdown returns if flushing is enabled if transfer fails on a
// shutdown.
func (i *PartitionLifecycler) FlushOnShutdown() bool {
	return i.flushOnShutdown.Load()
}

// SetFlushOnShutdown enables/disables flush on shutdown if transfer fails.
// Passing 'true' enables it, and 'false' disabled it.
func (i *PartitionLifecycler) SetFlushOnShutdown(flushOnShutdown bool) {
	i.flushOnShutdown.Store(flushOnShutdown)
}

// ShouldUnregisterOnShutdown returns if unregistering should be skipped on
// shutdown.
func (i *PartitionLifecycler) ShouldUnregisterOnShutdown() bool {
	return i.unregisterOnShutdown.Load()
}

// SetUnregisterOnShutdown enables/disables unregistering on shutdown.
func (i *PartitionLifecycler) SetUnregisterOnShutdown(enabled bool) {
	i.unregisterOnShutdown.Store(enabled)
}

func (i *PartitionLifecycler) processShutdown() {
	if i.flushOnShutdown.Load() {
		flushStart := time.Now()
		i.flushTransferer.Flush()
		i.metrics.shutdownDuration.WithLabelValues("flush", "success").Observe(time.Since(flushStart).Seconds())
	}

	// Sleep so the shutdownDuration metric can be collected.
	level.Info(i.logger).Log("msg", "partition lifecycler entering final sleep before shutdown", "final_sleep", i.cfg.FinalSleep)
	time.Sleep(i.cfg.FinalSleep)
}

func (i *PartitionLifecycler) sendToLifecyclerLoop(fn func()) error {
	sc := i.ServiceContext()
	if sc == nil {
		return errors.New("partition lifecycler not running")
	}

	select {
	case <-sc.Done():
		return errors.New("partition lifecycler not running")
	case i.actorChan <- fn:
		return nil
	}
}

func (i *PartitionLifecycler) setState(state InstanceState) {
	i.stateMtx.Lock()
	defer i.stateMtx.Unlock()
	level.Info(i.logger).Log("msg", "set state", "old_state", i.state, "new_state", state)
	i.state = state
}

func (i *PartitionLifecycler) getPartitionID() string {
	i.stateMtx.RLock()
	defer i.stateMtx.RUnlock()
	return i.partitionID
}

func (i *PartitionLifecycler) getRegisteredAt() time.Time {
	i.stateMtx.RLock()
	defer i.stateMtx.RUnlock()
	return i.registeredAt
}

func (i *PartitionLifecycler) setRegisteredAt(registeredAt time.Time) {
	i.stateMtx.Lock()
	defer i.stateMtx.Unlock()
	i.registeredAt = registeredAt
}

// setMembership records the partition this instance owns and the state it would
// come back in, and persists both in a single write, so the file never pairs a
// new partition with an older drain.
func (i *PartitionLifecycler) setMembership(partitionID string, previousState InstanceState) {
	i.stateMtx.Lock()
	defer i.stateMtx.Unlock()

	i.partitionID = partitionID
	i.tokenFile.PartitionID = partitionID
	i.tokenFile.PreviousState = previousState
	i.storeTokenFile()
}

// partitionIDFromFile returns the partition the token file names, or an empty
// string if there is no file, it names none, or it could not be read.
func (i *PartitionLifecycler) partitionIDFromFile() string {
	i.stateMtx.RLock()
	defer i.stateMtx.RUnlock()
	return i.tokenFile.PartitionID
}

func (i *PartitionLifecycler) getPreviousState() InstanceState {
	i.stateMtx.RLock()
	defer i.stateMtx.RUnlock()
	return i.tokenFile.PreviousState
}

func (i *PartitionLifecycler) setPreviousState(state InstanceState) {
	i.stateMtx.Lock()
	defer i.stateMtx.Unlock()

	if !partitionStateCanBeSaved(state) {
		level.Error(i.logger).Log("msg", "cannot store unsupported state to disk", "new_state", state, "old_state", i.tokenFile.PreviousState)
		return
	}

	i.tokenFile.PreviousState = state
	i.storeTokenFile()
}

// partitionStateCanBeSaved reports whether a member state is one an instance can
// come back in, and so worth keeping in the token file.
func partitionStateCanBeSaved(state InstanceState) bool {
	return state == ACTIVE || state == READONLY
}

// storeTokenFile writes the whole token file back, keeping the fields an instance
// ring lifecycler left in it, so switching rings does not lose its tokens. It
// must be called with stateMtx held.
func (i *PartitionLifecycler) storeTokenFile() {
	if i.cfg.TokensFilePath == "" {
		return
	}

	if err := i.tokenFile.StoreToFile(i.cfg.TokensFilePath); err != nil {
		level.Error(i.logger).Log("msg", "error storing the token file to disk", "path", i.cfg.TokensFilePath, "err", err)
		return
	}
	level.Info(i.logger).Log("msg", "saved the token file to disk", "partition", i.tokenFile.PartitionID, "state", i.tokenFile.PreviousState, "path", i.cfg.TokensFilePath)
}

// loadTokenFile reads the token file, keeping whatever it holds so a later write
// does not drop the fields this lifecycler does not use.
func (i *PartitionLifecycler) loadTokenFile() (*TokenFile, error) {
	t, err := LoadTokenFile(i.cfg.TokensFilePath)
	if err != nil {
		return nil, err
	}

	// Neither lifecycler writes such a state, so one here came from outside.
	if !partitionStateCanBeSaved(t.PreviousState) {
		level.Warn(i.logger).Log("msg", "token file holds a state an instance cannot come back in, using ACTIVE instead", "state", t.PreviousState, "path", i.cfg.TokensFilePath)
		t.PreviousState = ACTIVE
	}

	i.stateMtx.Lock()
	defer i.stateMtx.Unlock()

	i.tokenFile = t
	level.Info(i.logger).Log("msg", "loaded token file", "partition", t.PartitionID, "state", t.PreviousState, "num_tokens", len(t.Tokens), "path", i.cfg.TokensFilePath)
	return t, nil
}

// member returns this instance's membership record with the given state.
func (i *PartitionLifecycler) member(state InstanceState) PartitionMember {
	return PartitionMember{ID: i.ID, Addr: i.Addr, Zone: i.Zone, State: state}
}

// partitionRingDescFrom returns the ring a CAS callback was handed, or an empty
// one when the ring key does not exist yet.
func partitionRingDescFrom(in any) *PartitionRingDesc {
	if desc, ok := in.(*PartitionRingDesc); ok && desc != nil {
		return desc
	}
	return NewPartitionRingDesc()
}

// restoredMemberState returns the state an existing member comes back in. A
// member found part-way through joining starts that over, and one left behind by
// an unclean shutdown comes back in the state it saved.
func restoredMemberState(stored, previous InstanceState, autoJoinOnStartup bool) InstanceState {
	switch stored {
	case JOINING:
		return PENDING
	case LEAVING:
		if autoJoinOnStartup {
			return previous
		}
		return PENDING
	default:
		return stored
	}
}

// partitionZoneHolder returns the ID of a live member of the partition, other
// than instanceID, that holds the given zone.
func partitionZoneHolder(p PartitionDesc, instanceID, zone string) (string, bool) {
	for id, inst := range p.Instances {
		// Defensive: callers run only when this instance has no live entry here,
		// so its own entry is absent or a tombstone.
		if id != instanceID && inst.State != LEFT && inst.Zone == zone {
			return id, true
		}
	}
	return "", false
}

// partitionLifecyclerMetrics are one PartitionLifecycler's metrics. The names are
// distinct from LifecyclerMetrics', so both sets fit in one registry.
type partitionLifecyclerMetrics struct {
	heartbeats              prometheus.Counter
	heartbeatFailures       prometheus.Counter
	lastSuccessfulHeartbeat prometheus.Gauge
	shutdownDuration        *prometheus.HistogramVec
	partitionState          *prometheus.GaugeVec
}

func newPartitionLifecyclerMetrics(ringName string, reg prometheus.Registerer) *partitionLifecyclerMetrics {
	return &partitionLifecyclerMetrics{
		heartbeats: promauto.With(reg).NewCounter(prometheus.CounterOpts{
			Name:        "member_partition_ring_heartbeats_total",
			Help:        "The total number of heartbeats attempted against the partition ring, successful or not.",
			ConstLabels: prometheus.Labels{"name": ringName},
		}),
		heartbeatFailures: promauto.With(reg).NewCounter(prometheus.CounterOpts{
			Name:        "member_partition_ring_heartbeat_failures_total",
			Help:        "The total number of heartbeats that failed to reach the partition ring's KV store.",
			ConstLabels: prometheus.Labels{"name": ringName},
		}),
		lastSuccessfulHeartbeat: promauto.With(reg).NewGauge(prometheus.GaugeOpts{
			Name:        "member_partition_ring_last_successful_heartbeat_timestamp_seconds",
			Help:        "Unix timestamp of the last heartbeat that left this instance's entry current in the partition ring.",
			ConstLabels: prometheus.Labels{"name": ringName},
		}),
		shutdownDuration: promauto.With(reg).NewHistogramVec(prometheus.HistogramOpts{
			Name:                            "member_partition_ring_shutdown_duration_seconds",
			Help:                            "Duration (in seconds) of the partition ring shutdown procedure (ie. flush).",
			Buckets:                         prometheus.ExponentialBuckets(10, 2, 8), // Biggest bucket is 10*2^(9-1) = 2560, or 42 mins.
			ConstLabels:                     prometheus.Labels{"name": ringName},
			NativeHistogramBucketFactor:     1.1,
			NativeHistogramMaxBucketNumber:  100,
			NativeHistogramMinResetDuration: time.Hour,
		}, []string{"op", "status"}),
		partitionState: promauto.With(reg).NewGaugeVec(prometheus.GaugeOpts{
			Name:        "member_partition_ring_partition_state",
			Help:        "Set to 1 for the state of the partition this instance is a member of, and 0 for every other state.",
			ConstLabels: prometheus.Labels{"name": ringName},
		}, []string{"state"}),
	}
}

// observePartitionState publishes the state of the partition this instance is a
// member of, as one series per state name.
func (m *partitionLifecyclerMetrics) observePartitionState(state PartitionState) {
	m.clearPartitionState()
	m.partitionState.WithLabelValues(state.String()).Set(1)
}

// clearPartitionState sets every state series to 0, for an instance whose
// partition is not in the ring.
func (m *partitionLifecyclerMetrics) clearPartitionState() {
	for _, name := range PartitionState_name {
		m.partitionState.WithLabelValues(name).Set(0)
	}
}
