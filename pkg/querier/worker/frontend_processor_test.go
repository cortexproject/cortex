package worker

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/go-kit/log"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/weaveworks/common/httpgrpc"
	"go.uber.org/atomic"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"github.com/cortexproject/cortex/pkg/frontend/v1/frontendv1pb"
	"github.com/cortexproject/cortex/pkg/util/concurrency"
	"github.com/cortexproject/cortex/pkg/util/test"
)

func TestRecvFailDoesntCancelProcess(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// We use random port here, hopefully without any gRPC server.
	cc, err := grpc.NewClient("localhost:999", grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)

	cfg := Config{}
	mgr := newFrontendProcessor(cfg, nil, log.NewNopLogger())
	running := atomic.NewBool(false)
	go func() {
		running.Store(true)
		defer running.Store(false)

		mgr.processQueriesOnSingleStream(ctx, cc, "test:12345")
	}()

	test.Poll(t, time.Second, true, func() any {
		return running.Load()
	})

	// Wait a bit, and verify that processQueriesOnSingleStream is still running, and hasn't stopped
	// just because it cannot contact frontend.
	time.Sleep(100 * time.Millisecond)
	assert.Equal(t, true, running.Load())

	cancel()
	test.Poll(t, time.Second, false, func() any {
		return running.Load()
	})
}

func TestContextCancelStopsProcess(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// We use random port here, hopefully without any gRPC server.
	cc, err := grpc.NewClient("localhost:999", grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)

	pm := newProcessorManager(ctx, &mockProcessor{}, cc, "test")
	pm.concurrency(1)

	test.Poll(t, time.Second, 1, func() any {
		return int(pm.currentProcessors.Load())
	})

	cancel()

	test.Poll(t, time.Second, 0, func() any {
		return int(pm.currentProcessors.Load())
	})

	pm.stop()
	test.Poll(t, time.Second, 0, func() any {
		return int(pm.currentProcessors.Load())
	})
}

// cancelingFrontendServer closes every stream with codes.Canceled after asking for the querier ID.
// With dispatchRequest it imitates the v1 query-frontend cancelling an in-flight query: it dispatches
// one request, then closes the stream by returning the request's context error. Without it, the
// stream is closed before any request, as a proxy resetting the stream would.
type cancelingFrontendServer struct {
	frontendv1pb.UnimplementedFrontendServer
	dispatchRequest bool
	loops           atomic.Int32
}

func (s *cancelingFrontendServer) Process(srv frontendv1pb.Frontend_ProcessServer) error {
	if err := srv.Send(&frontendv1pb.FrontendToClient{Type: frontendv1pb.GET_ID}); err != nil {
		return err
	}
	if _, err := srv.Recv(); err != nil {
		return err
	}
	s.loops.Inc()

	if s.dispatchRequest {
		if err := srv.Send(&frontendv1pb.FrontendToClient{Type: frontendv1pb.HTTP_REQUEST, HttpRequest: &httpgrpc.HTTPRequest{}}); err != nil {
			return err
		}
	}
	return context.Canceled
}

func TestFrontendProcessor_CanceledStream(t *testing.T) {
	t.Parallel()

	for name, tc := range map[string]struct {
		dispatchRequest bool
		minLoops        int32
		maxLoops        int32 // If set, the most streams that may be opened in the first 2s.
		expectedLevel   string
	}{
		// See TestSchedulerProcessor_CanceledStream for the timing.
		"closed by the frontend to cancel a query": {dispatchRequest: true, minLoops: 7, expectedLevel: "debug"},
		// No stream delivered a request, so the backoff must keep growing: the 7th stream cannot be
		// opened before 2.35s. If the backoff were reset on every stream, about 20 would be opened in 2s.
		"closed before any request": {dispatchRequest: false, minLoops: 2, maxLoops: 6, expectedLevel: "error"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			server := &cancelingFrontendServer{dispatchRequest: tc.dispatchRequest}
			grpcServer := grpc.NewServer()
			frontendv1pb.RegisterFrontendServer(grpcServer, server)

			lis, err := net.Listen("tcp", "localhost:0")
			require.NoError(t, err)
			go func() { _ = grpcServer.Serve(lis) }()
			t.Cleanup(grpcServer.Stop)

			conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
			require.NoError(t, err)
			t.Cleanup(func() { _ = conn.Close() })

			logs := &concurrency.SyncBuffer{}
			cfg := Config{}
			cfg.GRPCClientConfig.MaxSendMsgSize = 100 << 20
			fp := newFrontendProcessor(cfg, blockingRequestHandler(), log.NewLogfmtLogger(logs))

			start := time.Now()
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			done := make(chan struct{})
			go func() {
				defer close(done)
				fp.processQueriesOnSingleStream(ctx, conn, lis.Addr().String())
			}()

			test.Poll(t, 2*time.Second, true, func() any {
				return server.loops.Load() >= tc.minLoops
			})
			if tc.maxLoops > 0 {
				time.Sleep(time.Until(start.Add(2 * time.Second)))
				require.LessOrEqual(t, server.loops.Load(), tc.maxLoops)
			}
			cancel()
			<-done

			debugLines := logLines(logs.String(), "debug", `msg="stream to frontend canceled"`)
			// Also matches the error logged when sending the response of a cancelled query on the closed stream.
			errorLines := logLines(logs.String(), "error", `msg="error processing requests"`)
			if tc.expectedLevel == "debug" {
				require.NotEmpty(t, debugLines)
				require.Empty(t, errorLines)
			} else {
				require.NotEmpty(t, errorLines)
			}
		})
	}
}

// mockFrontendProcessClient is a frontendv1pb.Frontend_ProcessClient returning the given messages
// from Recv, then err.
type mockFrontendProcessClient struct {
	grpc.ClientStream
	ctx  context.Context
	msgs []*frontendv1pb.FrontendToClient
	err  error
}

func (m *mockFrontendProcessClient) Context() context.Context { return m.ctx }

func (m *mockFrontendProcessClient) Send(*frontendv1pb.ClientToFrontend) error { return nil }

func (m *mockFrontendProcessClient) Recv() (*frontendv1pb.FrontendToClient, error) {
	if len(m.msgs) == 0 {
		return nil, m.err
	}
	msg := m.msgs[0]
	m.msgs = m.msgs[1:]
	return msg, nil
}

func TestFrontendProcessor_ProcessReportsReceivedRequest(t *testing.T) {
	t.Parallel()

	getID := &frontendv1pb.FrontendToClient{Type: frontendv1pb.GET_ID}
	httpRequest := &frontendv1pb.FrontendToClient{Type: frontendv1pb.HTTP_REQUEST, HttpRequest: &httpgrpc.HTTPRequest{}}

	for name, tc := range map[string]struct {
		msgs                    []*frontendv1pb.FrontendToClient
		expectedReceivedRequest bool
	}{
		"stream closed after a request was received": {msgs: []*frontendv1pb.FrontendToClient{getID, httpRequest}, expectedReceivedRequest: true},
		"stream closed after only GET_ID":            {msgs: []*frontendv1pb.FrontendToClient{getID}, expectedReceivedRequest: false},
		"stream closed before any message":           {expectedReceivedRequest: false},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			c := &mockFrontendProcessClient{ctx: t.Context(), msgs: tc.msgs, err: status.Error(codes.Canceled, context.Canceled.Error())}

			cfg := Config{}
			cfg.GRPCClientConfig.MaxSendMsgSize = 100 << 20
			fp := newFrontendProcessor(cfg, blockingRequestHandler(), log.NewNopLogger()).(*frontendProcessor)
			receivedRequest, err := fp.process(c)

			require.Equal(t, codes.Canceled, status.Code(err))
			require.Equal(t, tc.expectedReceivedRequest, receivedRequest)
		})
	}
}

func TestIsExpectedStreamCancel(t *testing.T) {
	t.Parallel()

	canceled := status.Error(codes.Canceled, context.Canceled.Error())
	unavailable := status.Error(codes.Unavailable, "connection reset")
	stopped, stop := context.WithCancel(context.Background())
	stop()

	for name, tc := range map[string]struct {
		ctx             context.Context
		receivedRequest bool
		err             error
		expected        bool
	}{
		"canceled after a request":                    {ctx: context.Background(), receivedRequest: true, err: canceled, expected: true},
		"canceled while the worker stops":             {ctx: stopped, receivedRequest: false, err: canceled, expected: true},
		"canceled before any request, worker running": {ctx: context.Background(), receivedRequest: false, err: canceled, expected: false},
		"not canceled":                                {ctx: context.Background(), receivedRequest: true, err: unavailable, expected: false},
	} {
		t.Run(name, func(t *testing.T) {
			require.Equal(t, tc.expected, isExpectedStreamCancel(tc.ctx, tc.receivedRequest, tc.err))
		})
	}
}
