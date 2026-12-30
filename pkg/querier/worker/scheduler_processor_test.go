package worker

import (
	"context"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/go-kit/log"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"github.com/weaveworks/common/httpgrpc"
	"go.uber.org/atomic"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/cortexproject/cortex/pkg/frontend/v2/frontendv2pb"
	"github.com/cortexproject/cortex/pkg/querier/stats"
	"github.com/cortexproject/cortex/pkg/scheduler/schedulerpb"
	"github.com/cortexproject/cortex/pkg/util/concurrency"
	"github.com/cortexproject/cortex/pkg/util/test"
)

// mock querier request handler
type mockRequestHandler struct {
	mock.Mock
}

func (m *mockRequestHandler) Handle(ctx context.Context, req *httpgrpc.HTTPRequest) (*httpgrpc.HTTPResponse, error) {
	args := m.Called(ctx, req)
	return args.Get(0).(*httpgrpc.HTTPResponse), args.Error(1)
}

type mockFrontendForQuerierServer struct {
	mock.Mock
}

func (m *mockFrontendForQuerierServer) QueryResult(_ context.Context, _ *frontendv2pb.QueryResultRequest) (*frontendv2pb.QueryResultResponse, error) {
	return &frontendv2pb.QueryResultResponse{}, nil
}

type mockSchedulerForQuerierClient struct {
	mock.Mock
}

func (m *mockSchedulerForQuerierClient) QuerierLoop(ctx context.Context, opts ...grpc.CallOption) (schedulerpb.SchedulerForQuerier_QuerierLoopClient, error) {
	args := m.Called(ctx, opts)
	return args.Get(0).(schedulerpb.SchedulerForQuerier_QuerierLoopClient), args.Error(1)
}

func (m *mockSchedulerForQuerierClient) NotifyQuerierShutdown(ctx context.Context, in *schedulerpb.NotifyQuerierShutdownRequest, opts ...grpc.CallOption) (*schedulerpb.NotifyQuerierShutdownResponse, error) {
	args := m.Called(ctx, in, opts)
	return args.Get(0).(*schedulerpb.NotifyQuerierShutdownResponse), args.Error(1)
}

// mock SchedulerForQuerier_QuerierLoopClient
type mockQuerierLoopClient struct {
	ctx context.Context
	mock.Mock
}

func (m *mockQuerierLoopClient) Send(msg *schedulerpb.QuerierToScheduler) error {
	args := m.Called(msg)
	return args.Error(0)
}

func (m *mockQuerierLoopClient) Recv() (*schedulerpb.SchedulerToQuerier, error) {
	args := m.Called()

	if fn, ok := args.Get(0).(func() (*schedulerpb.SchedulerToQuerier, error)); ok {
		return fn()
	}

	return args.Get(0).(*schedulerpb.SchedulerToQuerier), args.Error(1)
}

func (m *mockQuerierLoopClient) Header() (metadata.MD, error) {
	args := m.Called()
	return args.Get(0).(metadata.MD), args.Error(1)
}

func (m *mockQuerierLoopClient) Trailer() metadata.MD {
	args := m.Called()
	return args.Get(0).(metadata.MD)
}

func (m *mockQuerierLoopClient) CloseSend() error {
	args := m.Called()
	return args.Error(0)
}

func (m *mockQuerierLoopClient) Context() context.Context {
	args := m.Called()
	return args.Get(0).(context.Context)
}

func (m *mockQuerierLoopClient) SendMsg(msg any) error {
	args := m.Called(msg)
	return args.Error(0)
}

func (m *mockQuerierLoopClient) RecvMsg(msg any) error {
	args := m.Called(msg)
	return args.Error(0)
}

// To show https://github.com/cortexproject/cortex/issues/6599 issue has been resolved
func Test_ToShowNotPanic_RelatedIssue6599(t *testing.T) {
	cfg := Config{}
	frontendAddress := ":50001"
	userID := "user-1"
	recvCount := 20000

	ctx, cancel := context.WithTimeout(context.Background(), time.Second*3)
	defer cancel()

	recvCall := atomic.Uint32{}

	// mocking query scheduler
	querierLoopClient := &mockQuerierLoopClient{}
	querierLoopClient.ctx = ctx
	querierLoopClient.On("Send", mock.Anything).Return(nil)
	querierLoopClient.On("Context").Return(querierLoopClient.ctx)
	querierLoopClient.On("Recv").Return(func() (*schedulerpb.SchedulerToQuerier, error) {
		recvCall.Add(1)
		if recvCall.Load() <= uint32(recvCount) {
			return &schedulerpb.SchedulerToQuerier{
				QueryID:         1,
				HttpRequest:     &httpgrpc.HTTPRequest{},
				FrontendAddress: frontendAddress,
				UserID:          userID,
				StatsEnabled:    true,
			}, nil
		} else {
			<-querierLoopClient.ctx.Done()
			return nil, context.Canceled
		}

	})

	requestHandler := &mockRequestHandler{}
	requestHandler.On("Handle", mock.Anything, mock.Anything).Run(func(args mock.Arguments) {
		stat := stats.FromContext(args.Get(0).(context.Context))

		// imitate add query-stat at fetchSeriesFromStores
		go stat.AddFetchedChunkBytes(10)
	}).Return(&httpgrpc.HTTPResponse{}, nil)

	sp, _ := newSchedulerProcessor(cfg, requestHandler, log.NewNopLogger(), nil, "")
	schedulerClient := &mockSchedulerForQuerierClient{}
	schedulerClient.On("QuerierLoop", mock.Anything, mock.Anything).Return(querierLoopClient, nil)

	sp.schedulerClientFactory = func(conn *grpc.ClientConn) schedulerpb.SchedulerForQuerierClient {
		return schedulerClient
	}

	// frontendForQuerierServer
	grpcServer := grpc.NewServer()
	server := &mockFrontendForQuerierServer{}
	frontendv2pb.RegisterFrontendForQuerierServer(grpcServer, server)

	lis, err := net.Listen("tcp", frontendAddress)
	require.NoError(t, err)
	stopChan := make(chan struct{})
	go func() {
		defer close(stopChan)
		if err := grpcServer.Serve(lis); err != nil {
			return
		}
	}()
	defer func() {
		grpcServer.GracefulStop()
		<-stopChan // Wait util stop complete
	}()

	sp.processQueriesOnSingleStream(ctx, nil, lis.Addr().String())
}

// logLines returns the log lines at the given level containing msg.
func logLines(logs, lvl, msg string) []string {
	var lines []string
	for line := range strings.SplitSeq(logs, "\n") {
		if strings.Contains(line, "level="+lvl) && strings.Contains(line, msg) {
			lines = append(lines, line)
		}
	}
	return lines
}

// blockingRequestHandler returns a handler that runs until the query context is cancelled.
func blockingRequestHandler() *mockRequestHandler {
	handler := &mockRequestHandler{}
	handler.On("Handle", mock.Anything, mock.Anything).Run(func(args mock.Arguments) {
		<-args.Get(0).(context.Context).Done()
	}).Return(&httpgrpc.HTTPResponse{}, nil)
	return handler
}

// cancelingSchedulerServer closes every stream with codes.Canceled. With dispatchRequest it imitates
// the query-scheduler cancelling an in-flight query: it dispatches one request, then closes the
// stream by returning the request's context error. Without it, the stream is closed before any
// request, as a proxy resetting the stream would.
type cancelingSchedulerServer struct {
	schedulerpb.UnimplementedSchedulerForQuerierServer
	dispatchRequest bool
	loops           atomic.Int32
}

func (s *cancelingSchedulerServer) QuerierLoop(srv schedulerpb.SchedulerForQuerier_QuerierLoopServer) error {
	if _, err := srv.Recv(); err != nil {
		return err
	}
	s.loops.Inc()

	if s.dispatchRequest {
		if err := srv.Send(&schedulerpb.SchedulerToQuerier{QueryID: 1, UserID: "user-1", HttpRequest: &httpgrpc.HTTPRequest{}}); err != nil {
			return err
		}
	}
	return context.Canceled
}

func TestSchedulerProcessor_CanceledStream(t *testing.T) {
	t.Parallel()

	for name, tc := range map[string]struct {
		dispatchRequest bool
		minLoops        int32
		maxLoops        int32 // If set, the most streams that may be opened in the first 2s.
		expectedLevel   string
	}{
		// Every stream delivered a request before it was closed, so the backoff must start over
		// each time and a reconnect waits at most 2*MinBackoff. Without the reset, the 7th stream
		// could not be opened before 50+100+200+400+800+800ms = 2.35s.
		"closed by the scheduler to cancel a query": {dispatchRequest: true, minLoops: 7, expectedLevel: "debug"},
		// No stream delivered a request, so the backoff must keep growing: the 7th stream cannot be
		// opened before 2.35s. If the backoff were reset on every stream, about 20 would be opened in 2s.
		"closed before any request": {dispatchRequest: false, minLoops: 2, maxLoops: 6, expectedLevel: "error"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			server := &cancelingSchedulerServer{dispatchRequest: tc.dispatchRequest}
			grpcServer := grpc.NewServer()
			schedulerpb.RegisterSchedulerForQuerierServer(grpcServer, server)

			lis, err := net.Listen("tcp", "localhost:0")
			require.NoError(t, err)
			go func() { _ = grpcServer.Serve(lis) }()
			t.Cleanup(grpcServer.Stop)

			conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
			require.NoError(t, err)
			t.Cleanup(func() { _ = conn.Close() })

			logs := &concurrency.SyncBuffer{}
			sp, _ := newSchedulerProcessor(Config{}, blockingRequestHandler(), log.NewLogfmtLogger(logs), nil, "")

			start := time.Now()
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			done := make(chan struct{})
			go func() {
				defer close(done)
				sp.processQueriesOnSingleStream(ctx, conn, lis.Addr().String())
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

			debugLines := logLines(logs.String(), "debug", `msg="stream to scheduler canceled"`)
			errorLines := logLines(logs.String(), "error", `msg="error processing requests from scheduler"`)
			if tc.expectedLevel == "debug" {
				require.NotEmpty(t, debugLines)
				require.Empty(t, errorLines)
			} else {
				require.NotEmpty(t, errorLines)
			}
		})
	}
}

func TestSchedulerProcessor_QuerierLoopReportsReceivedRequest(t *testing.T) {
	t.Parallel()

	canceled := status.Error(codes.Canceled, context.Canceled.Error())

	for name, tc := range map[string]struct {
		receiveRequest bool
	}{
		"stream closed after a request was received": {receiveRequest: true},
		"stream closed before any request":           {receiveRequest: false},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			streamCtx := t.Context()
			c := &mockQuerierLoopClient{ctx: streamCtx}
			c.On("Context").Return(streamCtx)
			if tc.receiveRequest {
				c.On("Recv").Return(&schedulerpb.SchedulerToQuerier{QueryID: 1, UserID: "user-1", HttpRequest: &httpgrpc.HTTPRequest{}}, nil).Once()
			}
			c.On("Recv").Return((*schedulerpb.SchedulerToQuerier)(nil), canceled)

			sp, _ := newSchedulerProcessor(Config{}, blockingRequestHandler(), log.NewNopLogger(), nil, "")
			receivedRequest, err := sp.querierLoop(c, "test:12345")

			require.Equal(t, codes.Canceled, status.Code(err))
			require.Equal(t, tc.receiveRequest, receivedRequest)
		})
	}
}
