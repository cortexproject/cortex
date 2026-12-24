package scheduler

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-kit/log"
	"github.com/opentracing/opentracing-go"
	"github.com/prometheus/client_golang/prometheus"
	promtest "github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
	"github.com/thanos-io/promql-engine/logicalplan"
	"github.com/uber/jaeger-client-go/config"
	"github.com/weaveworks/common/httpgrpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/cortexproject/cortex/pkg/distributed_execution"
	frontendv1 "github.com/cortexproject/cortex/pkg/frontend/v1"
	"github.com/cortexproject/cortex/pkg/frontend/v2/frontendv2pb"
	"github.com/cortexproject/cortex/pkg/scheduler/schedulerpb"
	"github.com/cortexproject/cortex/pkg/util/flagext"
	"github.com/cortexproject/cortex/pkg/util/httpgrpcutil"
	"github.com/cortexproject/cortex/pkg/util/services"
	"github.com/cortexproject/cortex/pkg/util/test"
	"github.com/cortexproject/cortex/pkg/util/users"
)

const testMaxOutstandingPerTenant = 5

func setupScheduler(t *testing.T, reg prometheus.Registerer, distributedExecEnabled bool) (*Scheduler, schedulerpb.SchedulerForFrontendClient, schedulerpb.SchedulerForQuerierClient) {
	return setupSchedulerWithTenantResolver(t, reg, distributedExecEnabled, nil)
}

func setupSchedulerWithTenantResolver(t *testing.T, reg prometheus.Registerer, distributedExecEnabled bool, tenantResolver users.Resolver) (*Scheduler, schedulerpb.SchedulerForFrontendClient, schedulerpb.SchedulerForQuerierClient) {
	cfg := Config{}
	flagext.DefaultValues(&cfg)
	s, err := NewScheduler(cfg, frontendv1.MockLimits{Queriers: 2, MaxOutstanding: testMaxOutstandingPerTenant}, tenantResolver, log.NewNopLogger(), reg, distributedExecEnabled)
	require.NoError(t, err)

	server := grpc.NewServer()
	schedulerpb.RegisterSchedulerForFrontendServer(server, s)
	schedulerpb.RegisterSchedulerForQuerierServer(server, s)

	require.NoError(t, services.StartAndAwaitRunning(context.Background(), s))
	t.Cleanup(func() {
		_ = services.StopAndAwaitTerminated(context.Background(), s)
	})

	l, err := net.Listen("tcp", "")
	require.NoError(t, err)

	go func() {
		_ = server.Serve(l)
	}()

	t.Cleanup(func() {
		_ = l.Close()
	})

	c, err := grpc.NewClient(l.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)

	t.Cleanup(func() {
		_ = c.Close()
	})

	return s, schedulerpb.NewSchedulerForFrontendClient(c), schedulerpb.NewSchedulerForQuerierClient(c)
}

func TestSchedulerBasicEnqueue(t *testing.T) {
	scheduler, frontendClient, querierClient := setupScheduler(t, nil, false)

	frontendLoop := initFrontendLoop(t, frontendClient, "frontend-12345")
	frontendToScheduler(t, frontendLoop, &schedulerpb.FrontendToScheduler{
		Type:        schedulerpb.ENQUEUE,
		QueryID:     1,
		UserID:      "test",
		HttpRequest: &httpgrpc.HTTPRequest{Method: "GET", Url: "/hello"},
	})

	{
		querierLoop, err := querierClient.QuerierLoop(context.Background())
		require.NoError(t, err)
		require.NoError(t, querierLoop.Send(&schedulerpb.QuerierToScheduler{QuerierID: "querier-1"}))

		msg2, err := querierLoop.Recv()
		require.NoError(t, err)
		require.Equal(t, uint64(1), msg2.QueryID)
		require.Equal(t, "frontend-12345", msg2.FrontendAddress)
		require.Equal(t, "GET", msg2.HttpRequest.Method)
		require.Equal(t, "/hello", msg2.HttpRequest.Url)
		require.NoError(t, querierLoop.Send(&schedulerpb.QuerierToScheduler{}))
	}

	verifyNoTrackedRequestsLeft(t, scheduler)
}

func TestSchedulerEnqueueWithCancel(t *testing.T) {
	scheduler, frontendClient, querierClient := setupScheduler(t, nil, false)

	frontendLoop := initFrontendLoop(t, frontendClient, "frontend-12345")
	frontendToScheduler(t, frontendLoop, &schedulerpb.FrontendToScheduler{
		Type:        schedulerpb.ENQUEUE,
		QueryID:     1,
		UserID:      "test",
		HttpRequest: &httpgrpc.HTTPRequest{Method: "GET", Url: "/hello"},
	})

	frontendToScheduler(t, frontendLoop, &schedulerpb.FrontendToScheduler{
		Type:    schedulerpb.CANCEL,
		QueryID: 1,
	})

	querierLoop := initQuerierLoop(t, querierClient, "querier-1")

	verifyQuerierDoesntReceiveRequest(t, querierLoop, 500*time.Millisecond)
	verifyNoTrackedRequestsLeft(t, scheduler)
}

func initQuerierLoop(t *testing.T, querierClient schedulerpb.SchedulerForQuerierClient, querier string) schedulerpb.SchedulerForQuerier_QuerierLoopClient {
	querierLoop, err := querierClient.QuerierLoop(context.Background())
	require.NoError(t, err)
	require.NoError(t, querierLoop.Send(&schedulerpb.QuerierToScheduler{QuerierID: querier}))

	return querierLoop
}

func TestSchedulerEnqueueByMultipleFrontendsWithCancel(t *testing.T) {
	scheduler, frontendClient, querierClient := setupScheduler(t, nil, false)

	frontendLoop1 := initFrontendLoop(t, frontendClient, "frontend-1")
	frontendLoop2 := initFrontendLoop(t, frontendClient, "frontend-2")

	frontendToScheduler(t, frontendLoop1, &schedulerpb.FrontendToScheduler{
		Type:        schedulerpb.ENQUEUE,
		QueryID:     1,
		UserID:      "test",
		HttpRequest: &httpgrpc.HTTPRequest{Method: "GET", Url: "/hello1"},
	})

	frontendToScheduler(t, frontendLoop2, &schedulerpb.FrontendToScheduler{
		Type:        schedulerpb.ENQUEUE,
		QueryID:     1,
		UserID:      "test",
		HttpRequest: &httpgrpc.HTTPRequest{Method: "GET", Url: "/hello2"},
	})

	// Cancel first query by first frontend.
	frontendToScheduler(t, frontendLoop1, &schedulerpb.FrontendToScheduler{
		Type:    schedulerpb.CANCEL,
		QueryID: 1,
	})

	querierLoop := initQuerierLoop(t, querierClient, "querier-1")

	// Let's verify that we can receive query 1 from frontend-2.
	msg, err := querierLoop.Recv()
	require.NoError(t, err)
	require.Equal(t, uint64(1), msg.QueryID)
	require.Equal(t, "frontend-2", msg.FrontendAddress)
	// Must notify scheduler back about finished processing, or it will not send more requests (nor remove "current" request from tracked ones).
	require.NoError(t, querierLoop.Send(&schedulerpb.QuerierToScheduler{}))

	// But nothing else.
	verifyQuerierDoesntReceiveRequest(t, querierLoop, 500*time.Millisecond)
	verifyNoTrackedRequestsLeft(t, scheduler)
}

func TestSchedulerEnqueueWithFrontendDisconnect(t *testing.T) {
	scheduler, frontendClient, querierClient := setupScheduler(t, nil, false)

	frontendLoop := initFrontendLoop(t, frontendClient, "frontend-12345")
	frontendToScheduler(t, frontendLoop, &schedulerpb.FrontendToScheduler{
		Type:        schedulerpb.ENQUEUE,
		QueryID:     1,
		UserID:      "test",
		HttpRequest: &httpgrpc.HTTPRequest{Method: "GET", Url: "/hello"},
	})

	// Wait until the frontend has connected to the scheduler.
	test.Poll(t, time.Second, float64(1), func() any {
		return promtest.ToFloat64(scheduler.connectedFrontendClients)
	})

	// Disconnect frontend.
	require.NoError(t, frontendLoop.CloseSend())

	// Wait until the frontend has disconnected.
	test.Poll(t, time.Second, float64(0), func() any {
		return promtest.ToFloat64(scheduler.connectedFrontendClients)
	})

	querierLoop := initQuerierLoop(t, querierClient, "querier-1")

	verifyQuerierDoesntReceiveRequest(t, querierLoop, 500*time.Millisecond)
	verifyNoTrackedRequestsLeft(t, scheduler)
}

func TestCancelRequestInProgress(t *testing.T) {
	scheduler, frontendClient, querierClient := setupScheduler(t, nil, false)

	frontendLoop := initFrontendLoop(t, frontendClient, "frontend-12345")
	frontendToScheduler(t, frontendLoop, &schedulerpb.FrontendToScheduler{
		Type:        schedulerpb.ENQUEUE,
		QueryID:     1,
		UserID:      "test",
		HttpRequest: &httpgrpc.HTTPRequest{Method: "GET", Url: "/hello"},
	})

	querierLoop, err := querierClient.QuerierLoop(context.Background())
	require.NoError(t, err)
	require.NoError(t, querierLoop.Send(&schedulerpb.QuerierToScheduler{QuerierID: "querier-1"}))

	_, err = querierLoop.Recv()
	require.NoError(t, err)

	// At this point, scheduler assumes that querier is processing the request (until it receives empty QuerierToScheduler message back).
	// Simulate frontend disconnect.
	require.NoError(t, frontendLoop.CloseSend())

	// Add a little sleep to make sure that scheduler notices frontend disconnect.
	time.Sleep(500 * time.Millisecond)

	// Report back end of request processing. This should return error, since the QuerierLoop call has finished on scheduler.
	// Note: testing on querierLoop.Context() cancellation didn't work :(
	err = querierLoop.Send(&schedulerpb.QuerierToScheduler{})
	require.Error(t, err)

	verifyNoTrackedRequestsLeft(t, scheduler)
}

func TestTracingContext(t *testing.T) {
	scheduler, frontendClient, _ := setupScheduler(t, nil, false)

	frontendLoop := initFrontendLoop(t, frontendClient, "frontend-12345")

	closer, err := config.Configuration{}.InitGlobalTracer("test")
	require.NoError(t, err)
	defer closer.Close()

	req := &schedulerpb.FrontendToScheduler{
		Type:            schedulerpb.ENQUEUE,
		QueryID:         1,
		UserID:          "test",
		HttpRequest:     &httpgrpc.HTTPRequest{Method: "GET", Url: "/hello"},
		FrontendAddress: "frontend-12345",
	}

	sp, _ := opentracing.StartSpanFromContext(context.Background(), "client")
	opentracing.GlobalTracer().Inject(sp.Context(), opentracing.HTTPHeaders, (*httpgrpcutil.HttpgrpcHeadersCarrier)(req.HttpRequest))

	frontendToScheduler(t, frontendLoop, req)

	scheduler.trackedRequestsMu.Lock()
	defer scheduler.trackedRequestsMu.Unlock()
	require.Equal(t, 1, len(scheduler.trackedRequests))

	for _, r := range scheduler.trackedRequests {
		require.NotNil(t, r.parentSpanContext)
	}
}

func TestSchedulerShutdown_FrontendLoop(t *testing.T) {
	scheduler, frontendClient, _ := setupScheduler(t, nil, false)

	frontendLoop := initFrontendLoop(t, frontendClient, "frontend-12345")

	// Stop the scheduler. This will disable receiving new requests from frontends.
	require.NoError(t, services.StopAndAwaitTerminated(context.Background(), scheduler))

	// We can still send request to scheduler, but we get shutdown error back.
	require.NoError(t, frontendLoop.Send(&schedulerpb.FrontendToScheduler{
		Type:        schedulerpb.ENQUEUE,
		QueryID:     1,
		UserID:      "test",
		HttpRequest: &httpgrpc.HTTPRequest{Method: "GET", Url: "/hello"},
	}))

	msg, err := frontendLoop.Recv()
	require.NoError(t, err)
	require.True(t, msg.Status == schedulerpb.SHUTTING_DOWN)
}

func TestSchedulerShutdown_QuerierLoop(t *testing.T) {
	scheduler, frontendClient, querierClient := setupScheduler(t, nil, false)

	frontendLoop := initFrontendLoop(t, frontendClient, "frontend-12345")
	frontendToScheduler(t, frontendLoop, &schedulerpb.FrontendToScheduler{
		Type:        schedulerpb.ENQUEUE,
		QueryID:     1,
		UserID:      "test",
		HttpRequest: &httpgrpc.HTTPRequest{Method: "GET", Url: "/hello"},
	})

	// Scheduler now has 1 query. Let's connect querier and fetch it.

	querierLoop, err := querierClient.QuerierLoop(context.Background())
	require.NoError(t, err)
	require.NoError(t, querierLoop.Send(&schedulerpb.QuerierToScheduler{QuerierID: "querier-1"}))

	// Dequeue first query.
	_, err = querierLoop.Recv()
	require.NoError(t, err)

	scheduler.StopAsync()

	// Unblock scheduler loop, to find next request.
	err = querierLoop.Send(&schedulerpb.QuerierToScheduler{})
	require.NoError(t, err)

	// This should now return with error, since scheduler is going down.
	_, err = querierLoop.Recv()
	require.Error(t, err)
}

func TestSchedulerMaxOutstandingRequests(t *testing.T) {
	_, frontendClient, _ := setupScheduler(t, nil, false)

	for i := range testMaxOutstandingPerTenant {
		// coming from different frontends
		fl := initFrontendLoop(t, frontendClient, fmt.Sprintf("frontend-%d", i))
		require.NoError(t, fl.Send(&schedulerpb.FrontendToScheduler{
			Type:        schedulerpb.ENQUEUE,
			QueryID:     uint64(i),
			UserID:      "test", // for same user.
			HttpRequest: &httpgrpc.HTTPRequest{},
		}))

		msg, err := fl.Recv()
		require.NoError(t, err)
		require.True(t, msg.Status == schedulerpb.OK)
	}

	// One more query from the same user will trigger an error.
	fl := initFrontendLoop(t, frontendClient, "extra-frontend")
	require.NoError(t, fl.Send(&schedulerpb.FrontendToScheduler{
		Type:        schedulerpb.ENQUEUE,
		QueryID:     0,
		UserID:      "test",
		HttpRequest: &httpgrpc.HTTPRequest{Method: "GET", Url: "/hello"},
	}))

	msg, err := fl.Recv()
	require.NoError(t, err)
	require.True(t, msg.Status == schedulerpb.TOO_MANY_REQUESTS_PER_TENANT)
}

func TestSchedulerForwardsErrorToFrontend(t *testing.T) {
	_, frontendClient, querierClient := setupScheduler(t, nil, false)

	fm := &frontendMock{resp: map[uint64]*httpgrpc.HTTPResponse{}}
	frontendAddress := ""

	// Setup frontend grpc server
	{
		frontendGrpcServer := grpc.NewServer()
		frontendv2pb.RegisterFrontendForQuerierServer(frontendGrpcServer, fm)

		l, err := net.Listen("tcp", "")
		require.NoError(t, err)

		frontendAddress = l.Addr().String()

		go func() {
			_ = frontendGrpcServer.Serve(l)
		}()

		t.Cleanup(func() {
			_ = l.Close()
		})
	}

	// After preparations, start frontend and querier.
	frontendLoop := initFrontendLoop(t, frontendClient, frontendAddress)
	frontendToScheduler(t, frontendLoop, &schedulerpb.FrontendToScheduler{
		Type:        schedulerpb.ENQUEUE,
		QueryID:     100,
		UserID:      "test",
		HttpRequest: &httpgrpc.HTTPRequest{Method: "GET", Url: "/hello"},
	})

	// Scheduler now has 1 query. We now connect querier, fetch the request, and then close the connection.
	// This will make scheduler to report error back to frontend.

	querierLoop, err := querierClient.QuerierLoop(context.Background())
	require.NoError(t, err)
	require.NoError(t, querierLoop.Send(&schedulerpb.QuerierToScheduler{QuerierID: "querier-1"}))

	// Dequeue first query.
	_, err = querierLoop.Recv()
	require.NoError(t, err)

	// Querier now disconnects, without sending empty message back.
	require.NoError(t, querierLoop.CloseSend())

	// Verify that frontend was notified about request.
	test.Poll(t, 2*time.Second, true, func() any {
		resp := fm.getRequest(100)
		if resp == nil {
			return false
		}

		require.Equal(t, int32(http.StatusInternalServerError), resp.Code)
		return true
	})
}

func TestSchedulerMetrics(t *testing.T) {
	reg := prometheus.NewPedanticRegistry()

	scheduler, frontendClient, _ := setupScheduler(t, reg, false)

	frontendLoop := initFrontendLoop(t, frontendClient, "frontend-12345")
	frontendToScheduler(t, frontendLoop, &schedulerpb.FrontendToScheduler{
		Type:        schedulerpb.ENQUEUE,
		QueryID:     1,
		UserID:      "test",
		HttpRequest: &httpgrpc.HTTPRequest{Method: "GET", Url: "/hello"},
	})
	frontendToScheduler(t, frontendLoop, &schedulerpb.FrontendToScheduler{
		Type:        schedulerpb.ENQUEUE,
		QueryID:     1,
		UserID:      "another",
		HttpRequest: &httpgrpc.HTTPRequest{Method: "GET", Url: "/hello"},
	})

	require.NoError(t, promtest.GatherAndCompare(reg, strings.NewReader(`
		# HELP cortex_query_scheduler_queue_length Number of queries in the queue.
		# TYPE cortex_query_scheduler_queue_length gauge
		cortex_query_scheduler_queue_length{priority="0",type="fifo",user="another"} 1
		cortex_query_scheduler_queue_length{priority="0",type="fifo",user="test"} 1
		# HELP cortex_request_queue_requests_total Total number of query requests going to the request queue.
		# TYPE cortex_request_queue_requests_total counter
		cortex_request_queue_requests_total{priority="0",user="another"} 1
		cortex_request_queue_requests_total{priority="0",user="test"} 1
	`), "cortex_query_scheduler_queue_length", "cortex_request_queue_requests_total"))

	scheduler.cleanupMetricsForInactiveUser("test")

	require.NoError(t, promtest.GatherAndCompare(reg, strings.NewReader(`
		# HELP cortex_query_scheduler_queue_length Number of queries in the queue.
		# TYPE cortex_query_scheduler_queue_length gauge
		cortex_query_scheduler_queue_length{priority="0",type="fifo",user="another"} 1
		# HELP cortex_request_queue_requests_total Total number of query requests going to the request queue.
		# TYPE cortex_request_queue_requests_total counter
		cortex_request_queue_requests_total{priority="0",user="another"} 1
	`), "cortex_query_scheduler_queue_length", "cortex_request_queue_requests_total"))
}

// TestQuerierLoopClient_WithLogicalPlan tests to see if the scheduler enqueues the fragment
// with the expected QueryID, logical plan, and other fragment meta-data
func TestQuerierLoopClient_WithLogicalPlan(t *testing.T) {
	reg := prometheus.NewPedanticRegistry()

	scheduler, frontendClient, querierClient := setupScheduler(t, reg, true)
	frontendLoop := initFrontendLoop(t, frontendClient, "frontend-12345")
	querierLoop, err := querierClient.QuerierLoop(context.Background())
	require.NoError(t, err)

	// CASE 1: request with corrupted logical plan --> expect to fail at un-marshal stage
	require.NoError(t, frontendLoop.Send(&schedulerpb.FrontendToScheduler{
		Type:        schedulerpb.ENQUEUE,
		QueryID:     1,
		UserID:      "test",
		HttpRequest: &httpgrpc.HTTPRequest{Method: "POST", Url: "/hello", Body: []byte("plan=test")},
	}))
	msg, err := frontendLoop.Recv()
	require.NoError(t, err)
	require.True(t, msg.Status == schedulerpb.ERROR)

	// CASE 2: request without logical plan --> expect to not have fragment meta-data
	frontendToScheduler(t, frontendLoop, &schedulerpb.FrontendToScheduler{
		Type:        schedulerpb.ENQUEUE,
		QueryID:     2,
		UserID:      "test2",
		HttpRequest: &httpgrpc.HTTPRequest{Method: "POST", Url: "/hello", Body: []byte{}}, // empty logical plan
	})
	require.NoError(t, promtest.GatherAndCompare(reg, strings.NewReader(`
		# HELP cortex_query_scheduler_queue_length Number of queries in the queue.
		# TYPE cortex_query_scheduler_queue_length gauge
		cortex_query_scheduler_queue_length{priority="0",type="fifo",user="test2"} 1
		# HELP cortex_request_queue_requests_total Total number of query requests going to the request queue.
		# TYPE cortex_request_queue_requests_total counter
		cortex_request_queue_requests_total{priority="0",user="test2"} 1
	`), "cortex_query_scheduler_queue_length", "cortex_request_queue_requests_total"))

	require.NoError(t, querierLoop.Send(&schedulerpb.QuerierToScheduler{QuerierID: "querier-1", QuerierAddress: "localhost:8000"}))

	s2, err := querierLoop.Recv()
	require.NoError(t, err)
	require.Equal(t, uint64(2), s2.QueryID)
	// (the below fields should be empty because the logical plan is not in the request)
	require.Empty(t, s2.FragmentID)
	require.Empty(t, s2.ChildIDtoAddrs)
	require.Empty(t, s2.HttpRequest.Body)
	require.True(t, s2.IsRoot)

	// CASE 3: request with correct logical plan --> expect to have fragment metadata
	scheduler.cleanupMetricsForInactiveUser("test2")

	lp, err := distributed_execution.CreateTestLogicalPlan("up", time.Now(), time.Now(), 0)
	require.NoError(t, err)
	bytesLp, err := logicalplan.Marshal((*lp).Root())
	form := url.Values{}
	form.Set("plan", string(bytesLp)) // this is to imitate how the real format of http request body
	require.NoError(t, err)
	frontendToScheduler(t, frontendLoop, &schedulerpb.FrontendToScheduler{
		Type:        schedulerpb.ENQUEUE,
		QueryID:     3,
		UserID:      "test3",
		HttpRequest: &httpgrpc.HTTPRequest{Method: "POST", Url: "/hello", Body: []byte(form.Encode())},
	})
	require.NoError(t, promtest.GatherAndCompare(reg, strings.NewReader(`
		# HELP cortex_query_scheduler_queue_length Number of queries in the queue.
		# TYPE cortex_query_scheduler_queue_length gauge
		cortex_query_scheduler_queue_length{priority="0",type="fifo",user="test3"} 1
		# HELP cortex_request_queue_requests_total Total number of query requests going to the request queue.
		# TYPE cortex_request_queue_requests_total counter
		cortex_request_queue_requests_total{priority="0",user="test3"} 1
	`), "cortex_query_scheduler_queue_length", "cortex_request_queue_requests_total"))

	require.NoError(t, querierLoop.Send(&schedulerpb.QuerierToScheduler{QuerierID: "querier-1", QuerierAddress: "localhost:8000"}))

	s3, err := querierLoop.Recv()
	require.NoError(t, err)
	require.NotEmpty(t, s3.FragmentID)
	require.Equal(t, uint64(3), s3.QueryID)
	require.Empty(t, s3.ChildIDtoAddrs) // there is only one fragment for the logical plan, so no child plan_fragments
	require.Equal(t, s3.HttpRequest.Body, []byte(form.Encode()))
	require.True(t, s3.IsRoot)
}

// TestQuerierLoopClient_WithLogicalPlan_Fragmented checks if fragments of the logical plan
// can be picked up successfully and have the correct metadata with them
// It also tests scheduler coordination hashmap.
// It acts as an integration test for the scheduler for distributed query execution
// (this test relates to the design of distributed optimizer + fragmenter, so it needs to be adjusted accordingly)
func TestQuerierLoopClient_WithLogicalPlan_Fragmented(t *testing.T) {
	reg := prometheus.NewPedanticRegistry()

	scheduler, frontendClient, querierClient := setupScheduler(t, reg, true)
	scheduler.distributedExecEnabled = true

	frontendLoop := initFrontendLoop(t, frontendClient, "frontend-12345")
	querierLoop, err := querierClient.QuerierLoop(context.Background())
	require.NoError(t, err)

	lp_long, err := distributed_execution.CreateTestLogicalPlan("sum(rate(node_cpu_seconds_total{mode!=\"idle\"}[5m])) + sum(rate(node_memory_Active_bytes[5m]))", time.Now(), time.Now(), 0)
	require.NoError(t, err)

	bytesLp_long, err := logicalplan.Marshal((*lp_long).Root())
	form_long := url.Values{}
	form_long.Set("plan", string(bytesLp_long)) // this is to imitate how the real format of http request body
	require.NoError(t, err)
	frontendToScheduler(t, frontendLoop, &schedulerpb.FrontendToScheduler{
		Type:        schedulerpb.ENQUEUE,
		QueryID:     4,
		UserID:      "test",
		HttpRequest: &httpgrpc.HTTPRequest{Method: "POST", Url: "/hello", Body: []byte(form_long.Encode())},
	})

	// check that there are three fragments enqueued
	require.NoError(t, promtest.GatherAndCompare(reg, strings.NewReader(`
		# HELP cortex_query_scheduler_queue_length Number of queries in the queue.
		# TYPE cortex_query_scheduler_queue_length gauge
		cortex_query_scheduler_queue_length{priority="0",type="fifo",user="test"} 3
		# HELP cortex_request_queue_requests_total Total number of query requests going to the request queue.
		# TYPE cortex_request_queue_requests_total counter
		cortex_request_queue_requests_total{priority="0",user="test"} 3
	`), "cortex_query_scheduler_queue_length", "cortex_request_queue_requests_total"))

	// fragment 1
	require.NoError(t, querierLoop.Send(&schedulerpb.QuerierToScheduler{QuerierID: "querier-1", QuerierAddress: "localhost:8000"}))
	s1, err := querierLoop.Recv()

	require.NoError(t, err)
	require.NotEmpty(t, s1.FragmentID)
	require.Equal(t, uint64(4), s1.QueryID)
	require.Empty(t, s1.ChildIDtoAddrs) // there is only one fragment for the logical plan, so no child plan_fragments
	require.False(t, s1.IsRoot)

	// check if the new address is added to the scheduler's table
	addr1, exist := scheduler.fragmentTable.GetAddrByID(s1.QueryID, s1.FragmentID)
	require.True(t, exist)
	require.Equal(t, addr1, "localhost:8000")
	require.NoError(t, querierLoop.Send(&schedulerpb.QuerierToScheduler{})) // mark ready for the next task

	// fragment 2
	require.NoError(t, querierLoop.Send(&schedulerpb.QuerierToScheduler{QuerierID: "querier-1", QuerierAddress: "localhost:8000"}))
	s2, err := querierLoop.Recv()

	require.NoError(t, err)
	require.NotEmpty(t, s2.FragmentID)
	require.Equal(t, uint64(4), s2.QueryID)
	require.Empty(t, s2.ChildIDtoAddrs) // there is only one fragment for the logical plan, so no child plan_fragments
	require.False(t, s2.IsRoot)

	addr2, exist := scheduler.fragmentTable.GetAddrByID(s2.QueryID, s2.FragmentID)
	require.True(t, exist)
	require.Equal(t, addr2, "localhost:8000")
	require.NoError(t, querierLoop.Send(&schedulerpb.QuerierToScheduler{})) // mark ready for the next task

	// fragment 3
	require.NoError(t, querierLoop.Send(&schedulerpb.QuerierToScheduler{QuerierID: "querier-1", QuerierAddress: "localhost:8000"}))
	s3, err := querierLoop.Recv()
	require.NoError(t, err)
	require.NotEmpty(t, s3.FragmentID)
	require.Equal(t, uint64(4), s3.QueryID)
	require.Equal(t, s3.ChildIDtoAddrs, map[uint64]string{s1.FragmentID: addr1, s2.FragmentID: addr2}) // equal to the child fragment IDs
	require.True(t, s3.IsRoot)
	require.NoError(t, querierLoop.Send(&schedulerpb.QuerierToScheduler{}))

	// check that the 3 fragments have all been picked up
	require.NoError(t, promtest.GatherAndCompare(reg, strings.NewReader(`
		# HELP cortex_query_scheduler_queue_length Number of queries in the queue.
		# TYPE cortex_query_scheduler_queue_length gauge
		cortex_query_scheduler_queue_length{priority="0",type="fifo",user="test"} 0
		# HELP cortex_request_queue_requests_total Total number of query requests going to the request queue.
		# TYPE cortex_request_queue_requests_total counter
		cortex_request_queue_requests_total{priority="0",user="test"} 3
	`), "cortex_query_scheduler_queue_length", "cortex_request_queue_requests_total"))
}

func initFrontendLoop(t *testing.T, client schedulerpb.SchedulerForFrontendClient, frontendAddr string) schedulerpb.SchedulerForFrontend_FrontendLoopClient {
	loop, err := client.FrontendLoop(context.Background())
	require.NoError(t, err)

	require.NoError(t, loop.Send(&schedulerpb.FrontendToScheduler{
		Type:            schedulerpb.INIT,
		FrontendAddress: frontendAddr,
	}))

	// Scheduler acks INIT by sending OK back.
	resp, err := loop.Recv()
	require.NoError(t, err)
	require.True(t, resp.Status == schedulerpb.OK)

	return loop
}

func frontendToScheduler(t *testing.T, frontendLoop schedulerpb.SchedulerForFrontend_FrontendLoopClient, req *schedulerpb.FrontendToScheduler) {
	require.NoError(t, frontendLoop.Send(req))
	msg, err := frontendLoop.Recv()
	require.NoError(t, err)
	require.True(t, msg.Status == schedulerpb.OK)
}

// If this verification succeeds, there will be leaked goroutine left behind. It will be cleaned once grpc server is shut down.
func verifyQuerierDoesntReceiveRequest(t *testing.T, querierLoop schedulerpb.SchedulerForQuerier_QuerierLoopClient, timeout time.Duration) {
	ch := make(chan any, 1)

	go func() {
		m, e := querierLoop.Recv()
		if e != nil {
			ch <- e
		} else {
			ch <- m
		}
	}()

	select {
	case val := <-ch:
		require.Failf(t, "expected timeout", "got %v", val)
	case <-time.After(timeout):
		return
	}
}

func verifyNoTrackedRequestsLeft(t *testing.T, scheduler *Scheduler) {
	test.Poll(t, 1*time.Second, 0, func() any {
		scheduler.trackedRequestsMu.Lock()
		defer scheduler.trackedRequestsMu.Unlock()
		return len(scheduler.trackedRequests)
	})
}

type frontendMock struct {
	mu   sync.Mutex
	resp map[uint64]*httpgrpc.HTTPResponse
}

func (f *frontendMock) QueryResult(_ context.Context, request *frontendv2pb.QueryResultRequest) (*frontendv2pb.QueryResultResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.resp[request.QueryID] = request.HttpResponse
	return &frontendv2pb.QueryResultResponse{}, nil
}

func (f *frontendMock) getRequest(queryID uint64) *httpgrpc.HTTPResponse {
	f.mu.Lock()
	defer f.mu.Unlock()

	return f.resp[queryID]
}

// TestQueryFragmentRegistryCleanupSingleFragment verifies that queryFragmentRegistry
// is properly cleaned up when a single fragment completes (non-fragmenting mode).
func TestQueryFragmentRegistryCleanupSingleFragment(t *testing.T) {
	cfg := Config{}
	flagext.DefaultValues(&cfg)
	s, err := NewScheduler(cfg, frontendv1.MockLimits{Queriers: 2, MaxOutstanding: testMaxOutstandingPerTenant}, nil, log.NewNopLogger(), nil, false)
	require.NoError(t, err)

	frontendAddr := "frontend1"
	queryID := uint64(100)
	fragmentID := uint64(0)

	// Simulate enqueue adding to both maps
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	req := &schedulerRequest{
		frontendAddress: frontendAddr,
		userID:          "user1",
		queryID:         queryID,
		ctx:             ctx,
		ctxCancel:       cancel,
	}

	s.trackedRequestsMu.Lock()
	queryKey := queryKey{frontendAddr: frontendAddr, queryID: queryID}
	s.queryFragmentRegistry[queryKey] = []uint64{fragmentID}
	s.trackedRequests[requestKey{queryKey: queryKey, fragmentID: fragmentID}] = req
	s.trackedRequestsMu.Unlock()

	// Verify both entries exist
	s.trackedRequestsMu.Lock()
	require.Len(t, s.queryFragmentRegistry[queryKey], 1)
	require.Contains(t, s.trackedRequests, requestKey{queryKey: queryKey, fragmentID: fragmentID})
	s.trackedRequestsMu.Unlock()

	// Simulate request completion (cancelAll=false)
	s.cancelRequestAndRemoveFromTracked(frontendAddr, queryID, fragmentID, false)

	// Verify cleanup: both trackedRequests AND queryFragmentRegistry should be cleaned up
	s.trackedRequestsMu.Lock()
	_, registryExists := s.queryFragmentRegistry[queryKey]
	require.False(t, registryExists, "queryFragmentRegistry should be cleaned up when last fragment completes")
	require.NotContains(t, s.trackedRequests, requestKey{queryKey: queryKey, fragmentID: fragmentID}, "trackedRequests should be cleaned up")
	s.trackedRequestsMu.Unlock()
}

// TestQueryFragmentRegistryCleanupMultipleFragments verifies that queryFragmentRegistry
// properly removes only the completed fragment and keeps others when multiple fragments exist.
func TestQueryFragmentRegistryCleanupMultipleFragments(t *testing.T) {
	cfg := Config{}
	flagext.DefaultValues(&cfg)
	s, err := NewScheduler(cfg, frontendv1.MockLimits{Queriers: 2, MaxOutstanding: testMaxOutstandingPerTenant}, nil, log.NewNopLogger(), nil, true)
	require.NoError(t, err)

	frontendAddr := "frontend1"
	queryID := uint64(100)
	fragmentID1 := uint64(0)
	fragmentID2 := uint64(1)
	fragmentID3 := uint64(2)

	// Simulate multiple fragments for the same query
	ctx1, cancel1 := context.WithCancel(context.Background())
	defer cancel1()
	ctx2, cancel2 := context.WithCancel(context.Background())
	defer cancel2()
	ctx3, cancel3 := context.WithCancel(context.Background())
	defer cancel3()

	req1 := &schedulerRequest{
		frontendAddress: frontendAddr,
		userID:          "user1",
		queryID:         queryID,
		ctx:             ctx1,
		ctxCancel:       cancel1,
	}
	req2 := &schedulerRequest{
		frontendAddress: frontendAddr,
		userID:          "user1",
		queryID:         queryID,
		ctx:             ctx2,
		ctxCancel:       cancel2,
	}
	req3 := &schedulerRequest{
		frontendAddress: frontendAddr,
		userID:          "user1",
		queryID:         queryID,
		ctx:             ctx3,
		ctxCancel:       cancel3,
	}

	s.trackedRequestsMu.Lock()
	queryKey := queryKey{frontendAddr: frontendAddr, queryID: queryID}
	s.queryFragmentRegistry[queryKey] = []uint64{fragmentID1, fragmentID2, fragmentID3}
	s.trackedRequests[requestKey{queryKey: queryKey, fragmentID: fragmentID1}] = req1
	s.trackedRequests[requestKey{queryKey: queryKey, fragmentID: fragmentID2}] = req2
	s.trackedRequests[requestKey{queryKey: queryKey, fragmentID: fragmentID3}] = req3
	s.trackedRequestsMu.Unlock()

	// Verify all three fragments exist
	s.trackedRequestsMu.Lock()
	require.Len(t, s.queryFragmentRegistry[queryKey], 3)
	require.Len(t, s.trackedRequests, 3)
	s.trackedRequestsMu.Unlock()

	// Fragment 1 completes
	s.cancelRequestAndRemoveFromTracked(frontendAddr, queryID, fragmentID1, false)

	// Verify fragment 1 removed, but fragments 2 and 3 remain
	s.trackedRequestsMu.Lock()
	require.Len(t, s.queryFragmentRegistry[queryKey], 2, "should have 2 fragments remaining")
	require.ElementsMatch(t, []uint64{fragmentID2, fragmentID3}, s.queryFragmentRegistry[queryKey])
	require.NotContains(t, s.trackedRequests, requestKey{queryKey: queryKey, fragmentID: fragmentID1})
	require.Contains(t, s.trackedRequests, requestKey{queryKey: queryKey, fragmentID: fragmentID2})
	require.Contains(t, s.trackedRequests, requestKey{queryKey: queryKey, fragmentID: fragmentID3})
	s.trackedRequestsMu.Unlock()

	// Fragment 2 completes
	s.cancelRequestAndRemoveFromTracked(frontendAddr, queryID, fragmentID2, false)

	// Verify fragment 2 removed, only fragment 3 remains
	s.trackedRequestsMu.Lock()
	require.Len(t, s.queryFragmentRegistry[queryKey], 1, "should have 1 fragment remaining")
	require.Equal(t, []uint64{fragmentID3}, s.queryFragmentRegistry[queryKey])
	require.NotContains(t, s.trackedRequests, requestKey{queryKey: queryKey, fragmentID: fragmentID2})
	require.Contains(t, s.trackedRequests, requestKey{queryKey: queryKey, fragmentID: fragmentID3})
	s.trackedRequestsMu.Unlock()

	// Fragment 3 completes (last fragment)
	s.cancelRequestAndRemoveFromTracked(frontendAddr, queryID, fragmentID3, false)

	// Verify all cleaned up
	s.trackedRequestsMu.Lock()
	_, registryExists := s.queryFragmentRegistry[queryKey]
	require.False(t, registryExists, "queryFragmentRegistry should be deleted when last fragment completes")
	require.Empty(t, s.trackedRequests, "all trackedRequests should be cleaned up")
	s.trackedRequestsMu.Unlock()
}

// TestQueryFragmentRegistryNoLeak verifies that repeated request completions
// don't cause queryFragmentRegistry to grow unbounded.
func TestQueryFragmentRegistryNoLeak(t *testing.T) {
	cfg := Config{}
	flagext.DefaultValues(&cfg)
	s, err := NewScheduler(cfg, frontendv1.MockLimits{Queriers: 2, MaxOutstanding: testMaxOutstandingPerTenant}, nil, log.NewNopLogger(), nil, false)
	require.NoError(t, err)

	frontendAddr := "frontend1"

	// Simulate 100 requests completing normally
	for i := range 100 {
		queryID := uint64(i)
		fragmentID := uint64(0)

		ctx, cancel := context.WithCancel(context.Background())
		req := &schedulerRequest{
			frontendAddress: frontendAddr,
			userID:          "user1",
			queryID:         queryID,
			ctx:             ctx,
			ctxCancel:       cancel,
		}

		// Add to registry and tracked requests
		s.trackedRequestsMu.Lock()
		queryKey := queryKey{frontendAddr: frontendAddr, queryID: queryID}
		s.queryFragmentRegistry[queryKey] = []uint64{fragmentID}
		s.trackedRequests[requestKey{queryKey: queryKey, fragmentID: fragmentID}] = req
		s.trackedRequestsMu.Unlock()

		// Complete the request
		s.cancelRequestAndRemoveFromTracked(frontendAddr, queryID, fragmentID, false)

		cancel()
	}

	// Verify no leak: registry should be empty
	s.trackedRequestsMu.Lock()
	require.Empty(t, s.queryFragmentRegistry, "queryFragmentRegistry should be empty after all requests complete")
	require.Empty(t, s.trackedRequests, "trackedRequests should be empty after all requests complete")
	s.trackedRequestsMu.Unlock()
}

func TestSchedulerTrackedRequestsMetric(t *testing.T) {
	reg := prometheus.NewPedanticRegistry()

	_, frontendClient, querierClient := setupScheduler(t, reg, false)
	frontendLoop := initFrontendLoop(t, frontendClient, "frontend-12345")

	// Initial state validation: 0 tracked requests.
	require.NoError(t, promtest.GatherAndCompare(reg, strings.NewReader(`
		# HELP cortex_query_scheduler_tracked_requests Number of requests currently tracked by the scheduler.
		# TYPE cortex_query_scheduler_tracked_requests gauge
		cortex_query_scheduler_tracked_requests 0
	`), "cortex_query_scheduler_tracked_requests"))

	// Enqueue the first request.
	frontendToScheduler(t, frontendLoop, &schedulerpb.FrontendToScheduler{
		Type:        schedulerpb.ENQUEUE,
		QueryID:     1,
		UserID:      "test",
		HttpRequest: &httpgrpc.HTTPRequest{Method: "GET", Url: "/hello"},
	})

	// Metric should increase to reflect 1 tracked request.
	require.NoError(t, promtest.GatherAndCompare(reg, strings.NewReader(`
		# HELP cortex_query_scheduler_tracked_requests Number of requests currently tracked by the scheduler.
		# TYPE cortex_query_scheduler_tracked_requests gauge
		cortex_query_scheduler_tracked_requests 1
	`), "cortex_query_scheduler_tracked_requests"))

	// Enqueue the second request.
	frontendToScheduler(t, frontendLoop, &schedulerpb.FrontendToScheduler{
		Type:        schedulerpb.ENQUEUE,
		QueryID:     2,
		UserID:      "test",
		HttpRequest: &httpgrpc.HTTPRequest{Method: "GET", Url: "/hello2"},
	})

	// Metric should increase to reflect 2 tracked requests.
	require.NoError(t, promtest.GatherAndCompare(reg, strings.NewReader(`
		# HELP cortex_query_scheduler_tracked_requests Number of requests currently tracked by the scheduler.
		# TYPE cortex_query_scheduler_tracked_requests gauge
		cortex_query_scheduler_tracked_requests 2
	`), "cortex_query_scheduler_tracked_requests"))

	// Cancel the first request from the Query Frontend
	frontendToScheduler(t, frontendLoop, &schedulerpb.FrontendToScheduler{
		Type:    schedulerpb.CANCEL,
		QueryID: 1,
	})

	// The canceled request is removed from the map immediately, so the metric should decrease to 1.
	require.NoError(t, promtest.GatherAndCompare(reg, strings.NewReader(`
		# HELP cortex_query_scheduler_tracked_requests Number of requests currently tracked by the scheduler.
		# TYPE cortex_query_scheduler_tracked_requests gauge
		cortex_query_scheduler_tracked_requests 1
	`), "cortex_query_scheduler_tracked_requests"))

	// A Querier picks up the second request.
	querierLoop := initQuerierLoop(t, querierClient, "querier-1")
	msg, err := querierLoop.Recv()
	require.NoError(t, err)
	require.Equal(t, uint64(2), msg.QueryID)

	// Since the picked request currently executing in the Querier, the metric should be 1.
	require.NoError(t, promtest.GatherAndCompare(reg, strings.NewReader(`
		# HELP cortex_query_scheduler_tracked_requests Number of requests currently tracked by the scheduler.
		# TYPE cortex_query_scheduler_tracked_requests gauge
		cortex_query_scheduler_tracked_requests 1
	`), "cortex_query_scheduler_tracked_requests"))

	// The Querier finishes processing the request and reports back.
	require.NoError(t, querierLoop.Send(&schedulerpb.QuerierToScheduler{}))

	// The background goroutine (forwardRequestToQuerier) removes the request.
	test.Poll(t, 2*time.Second, true, func() any {
		err := promtest.GatherAndCompare(reg, strings.NewReader(`
			# HELP cortex_query_scheduler_tracked_requests Number of requests currently tracked by the scheduler.
			# TYPE cortex_query_scheduler_tracked_requests gauge
			cortex_query_scheduler_tracked_requests 0
		`), "cortex_query_scheduler_tracked_requests")
		return err == nil
	})
}

func TestSchedulerTenantResolver(t *testing.T) {
	enqueue := func(t *testing.T, tenantResolver users.Resolver) *schedulerpb.SchedulerToFrontend {
		_, frontendClient, _ := setupSchedulerWithTenantResolver(t, nil, false, tenantResolver)
		frontendLoop := initFrontendLoop(t, frontendClient, "frontend-12345")

		require.NoError(t, frontendLoop.Send(&schedulerpb.FrontendToScheduler{
			Type:        schedulerpb.ENQUEUE,
			QueryID:     1,
			UserID:      "tenant-a|tenant-b",
			HttpRequest: &httpgrpc.HTTPRequest{Method: "GET", Url: "/hello"},
		}))
		resp, err := frontendLoop.Recv()
		require.NoError(t, err)
		return resp
	}

	t.Run("default resolver rejects multiple tenants", func(t *testing.T) {
		resp := enqueue(t, nil)
		require.Equal(t, schedulerpb.ERROR, resp.Status)
		require.Contains(t, resp.Error, "unsupported character '|'")
	})

	t.Run("injected resolver is used", func(t *testing.T) {
		resp := enqueue(t, users.NewMultiResolver())
		require.Equal(t, schedulerpb.OK, resp.Status)
	})
}

func TestSchedulerFailsWhenSubserviceFails(t *testing.T) {
	cfg := Config{}
	flagext.DefaultValues(&cfg)
	s, err := NewScheduler(cfg, frontendv1.MockLimits{}, nil, log.NewNopLogger(), nil, false)
	require.NoError(t, err)

	// Replace the subservices with one that fails once it is running.
	fail := make(chan struct{})
	s.subservices, err = services.NewManager(services.NewBasicService(nil, func(context.Context) error {
		<-fail
		return errors.New("subservice error")
	}, nil))
	require.NoError(t, err)
	require.NoError(t, services.StartAndAwaitRunning(context.Background(), s))

	close(fail)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	require.ErrorContains(t, s.AwaitTerminated(ctx), "scheduler subservice failed")
	require.Equal(t, services.Failed, s.State())
}
