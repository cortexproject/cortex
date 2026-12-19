package api

import (
	"context"
	"fmt"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/cortexproject/cortex/pkg/cortexpb"
	"github.com/cortexproject/cortex/pkg/distributor"
	"github.com/cortexproject/cortex/pkg/ingester/client"
)

const (
	renewTokensRoute     = "/ingester/renewTokens"
	renewTokensLinkLabel = "Renew Ingester Tokens (10%)"
)

// fakeIngester serves the ingester's HTTP handlers and counts the token renewals
// that reach it. The gRPC methods come from the nil embedded server, which
// registering the service never calls.
type fakeIngester struct {
	client.IngesterServer

	renewals int
}

func (f *fakeIngester) FlushHandler(http.ResponseWriter, *http.Request)        {}
func (f *fakeIngester) ShutdownHandler(http.ResponseWriter, *http.Request)     {}
func (f *fakeIngester) AllUserStatsHandler(http.ResponseWriter, *http.Request) {}
func (f *fakeIngester) ModeHandler(http.ResponseWriter, *http.Request)         {}

func (f *fakeIngester) RenewTokenHandler(w http.ResponseWriter, _ *http.Request) {
	f.renewals++
	w.WriteHeader(http.StatusNoContent)
}

func (f *fakeIngester) Push(context.Context, *cortexpb.WriteRequest) (*cortexpb.WriteResponse, error) {
	return &cortexpb.WriteResponse{}, nil
}

// With the partition ring the index page leaves out the token renewal link. The
// route is registered either way and reaches the ingester's handler, which
// decides the answer.
func TestRegisterIngester_TokenRenewalLink(t *testing.T) {
	for _, partitionRingEnabled := range []bool{false, true} {
		t.Run(fmt.Sprintf("partition ring enabled=%t", partitionRingEnabled), func(t *testing.T) {
			a := newPartitionRingTestAPI(t)
			ingester := &fakeIngester{}
			a.RegisterIngester(ingester, distributor.Config{}, nil, partitionRingEnabled)

			links := a.indexPage.GetContent()[SectionDangerous]
			require.Contains(t, links, "/ingester/flush")
			if partitionRingEnabled {
				assert.NotContains(t, links, renewTokensRoute)
			} else {
				assert.Equal(t, renewTokensLinkLabel, links[renewTokensRoute])
			}

			rec := partitionRingRequest(t, a, http.MethodPost, renewTokensRoute, nil)
			require.Equal(t, http.StatusNoContent, rec.Code)
			assert.Equal(t, 1, ingester.renewals)
		})
	}
}
