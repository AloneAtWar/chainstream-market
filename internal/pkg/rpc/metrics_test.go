package rpc

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/AloneAtWar/chainstream-market/internal/pkg/metrics"
	"github.com/AloneAtWar/chainstream-market/internal/pkg/rpc/rpctest"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

func TestClientCountsRequestsAndFailures(t *testing.T) {
	const chain = "rpc-metrics-test"
	okRequests := metrics.RPCRequests.WithLabelValues(chain, "ok")
	failedRequests := metrics.RPCRequests.WithLabelValues(chain, "error")
	failures := metrics.RPCFailures.WithLabelValues(chain)
	okBefore := testutil.ToFloat64(okRequests)
	failedBefore := testutil.ToFloat64(failedRequests)
	failuresBefore := testutil.ToFloat64(failures)
	node := rpctest.NewNode()
	defer node.Close()
	node.SetBalance(blockA, token, alice, 1)
	node.Missing(missing)
	client, err := New(Options{URL: node.URL, Chain: chain, Exact: true})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	ctx := context.Background()
	if _, err := client.Balances(ctx, Block{Height: 10, Hash: blockA}, []BalanceQuery{{Token: token, Holder: alice}}); err != nil {
		t.Fatalf("Balances() error = %v", err)
	}
	// A node without the block's state fails the RPC batch with a retriable
	// state-read error instead of returning an ok response.
	if _, err := client.Balances(ctx, Block{Height: 10, Hash: missing}, []BalanceQuery{{Token: token, Holder: alice}}); err == nil {
		t.Fatal("Balances() without state error = nil")
	}
	down := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		writer.WriteHeader(http.StatusBadGateway)
	}))
	defer down.Close()
	broken, _ := New(Options{URL: down.URL, Chain: chain})
	if _, err := broken.CallLatest(ctx, []Call{{To: token}}); err == nil {
		t.Fatal("CallLatest() against a failing node error = nil")
	}

	if got := testutil.ToFloat64(okRequests); got != okBefore+1 {
		t.Errorf("ok requests = %v, want %v", got, okBefore+1)
	}
	// The SDK tries each failed request three times (missing state + 502).
	if got := testutil.ToFloat64(failedRequests); got != failedBefore+6 {
		t.Errorf("failed requests = %v, want %v", got, failedBefore+6)
	}
	if got := testutil.ToFloat64(failures); got != failuresBefore+6 {
		t.Errorf("failures = %v, want %v", got, failuresBefore+6)
	}
}
