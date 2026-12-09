package rpc

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"time"

	gethrpc "github.com/ethereum/go-ethereum/rpc"
	"github.com/go-kratos/kratos/v3/middleware"

	"github.com/AloneAtWar/chainstream-market/internal/pkg/metrics"
)

// ErrRateLimited marks an HTTP 429 response so the SDK does not retry it.
// ErrRateLimited 标记 HTTP 429 响应，让 SDK 不再重试。
var ErrRateLimited = errors.New("rpc: rate limited")

var rateLimitMiddleware middleware.Middleware = func(next middleware.Handler) middleware.Handler {
	return func(ctx context.Context, request any) (any, error) {
		reply, err := next(ctx, request)
		if err == nil {
			return reply, nil
		}
		if isRateLimitError(err) {
			return nil, ErrRateLimited
		}
		return reply, err
	}
}

func isRateLimitError(err error) bool {
	var httpErr gethrpc.HTTPError
	if errors.As(err, &httpErr) && httpErr.StatusCode == http.StatusTooManyRequests {
		return true
	}
	var rpcErr gethrpc.Error
	if errors.As(err, &rpcErr) && rpcErr.ErrorCode() == http.StatusTooManyRequests {
		return true
	}
	message := strings.ToLower(err.Error())
	return strings.Contains(message, "too many requests") || strings.Contains(message, "status code 429")
}

// requestMetrics records every JSON-RPC HTTP request the SDK sends: its
// latency, and whether it failed as a whole. Per-call node errors are
// counted by Client.call.
func requestMetrics(chain string) middleware.Middleware {
	return func(next middleware.Handler) middleware.Handler {
		return func(ctx context.Context, request any) (any, error) {
			start := time.Now()
			reply, err := next(ctx, request)
			metrics.RPCSeconds.WithLabelValues(chain).Observe(time.Since(start).Seconds())
			result := "ok"
			if err != nil {
				result = "error"
				metrics.RPCFailures.WithLabelValues(chain).Inc()
			}
			metrics.RPCRequests.WithLabelValues(chain, result).Inc()
			return reply, err
		}
	}
}
