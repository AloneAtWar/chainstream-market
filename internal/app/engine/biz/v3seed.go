package biz

import (
	"context"
	"fmt"
	"strings"

	"github.com/AloneAtWar/chainstream-market/internal/pkg/rpc"
	"github.com/AloneAtWar/oh-my-blockchain/chain/evm/feature/dex/mechanism/clamm"
	uniswapv3 "github.com/AloneAtWar/oh-my-blockchain/chain/evm/feature/dex/protocol/uniswap/v3"
	evmsdk "github.com/AloneAtWar/oh-my-blockchain/chain/evm/sdk"
)

// V3Seeder reads a Uniswap V3 pool through EIP-1898 block-hash calls.
// Every round of one read uses the same near-head hash.
// V3Seeder 用 EIP-1898 的区块哈希读取 Uniswap V3。同一次读取的每一轮都用同一个近头哈希。
type V3Seeder struct {
	client *rpc.Client
}

// NewV3Seeder reads V3 pools through client.
// NewV3Seeder 通过 client 读取 V3 池子。
func NewV3Seeder(client *rpc.Client) *V3Seeder {
	return &V3Seeder{client: client}
}

// minV3SyncCalls is one head, five pool-key calls and slot0. A smaller
// remaining budget cannot finish the read, so none of those calls are sent.
const minV3SyncCalls = 7

// v3ReadStarts reports whether budget can pay for the calls that happen
// before the bitmap size is known. A negative budget is the background path.
func v3ReadStarts(budget int) bool {
	return budget < 0 || budget >= minV3SyncCalls
}

// Read 在同一个区块哈希上读取池子的身份、价格和 tick 表。
// 预算不够支付开头的调用时直接返回 ErrDefer，不会先发出链头和 pool key 请求。
func (seeder *V3Seeder) Read(ctx context.Context, pool PoolSeed, budget int) (SeedRead, error) {
	if seeder == nil || seeder.client == nil {
		return seedSpent(1), fmt.Errorf("liquidity: v3 seeder is not configured")
	}
	if !v3ReadStarts(budget) {
		return SeedRead{}, ErrDefer
	}
	head, err := seeder.client.LatestHead(ctx)
	if err != nil {
		return seedSpent(1), err
	}
	caller := hashCaller{inner: seeder.client.Caller(), hash: head.Hash}
	reader := uniswapv3.NewReader(caller)
	keys, _, err := reader.GetPoolKeyMap(ctx, []string{pool.PoolID}, 0)
	if err != nil {
		return seedSpent(6), err
	}
	key, ok := keys[pool.PoolID]
	if !ok {
		return seedSpent(6), fmt.Errorf("liquidity: %s is not a uniswap v3 pool", pool.PoolID)
	}
	spacing := key.TickSpacing()
	words, err := spacing.GetSparseWords()
	if err != nil {
		return seedSpent(6), err
	}
	// Pool key and slot0 are already required. Bitmap words and initialized
	// ticks have to fit before those calls are sent.
	calls := 7 + len(words)
	if budget >= 0 && calls > budget {
		return SeedRead{}, ErrDefer
	}
	prices, err := reader.GetSqrtX96Map(ctx, []string{pool.PoolID}, 0)
	if err != nil {
		// The bitmap word count is only known before this call. A slot0
		// failure must not charge unread bitmap words.
		return seedSpent(7), err
	}
	sqrt := prices[pool.PoolID]
	if sqrt == nil || sqrt.Sign() <= 0 {
		return seedSpent(7), fmt.Errorf("liquidity: %s has no sqrt price at %s", pool.PoolID, head.Hash)
	}
	initialized, err := reader.GetTickInit(ctx, map[string]clamm.TickSpacing{pool.PoolID: spacing}, 0)
	if err != nil {
		return seedSpent(calls), err
	}
	tickCount := len(initialized[pool.PoolID])
	if budget >= 0 && calls+tickCount > budget {
		return SeedRead{}, ErrDefer
	}
	liquidity, err := reader.GetTickLiquidity(ctx, map[string][]int{pool.PoolID: initialized[pool.PoolID]}, 0)
	if err != nil {
		return seedSpent(calls + tickCount), err
	}
	ticks := map[int32]string{}
	for tick, net := range liquidity[pool.PoolID] {
		if net == nil || net.Sign() == 0 {
			continue
		}
		ticks[int32(tick)] = net.String()
	}
	return SeedRead{
		PoolID: pool.PoolID, Protocol: protocolUniswapV3, Fee: uint32(key.Fee()),
		Tokens: [2]string{strings.ToLower(key.Currency0().Hex()), strings.ToLower(key.Currency1().Hex())},
		Height: head.Height, Hash: head.Hash, SqrtPriceX96: sqrt.String(),
		Ticks: ticks, Calls: calls + tickCount,
	}, nil
}

func seedSpent(calls int) SeedRead {
	if calls < 1 {
		calls = 1
	}
	return SeedRead{Calls: calls}
}

// BitmapWords is how many tick-bitmap words a spacing needs.
// BitmapWords 是某个 tickSpacing 需要读取的 bitmap word 数。
func BitmapWords(spacing int) (int, error) {
	words, err := clamm.TickSpacing(spacing).GetSparseWords()
	if err != nil {
		return 0, err
	}
	return len(words), nil
}

// hashCaller stamps one EIP-1898 hash onto every call, including later
// rounds and the SDK's retries of those same requests.
type hashCaller struct {
	inner evmsdk.ContractCaller
	hash  string
}

func (caller hashCaller) CallContract(ctx context.Context, requests []evmsdk.RPCCallReq) ([]evmsdk.RPCCallResp, error) {
	stampBlockHash(requests, caller.hash)
	return caller.inner.CallContract(ctx, requests)
}

// stampBlockHash sets blockHash on every request and clears the height and
// the post-hoc state check. The node must execute at this hash.
func stampBlockHash(requests []evmsdk.RPCCallReq, hash string) {
	for index := range requests {
		requests[index].BlockHash = hash
		requests[index].BlockHeight = 0
		requests[index].Read = evmsdk.StateRead{}
	}
}
