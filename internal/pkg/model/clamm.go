package model

import (
	"fmt"
	"math/big"
	"strconv"
	"strings"
)

// market-engine keeps each seeded concentrated-liquidity pool's tick table in
// its state, which market-api reads to show how many tokens each price range
// holds.
const (
	// StateKindTicks holds one initialized tick per entry, keyed by
	// TickStateKey, with the tick's liquidityNet as a JSON string.
	StateKindTicks = "ticks"
	// StateKindCLAMMPools holds a CLAMMPool per pool ID.
	StateKindCLAMMPools = "clamm_pools"
	// StateKindPendingReads holds one pending seed per pool. It records why
	// the pool still needs a chain read, and the queue order, without the
	// snapshot itself.
	// StateKindPendingReads 是待补读意图：每个池子一条，只记原因和入队顺序，不存快照。
	StateKindPendingReads = "pending_reads"
	// StateKindPendingPriceInvalidations holds tokens whose USD price was
	// dropped and still has to be published to ClickHouse.
	// StateKindPendingPriceInvalidations 是已从内存撤掉、尚未写入 ClickHouse 的价格失效。
	StateKindPendingPriceInvalidations = "pending_price_invalidations"
	// StateKindPoolMeta holds static pool metadata keyed by pool ID. Phase 1
	// only loads it so a later writer can restore.
	// StateKindPoolMeta 是池子静态元数据。Phase 1 只注册加载，供后续写入后能恢复。
	StateKindPoolMeta = "pool_meta"
)

// DynamicFeeFlag marks a Uniswap V4 or PancakeSwap Infinity pool whose hook
// sets the fee per swap.
const DynamicFeeFlag = 0x800000

// DepthBand is the price band, in basis points either side of the price,
// that a concentrated pool's depth is measured over when its fee is at most
// MaxFee (hundredths of a basis point).
type DepthBand struct {
	MaxFee uint32
	BPS    int
}

// DefaultDepthBands size a pool's band by its fee tier: the tighter a tier,
// the closer to the price its liquidity sits.
func DefaultDepthBands() []DepthBand {
	return []DepthBand{{MaxFee: 100, BPS: 50}, {MaxFee: 500, BPS: 100}, {MaxFee: 3000, BPS: 200}, {MaxFee: 1_000_000, BPS: 500}}
}

// DefaultDynamicFeeDepthBPS is the band of a pool whose hook sets its fee.
const DefaultDynamicFeeDepthBPS = 200

// BandBPS returns the band for fee: dynamicBPS for a dynamic fee, else the
// first band whose MaxFee covers fee, else the last band.
func BandBPS(bands []DepthBand, dynamicBPS int, fee uint32) int {
	if fee&DynamicFeeFlag != 0 {
		return dynamicBPS
	}
	for _, band := range bands {
		if fee <= band.MaxFee {
			return band.BPS
		}
	}
	return bands[len(bands)-1].BPS
}

// CLAMMPool is a concentrated-liquidity pool whose tick table market-engine
// maintains: loaded from a chainstream-evm snapshot and kept current by the
// liquidity ranges of later mints and burns.
type CLAMMPool struct {
	Protocol string `json:"protocol"`
	// Fee is in hundredths of a basis point, or carries DynamicFeeFlag.
	Fee uint32 `json:"fee"`
	// SnapshotHeight is the height the table was last read at.
	SnapshotHeight int64 `json:"snapshot_height"`
	// SnapshotHash is the block hash of that read. Empty means the snapshot
	// came from the upstream path and has no canonical-chain evidence.
	// SnapshotHash 是读点区块哈希。空字符串表示上游旧快照，没有规范链证据。
	SnapshotHash string `json:"snapshot_hash,omitempty"`
	// AppliedThrough is the height through which events were already folded
	// into this table. It is above SnapshotHeight when a late read was
	// replayed forward. Zero means SnapshotHeight is the boundary.
	// AppliedThrough 是 tick 表已经应用到的高度。迟到的读会先重放到当前块之前，这个高度就高于读点。
	AppliedThrough int64 `json:"applied_through,omitempty"`
	// Tokens is the pool's token order, token0 then token1, confirmed at the
	// same read as SqrtPriceX96. Empty on upstream snapshots that did not
	// carry it.
	// Tokens 是同一读点确认的币种顺序（token0、token1）。上游旧快照可能没有。
	Tokens [2]string `json:"tokens,omitempty"`
	// SqrtPriceX96 is the pool price after its latest swap.
	SqrtPriceX96 string `json:"sqrt_price_x96"`
	// SwapDeltaHooks is set when the pool's hook may settle swaps outside
	// the tick table, so the table does not bound what the pool trades.
	SwapDeltaHooks bool `json:"swap_delta_hooks,omitempty"`
	// Stale is set when the table stopped matching the chain, such as a swap
	// reporting a different active liquidity. The pool's amounts are unknown
	// until the next snapshot.
	Stale bool `json:"stale,omitempty"`
}

// PoolMeta is static pool metadata kept under StateKindPoolMeta.
// PoolMeta 是保存在 StateKindPoolMeta 下的池子静态元数据。
type PoolMeta struct {
	Protocol       string   `json:"protocol,omitempty"`
	PoolAddress    string   `json:"pool_address,omitempty"`
	Tokens         []string `json:"tokens,omitempty"`
	Decimals       []uint32 `json:"decimals,omitempty"`
	Curve          string   `json:"curve,omitempty"`
	Vault          string   `json:"vault,omitempty"`
	PoolType       string   `json:"pool_type,omitempty"`
	Metapool       bool     `json:"metapool,omitempty"`
	BasePool       string   `json:"base_pool,omitempty"`
	BaseTokens     []string `json:"base_tokens,omitempty"`
	Metadata       []byte   `json:"metadata,omitempty"`
	SnapshotHeight int64    `json:"snapshot_height,omitempty"`
	SnapshotHash   string   `json:"snapshot_hash,omitempty"`
}

// Usable reports whether the pool's table gives its token amounts.
func (pool CLAMMPool) Usable() bool { return !pool.Stale && !pool.SwapDeltaHooks }

// CoveredHeight is the last height whose events are already in the table.
// CoveredHeight 是 tick 表已经包含的最后一个高度，不高于它的事件不再叠加。
func (pool CLAMMPool) CoveredHeight() int64 {
	if pool.AppliedThrough > pool.SnapshotHeight {
		return pool.AppliedThrough
	}
	return pool.SnapshotHeight
}

// PoolTickTable is a pool's tick table as market-engine last committed it:
// each initialized tick's liquidityNet.
type PoolTickTable struct {
	Pool  CLAMMPool
	Ticks map[int]*big.Int
}

// TickStateKey is the state key of one pool tick: "pool|tick".
func TickStateKey(pool string, tick int32) string {
	return pool + "|" + strconv.FormatInt(int64(tick), 10)
}

// ParseTickStateKey splits a TickStateKey.
func ParseTickStateKey(key string) (string, int32, error) {
	index := strings.LastIndexByte(key, '|')
	if index <= 0 {
		return "", 0, fmt.Errorf("tick state key %q: want pool|tick", key)
	}
	tick, err := strconv.ParseInt(key[index+1:], 10, 32)
	if err != nil {
		return "", 0, fmt.Errorf("tick state key %q: %w", key, err)
	}
	return key[:index], int32(tick), nil
}
