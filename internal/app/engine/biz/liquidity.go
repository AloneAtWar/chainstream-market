package biz

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math/big"
	"slices"
	"strconv"
	"time"

	"github.com/AloneAtWar/chainstream-market/internal/pkg/metrics"
	"github.com/AloneAtWar/chainstream-market/internal/pkg/model"
	"github.com/AloneAtWar/chainstream-market/internal/pkg/rpc"
	streamv1 "github.com/AloneAtWar/chainstream-market/proto/stream/v1"
	evmsdk "github.com/AloneAtWar/oh-my-blockchain/chain/evm/sdk"
	"github.com/shopspring/decimal"
	"google.golang.org/protobuf/proto"
)

const (
	// LiquidityOff keeps upstream tick snapshots.
	// LiquidityOff 继续使用上游的 tick 快照。
	LiquidityOff = "off"
	// LiquidityShadow reads supported pools itself and compares that with the
	// upstream snapshot. It does not write the new state kinds.
	// LiquidityShadow 自己读取支持的池子并和上游快照比对，不写新的状态种类。
	LiquidityShadow = "shadow"
	// LiquidityActive replaces upstream snapshots inside the configured ranges.
	// LiquidityActive 在配置的区间内用内置读取替换上游快照。
	LiquidityActive = "active"

	protocolUniswapV3         = "uniswap_v3"
	protocolPancakeswapV3     = "pancakeswap_v3"
	protocolUniswapV4         = "uniswap_v4"
	protocolPancakeswapV4     = "pancakeswap_v4"
	protocolCurve             = "curve"
	protocolCurveStableSwapNG = "curve_stableswap_ng"
	protocolCurveTwoCryptoNG  = "curve_twocrypto_ng"
	protocolCurveTriCryptoNG  = "curve_tricrypto_ng"
	protocolBalancerV2        = "balancer_v2"
	protocolBalancerV3        = "balancer_v3"

	seedKindCLAMM   = "clamm"
	seedKindBalance = "balance"
)

func isCLAMMProtocol(protocol string) bool {
	switch protocol {
	case protocolUniswapV3, protocolPancakeswapV3, protocolUniswapV4, protocolPancakeswapV4:
		return true
	default:
		return false
	}
}

func isBalanceProtocol(protocol string) bool {
	switch protocol {
	case protocolCurve, protocolCurveStableSwapNG, protocolCurveTwoCryptoNG,
		protocolCurveTriCryptoNG, protocolBalancerV2, protocolBalancerV3:
		return true
	default:
		return false
	}
}

func isSupportedSeedProtocol(protocol string) bool {
	return isCLAMMProtocol(protocol) || isBalanceProtocol(protocol)
}

// ErrDefer means one pool needs more calls than the block's sync budget, so
// the read continues in the background.
// ErrDefer 表示这个池子需要的调用超过了本块的同步预算，读取改到后台继续。
var ErrDefer = errors.New("liquidity: pool exceeds the sync call budget")

var (
	errDeterministicSeed = errors.New("liquidity: deterministic seed failure")
	errSeedRPC           = errors.New("liquidity: seed RPC failed")
)

func isCircuitTrippingError(err error) bool {
	return !errors.Is(err, context.Canceled) && (errors.Is(err, errSeedRPC) ||
		errors.Is(err, rpc.ErrRateLimited) || errors.Is(err, context.DeadlineExceeded) ||
		errors.Is(err, evmsdk.ErrStateReadUnstable))
}

// LiquidityConfig selects how this process seeds CLAMM and balance pools.
// LiquidityConfig 选择本进程如何为 CLAMM 池和余额池播种。
type LiquidityConfig struct {
	Mode                 string
	CutoverHeight        int64
	Ranges               []HeightRange
	SyncCallBudget       int
	ReplayWindow         int
	Workers              int
	SyncTimeout          time.Duration
	MaxSnapshotAge       int64
	MaxLadderAge         int64
	LadderIntervalBlocks int64
	Chain                string
	ChainID              uint64
	Seeder               TickSeeder
	PoolHints            PoolHintStore
}

// PoolHint is an unverified pool location hint from registry_pools. It is used
// only to locate the pool and never trusted into pool_meta without on-chain
// verification at the same readHash.
//
// PoolHint 是来自 registry_pools 的未校验池子定位提示，仅用于定位，必须经同一 readHash 链上校验后才可写入 pool_meta。
type PoolHint struct {
	PoolID      string
	PoolAddress string
	Protocol    string
	DexAddress  string
	Metadata    []byte
}

// PoolHintStore looks up unverified pool location hints.
// PoolHintStore 查询未校验的池子定位提示。
type PoolHintStore interface {
	LookupPoolHint(ctx context.Context, chainID uint64, poolID string) (PoolHint, bool, error)
}

// HeightRange is an inclusive start and exclusive end. End 0 means no end.
// HeightRange 是高度区间，起点含、终点不含。终点 0 表示没有终点。
type HeightRange struct {
	Protocol string
	From     int64
	To       int64
}

// PoolSeed identifies one pool a seeder should read.
// PoolSeed 是播种器要读取的一个池子。
type PoolSeed struct {
	PoolID               string
	Protocol             string
	Fee                  uint32
	PrevLadderHeight     int64
	LadderIntervalBlocks int64
	Meta                 *model.PoolMeta
	Hint                 *PoolHint
}

// SeedRead is a CLAMM tick table or balance-pool snapshot locked to one block hash.
// SeedRead 是锁定在某一个区块哈希上的 CLAMM tick 表或余额池快照。
type SeedRead struct {
	Kind           string
	PoolID         string
	Protocol       string
	Fee            uint32
	Tokens         [2]string
	Height         int64
	Hash           string
	SqrtPriceX96   string
	SwapDeltaHooks bool
	Ticks          map[int32]string
	Balance        *model.BalancePool
	Meta           *model.PoolMeta
	Calls          int
}

// TickSeeder reads one pool. budget is the calls still allowed in this
// block; negative means the background limit. ErrDefer asks for a later try.
// TickSeeder 读取一个池子。budget 是本块还允许的调用次数，负数表示后台读取。
// 返回 ErrDefer 表示这次先不做，交给后台。
type TickSeeder interface {
	Read(ctx context.Context, pool PoolSeed, budget int) (SeedRead, error)
}

type pendingRead struct {
	Protocol          string `json:"protocol"`
	Priority          int    `json:"priority"`
	Reason            string `json:"reason"`
	EnqueuedHeight    int64  `json:"enqueued_height"`
	EnqueueSeq        int64  `json:"enqueue_seq"`
	Attempts          int    `json:"attempts"`
	NextRetryHeight   int64  `json:"next_retry_height"`
	LastTouchedHeight int64  `json:"last_touched_height,omitempty"`
}

type pendingInvalidation struct {
	Height int64 `json:"height"`
}

type canonicalBlock struct {
	Height         int64
	Hash           string
	Trades         []*streamv1.Trade
	BalanceTouches map[string]struct{}
}

type shadowTable struct {
	Record    model.CLAMMPool
	Ticks     map[int32]string
	TipHeight int64
	TipHash   string
}

type shadowBalance struct {
	Record    model.BalancePool
	TipHeight int64
	TipHash   string
	Compared  bool
}

type seedDelivery struct {
	epoch uint64
	pool  string
	read  SeedRead
	err   error
}

const maxFutureReads = 1024

func (processor *Processor) circuitAllows(height int64) bool {
	if processor.circuitFailures < 3 {
		return true
	}
	if height < processor.circuitOpenUntil {
		return false
	}
	if processor.circuitProbe {
		return false
	}
	return true
}

func (processor *Processor) circuitHalfOpen(height int64) bool {
	return processor.circuitFailures >= 3 && height >= processor.circuitOpenUntil
}

func (processor *Processor) circuitFailure(height int64) {
	processor.circuitFailures++
	if processor.circuitFailures >= 3 {
		processor.circuitOpenUntil = height + 8
		processor.circuitProbe = false
	}
}

func (processor *Processor) circuitSuccess() {
	processor.circuitFailures = 0
	processor.circuitOpenUntil = 0
	processor.circuitProbe = false
}

func (processor *Processor) queueFuture(height int64, read SeedRead) {
	if read.Height <= height || read.Height > height+int64(processor.replayWindow()) {
		return
	}
	count := 0
	for _, reads := range processor.pendingFuture {
		count += len(reads)
	}
	if count >= maxFutureReads {
		return
	}
	processor.pendingFuture[read.Height] = append(processor.pendingFuture[read.Height], read)
}

func (config LiquidityConfig) validate() error {
	switch config.Mode {
	case "", LiquidityOff, LiquidityShadow, LiquidityActive:
	default:
		return fmt.Errorf("market: liquidity mode %q must be off, shadow or active", config.Mode)
	}
	if config.Mode == LiquidityActive && config.CutoverHeight <= 0 && len(config.Ranges) == 0 {
		return errors.New("market: active liquidity needs cutover_height or active_ranges")
	}
	for _, span := range config.Ranges {
		if span.From < 0 || (span.To != 0 && span.To <= span.From) {
			return fmt.Errorf("market: active range %s [%d, %d) is empty", span.Protocol, span.From, span.To)
		}
	}
	if config.SyncCallBudget < 0 || config.ReplayWindow < 0 || config.Workers < 0 {
		return errors.New("market: liquidity budget, window and workers must not be negative")
	}
	if config.MaxSnapshotAge < 0 || config.MaxLadderAge < 0 {
		return errors.New("market: liquidity max_snapshot_age and max_ladder_age must not be negative")
	}
	return nil
}

func (config LiquidityConfig) ranges() []HeightRange {
	if len(config.Ranges) > 0 {
		return config.Ranges
	}
	if config.Mode != LiquidityActive {
		return nil
	}
	return []HeightRange{{Protocol: protocolUniswapV3, From: config.CutoverHeight}}
}

func (processor *Processor) chainLabel() string {
	if processor.liquidity.Chain != "" {
		return processor.liquidity.Chain
	}
	return "unknown"
}

func (processor *Processor) syncBudget() int {
	if processor.liquidity.SyncCallBudget > 0 {
		return processor.liquidity.SyncCallBudget
	}
	return 256
}

func (processor *Processor) replayWindow() int {
	if processor.liquidity.ReplayWindow > 0 {
		return processor.liquidity.ReplayWindow
	}
	return 64
}

func (processor *Processor) workers() int {
	if processor.liquidity.Workers > 0 {
		return processor.liquidity.Workers
	}
	return 2
}

func (processor *Processor) seedTimeout() time.Duration {
	if processor.liquidity.SyncTimeout > 0 {
		return processor.liquidity.SyncTimeout
	}
	return 2 * time.Second
}

func (processor *Processor) ladderInterval() int64 {
	if processor.liquidity.LadderIntervalBlocks == 0 {
		return 10
	}
	return processor.liquidity.LadderIntervalBlocks
}

// activeAt reports whether built-in seeding owns protocol at height.
func (processor *Processor) activeAt(protocol string, height int64) bool {
	if processor.liquidity.Mode != LiquidityActive || !isSupportedSeedProtocol(protocol) {
		return false
	}
	for _, span := range processor.liquidity.ranges() {
		if span.Protocol != "" && span.Protocol != protocol {
			continue
		}
		if height >= span.From && (span.To == 0 || height < span.To) {
			return true
		}
	}
	return false
}

func (processor *Processor) anyActiveAt(height int64) bool {
	if processor.liquidity.Mode != LiquidityActive {
		return false
	}
	for _, span := range processor.liquidity.ranges() {
		if height >= span.From && (span.To == 0 || height < span.To) {
			return true
		}
	}
	return false
}

func (processor *Processor) suppressUpstream(protocol string, height int64) bool {
	return processor.activeAt(protocol, height)
}

// AfterRestore isolates hashless snapshots when the checkpoint is already
// inside an active range. ClickHouse hears about the lost prices on the
// next block.
// AfterRestore 在检查点已经落在 active 区间时隔离没有哈希的旧快照。
// 丢掉的价格要等下一个区块才写到 ClickHouse。
func (processor *Processor) AfterRestore(height int64) {
	processor.isolateActive(height, nil)
}

// RevertUnapplied drops reads that belonged to a branch that never moved
// the checkpoint.
// RevertUnapplied 丢掉那些还没推进检查点的旧分支读取。
func (processor *Processor) RevertUnapplied(_ context.Context, rollbackTo int64) error {
	processor.bumpEpoch()
	processor.revertShadow(rollbackTo)
	processor.dropRecentAbove(rollbackTo)
	return nil
}

func (processor *Processor) bumpEpoch() {
	processor.reorgEpoch++
	processor.circuitProbe = false
	for _, cancel := range processor.flightCancels {
		cancel()
	}
	processor.flightCancels = map[string]context.CancelFunc{}
	processor.inFlight = map[string]uint64{}
	processor.pendingFuture = map[int64][]SeedRead{}
}

func (processor *Processor) openHeight(height int64, hash string, tables, touched map[string]struct{}) {
	processor.drainSeeds(height, hash, tables, touched, nil)
	processor.installFuture(height, hash, tables, touched)
	processor.isolateActive(height, tables)
}

func (processor *Processor) isolateActive(height int64, tables map[string]struct{}) {
	if !processor.anyActiveAt(height) {
		return
	}
	for _, id := range slices.Sorted(maps.Keys(processor.clamm.values)) {
		record := processor.clamm.values[id]
		if !processor.activeAt(record.Protocol, height) {
			continue
		}
		entered := height == 0 || !processor.activeAt(record.Protocol, height-1)
		hashless := !record.Stale && record.SnapshotHash == ""
		if hashless {
			processor.markStale(height, id, record, "cutover")
			record.Stale = true
		}
		state, hasState := processor.pools.get(id)
		// Clear an unusable table's derived state once, when it still carries
		// reserves or depth, or when entering the range reveals a bad table.
		revoke := hashless || (!record.Usable() && hasState && (state.HasReserves || state.HasDepth)) ||
			(entered && !processor.tableSupportsPrice(id, record))
		if revoke {
			processor.dropPoolPrices(height, id)
		}
		if (hashless || revoke) && !processor.hasPending(id) {
			processor.enqueueRead(height, id, record.Protocol, "cutover")
		}
		if !revoke {
			continue
		}
		if tables != nil {
			tables[id] = struct{}{}
			continue
		}
		processor.clearDerived(height, id)
	}
	for _, id := range slices.Sorted(maps.Keys(processor.balances.values)) {
		record := processor.balances.values[id]
		if !processor.activeAt(record.Protocol, height) || record.SnapshotHash != "" {
			continue
		}
		processor.dropPoolPrices(height, id)
		processor.balances.remove(height, id)
		delete(processor.balanceEdges, id)
		if !processor.hasPending(id) {
			processor.enqueueRead(height, id, record.Protocol, "cutover")
		}
	}
}

// tableSupportsPrice reports whether the tick table can still price a token.
// An empty or zero-liquidity table cannot.
func (processor *Processor) tableSupportsPrice(id string, record model.CLAMMPool) bool {
	if !record.Usable() {
		return false
	}
	sqrt, ok := new(big.Int).SetString(record.SqrtPriceX96, 10)
	if !ok || sqrt.Sign() <= 0 {
		return false
	}
	amounts, ok := processor.tableAmounts(id, sqrt)
	if !ok {
		return false
	}
	return amounts[0].Sign() > 0 || amounts[1].Sign() > 0
}

func (processor *Processor) clearDerived(height int64, id string) {
	state, ok := processor.pools.get(id)
	if !ok {
		return
	}
	state.HasReserves, state.Reserves = false, [2]decimal.Decimal{}
	state.HasDepth, state.Depth = false, [2]decimal.Decimal{}
	processor.setPool(height, id, state, true, map[string]struct{}{})
}

func (processor *Processor) hasPending(id string) bool {
	if _, ok := processor.shadowPending[id]; ok {
		return true
	}
	_, ok := processor.pending.get(id)
	return ok
}

func (processor *Processor) enqueueRead(height int64, id, protocol, reason string) {
	if id == "" {
		return
	}
	if protocol == "" {
		protocol = protocolUniswapV3
	}
	priority := 1
	if reason == "stale" || reason == "cutover" {
		priority = 0
	}
	if processor.liquidity.Mode == LiquidityShadow {
		current, ok := processor.shadowPending[id]
		if ok {
			if height > current.LastTouchedHeight {
				current.LastTouchedHeight = height
			}
			if priority < current.Priority {
				current.Priority, current.Reason = priority, reason
			}
			processor.shadowPending[id] = current
			return
		}
		processor.enqueueSeq++
		processor.shadowPending[id] = pendingRead{
			Protocol: protocol, Priority: priority, Reason: reason,
			EnqueuedHeight: height, EnqueueSeq: processor.enqueueSeq, NextRetryHeight: height,
			LastTouchedHeight: height,
		}
		return
	}
	if !processor.activeAt(protocol, height) {
		return
	}
	if current, ok := processor.pending.get(id); ok {
		changed := false
		if height > current.LastTouchedHeight {
			current.LastTouchedHeight = height
			changed = true
		}
		if priority < current.Priority {
			current.Priority, current.Reason = priority, reason
			changed = true
		}
		if changed {
			processor.pending.set(height, id, current)
		}
		return
	}
	processor.enqueueSeq++
	processor.pending.set(height, id, pendingRead{
		Protocol: protocol, Priority: priority, Reason: reason,
		EnqueuedHeight: height, EnqueueSeq: processor.enqueueSeq, NextRetryHeight: height,
		LastTouchedHeight: height,
	})
}

func (processor *Processor) clearPending(height int64, id string) {
	delete(processor.shadowPending, id)
	if _, ok := processor.pending.get(id); ok {
		processor.pending.remove(height, id)
	}
}

// dropPoolPrices removes in-memory cached prices that depended on poolID so
// subsequent blocks do not value trades from stale/reverted reserves. Persisting
// pending_price_invalidations and publishing PriceSourceUnknown rows stay gated
// on activeAt so off/shadow modes preserve the Step 1 rollback baseline.
func (processor *Processor) dropPoolPrices(height int64, poolID string) {
	writeInvalidation := false
	if record, ok := processor.clamm.get(poolID); ok {
		writeInvalidation = processor.activeAt(record.Protocol, height)
	} else if record, ok := processor.balances.get(poolID); ok {
		writeInvalidation = processor.activeAt(record.Protocol, height)
	}
	removed := map[string]struct{}{}
	for token, price := range processor.prices.values {
		if price.FromOracle || price.Pool != poolID {
			continue
		}
		removed[token] = struct{}{}
	}
	processor.revokePriceSubgraph(height, removed)
	if !writeInvalidation {
		return
	}
	for token := range removed {
		processor.invalidations.set(height, token, pendingInvalidation{Height: height})
		processor.publishLoss[token] = struct{}{}
	}
}

func (processor *Processor) expirePrices(height int64, touched map[string]struct{}) {
	removed := map[string]struct{}{}
	for token, price := range processor.prices.values {
		if price.FromOracle || price.ExpiresAfter <= 0 || height <= price.ExpiresAfter {
			continue
		}
		removed[token] = struct{}{}
	}
	if len(removed) == 0 {
		return
	}
	processor.revokePriceSubgraph(height, removed)
	for token := range removed {
		touched[token] = struct{}{}
		if processor.liquidity.Mode == LiquidityActive {
			processor.publishLoss[token] = struct{}{}
		}
	}
}

func (processor *Processor) revokePriceSubgraph(height int64, removed map[string]struct{}) {
	for token := range removed {
		processor.prices.remove(height, token)
	}
	for changed := true; changed; {
		changed = false
		for token, price := range processor.prices.values {
			if price.FromOracle {
				continue
			}
			if _, ok := removed[price.Via]; !ok {
				continue
			}
			processor.prices.remove(height, token)
			removed[token] = struct{}{}
			changed = true
		}
	}
}

func (processor *Processor) collectInvalidations(height int64, touched map[string]struct{}) {
	for _, token := range slices.Sorted(maps.Keys(processor.invalidations.values)) {
		touched[token] = struct{}{}
		processor.publishLoss[token] = struct{}{}
		processor.invalidations.remove(height, token)
	}
}

func (processor *Processor) rememberBlock(block *streamv1.BlockEvent) {
	snap := canonicalBlock{Height: block.GetBlockHeight(), Hash: block.GetBlockHash()}
	if processor.liquidity.Mode == LiquidityShadow {
		snap.BalanceTouches = make(map[string]struct{}, len(block.GetBalancePoolsTouched()))
		for _, pool := range block.GetBalancePoolsTouched() {
			snap.BalanceTouches[normalize(pool.GetPoolId())] = struct{}{}
		}
	}
	for _, trade := range block.GetTrades() {
		if snap.BalanceTouches != nil && isBalanceProtocol(normalize(trade.GetProtocol())) {
			snap.BalanceTouches[normalize(trade.GetPoolId())] = struct{}{}
		}
		if trade.GetLiquidityRange() == nil && trade.GetPoolState().GetSqrtPriceX96() == "" {
			continue
		}
		snap.Trades = append(snap.Trades, proto.Clone(trade).(*streamv1.Trade))
	}
	kept := make([]canonicalBlock, 0, len(processor.recent)+1)
	for _, existing := range processor.recent {
		if existing.Height != snap.Height {
			kept = append(kept, existing)
		}
	}
	kept = append(kept, snap)
	processor.recent = kept
	window := processor.replayWindow()
	if len(processor.recent) > window {
		processor.recent = append([]canonicalBlock(nil), processor.recent[len(processor.recent)-window:]...)
	}
}

// dropRecentAbove forgets canonical blocks above a rollback so a replacement
// block at the same height is the only one a late read can match.
func (processor *Processor) dropRecentAbove(height int64) {
	kept := make([]canonicalBlock, 0, len(processor.recent))
	for _, snap := range processor.recent {
		if snap.Height <= height {
			kept = append(kept, snap)
		}
	}
	processor.recent = kept
}

func (processor *Processor) indexCLAMM(id string, record model.CLAMMPool) {
	tokens := record.Tokens
	if tokens[0] == "" {
		if state, ok := processor.pools.get(id); ok {
			tokens = state.Tokens
		}
	}
	for _, member := range tokens {
		if member == "" {
			continue
		}
		token := processor.options.Catalog.Canonical(member)
		if !slices.Contains(processor.tokenCLAMMPools[token], id) {
			processor.tokenCLAMMPools[token] = append(processor.tokenCLAMMPools[token], id)
		}
	}
}

func (processor *Processor) rebuildCLAMM() {
	processor.tokenCLAMMPools = map[string][]string{}
	for id, record := range processor.clamm.values {
		processor.indexCLAMM(id, record)
	}
	// New reads must sort after reads restored from a previous process.
	for _, read := range processor.pending.values {
		if read.EnqueueSeq > processor.enqueueSeq {
			processor.enqueueSeq = read.EnqueueSeq
		}
	}
}

func (processor *Processor) wakeCLAMM(learned, tables map[string]struct{}) {
	for token := range learned {
		canonical := processor.options.Catalog.Canonical(token)
		for _, id := range processor.tokenCLAMMPools[canonical] {
			record, ok := processor.clamm.get(id)
			if ok && record.Usable() {
				tables[id] = struct{}{}
			}
		}
	}
}

func (processor *Processor) recordPoolFacts(height int64, block *streamv1.BlockEvent) {
	if processor.liquidity.Mode != LiquidityActive {
		return
	}
	for _, fact := range block.GetPools() {
		proto := normalize(fact.GetProtocol())
		if !processor.activeAt(proto, height) {
			continue
		}
		id := normalize(fact.GetPoolId())
		if existing, ok := processor.poolMeta.get(id); id == "" || ok && existing.SnapshotHash != "" {
			continue
		}
		tokens := make([]string, len(fact.GetTokenAddresses()))
		for i, t := range fact.GetTokenAddresses() {
			tokens[i] = normalize(t)
		}
		meta := model.PoolMeta{
			Protocol:       proto,
			PoolAddress:    id,
			Tokens:         tokens,
			Metadata:       slices.Clone(fact.GetMetadataJson()),
			SnapshotHeight: height,
		}
		if len(fact.GetMetadataJson()) > 0 {
			var parsed struct {
				VaultAddress     string   `json:"VaultAddress"`
				PoolAddress      string   `json:"PoolAddress"`
				UnderlyingTokens []string `json:"UnderlyingTokens"`
				LPToken          string   `json:"LPToken"`
				Meta             bool     `json:"Meta"`
			}
			if err := json.Unmarshal(fact.GetMetadataJson(), &parsed); err == nil {
				if parsed.VaultAddress != "" {
					meta.Vault = normalize(parsed.VaultAddress)
				}
				if parsed.PoolAddress != "" {
					meta.PoolAddress = normalize(parsed.PoolAddress)
				}
				if parsed.LPToken != "" {
					meta.BasePool = normalize(parsed.LPToken)
				}
				meta.Metapool = parsed.Meta
				for _, u := range parsed.UnderlyingTokens {
					meta.BaseTokens = append(meta.BaseTokens, normalize(u))
				}
			}
		}
		processor.poolMeta.set(height, id, meta)
	}
}

func (processor *Processor) seedOutstanding(ctx context.Context, height int64, hash string, block *streamv1.BlockEvent, tables, touched map[string]struct{}) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	processor.drainSeeds(height, hash, tables, touched, block)
	if processor.liquidity.Mode == LiquidityOff || processor.liquidity.Seeder == nil {
		processor.notePending()
		return ctx.Err()
	}
	if processor.liquidity.Mode == LiquidityActive && !processor.anyActiveAt(height) {
		processor.notePending()
		return ctx.Err()
	}
	seenCLAMM := make(map[string]struct{})
	seenBalance := make(map[string]struct{})
	for _, tp := range block.GetBalancePoolsTouched() {
		proto := normalize(tp.GetProtocol())
		if !isBalanceProtocol(proto) {
			continue
		}
		if processor.liquidity.Mode == LiquidityActive && !processor.activeAt(proto, height) {
			continue
		}
		id := normalize(tp.GetPoolId())
		if id == "" {
			continue
		}
		if _, ok := seenBalance[id]; ok {
			continue
		}
		seenBalance[id] = struct{}{}
		processor.enqueueRead(height, id, proto, "touched")
	}
	for _, trade := range block.GetTrades() {
		proto := normalize(trade.GetProtocol())
		id := normalize(trade.GetPoolId())
		if id == "" {
			continue
		}
		if isBalanceProtocol(proto) {
			if processor.liquidity.Mode == LiquidityActive && !processor.activeAt(proto, height) {
				continue
			}
			if _, ok := seenBalance[id]; ok {
				continue
			}
			seenBalance[id] = struct{}{}
			processor.enqueueRead(height, id, proto, "touched")
			continue
		}
		if !isCLAMMProtocol(proto) {
			continue
		}
		if processor.liquidity.Mode == LiquidityActive && !processor.activeAt(proto, height) {
			continue
		}
		if _, ok := seenCLAMM[id]; ok {
			continue
		}
		seenCLAMM[id] = struct{}{}
		record, ok := processor.clamm.get(id)
		if ok && record.Usable() && record.SnapshotHash != "" {
			continue
		}
		if processor.liquidity.Mode == LiquidityShadow {
			if _, compared := processor.shadow[id]; compared && ok && record.Usable() {
				continue
			}
		}
		processor.enqueueRead(height, id, proto, "touched")
	}
	budget := processor.syncBudget()
	seedCtx, cancel := context.WithTimeout(ctx, processor.seedTimeout())
	defer cancel()
	for _, id := range processor.due(height) {
		if err := ctx.Err(); err != nil {
			return err
		}
		if _, busy := processor.inFlight[id]; busy || processor.parked(id) {
			continue
		}
		if !processor.circuitAllows(height) {
			break
		}
		pool := processor.poolSeedWithHint(seedCtx, id)
		probe := processor.circuitHalfOpen(height)
		if budget <= 0 || seedCtx.Err() != nil {
			if err := ctx.Err(); err != nil {
				return err
			}
			if probe {
				processor.circuitProbe = true
			}
			launched := processor.startBackground(ctx, pool)
			if probe && !launched {
				processor.circuitProbe = false
			}
			continue
		}
		if probe {
			processor.circuitProbe = true
		}
		read, err := processor.liquidity.Seeder.Read(seedCtx, pool, budget)
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			timedOut := errors.Is(err, context.DeadlineExceeded) || errors.Is(seedCtx.Err(), context.DeadlineExceeded)
			if errors.Is(err, ErrDefer) {
				budget -= read.Calls
				launched := processor.startBackground(ctx, pool)
				if probe && !launched {
					processor.circuitProbe = false
				}
				continue
			}
			budget -= seedCalls(read)
			processor.seedFailed(height, id, err)
			if timedOut {
				if processor.circuitFailures < 3 {
					processor.startBackground(ctx, pool)
				}
				continue
			}
			continue
		}
		budget -= seedCalls(read)
		processor.acceptRead(height, hash, read, tables, touched, block)
		processor.circuitSuccess()
	}
	processor.notePending()
	return ctx.Err()
}

// seedCalls is how many RPC calls a read spent. A failure still costs at
// least one, so a budget of one cannot start a second synchronous read.
func seedCalls(read SeedRead) int {
	if read.Calls > 0 {
		return read.Calls
	}
	return 1
}

func (processor *Processor) poolSeed(id string) PoolSeed {
	seed := PoolSeed{PoolID: id}
	if read, ok := processor.pending.get(id); ok {
		seed.Protocol = read.Protocol
	}
	if read, ok := processor.shadowPending[id]; ok {
		seed.Protocol = read.Protocol
	}
	if record, ok := processor.clamm.get(id); ok {
		if record.Protocol != "" {
			seed.Protocol = record.Protocol
		}
		seed.Fee = record.Fee
	}
	if meta, ok := processor.poolMeta.get(id); ok {
		copyMeta := meta
		seed.Meta = &copyMeta
		if seed.Protocol == "" && meta.Protocol != "" {
			seed.Protocol = meta.Protocol
		}
	}
	return seed
}

func (processor *Processor) poolSeedWithHint(ctx context.Context, id string) PoolSeed {
	seed := processor.poolSeed(id)
	if seed.Meta == nil && processor.liquidity.Mode == LiquidityActive && processor.liquidity.PoolHints != nil {
		if hint, ok, err := processor.liquidity.PoolHints.LookupPoolHint(ctx, processor.liquidity.ChainID, id); err == nil && ok {
			seed.Hint = &hint
			if seed.Protocol == "" {
				seed.Protocol = normalize(hint.Protocol)
			}
		}
	}
	if isBalanceProtocol(seed.Protocol) {
		prev, _ := processor.balances.get(id)
		seed.PrevLadderHeight = prev.LadderHeight
		seed.LadderIntervalBlocks = processor.ladderInterval()
	}
	return seed
}

func (processor *Processor) seedFailed(height int64, id string, err error) {
	if isCircuitTrippingError(err) {
		processor.circuitFailure(height)
	} else {
		processor.circuitProbe = false
	}
	processor.noteFailure(height, id, err)
}

func (processor *Processor) due(height int64) []string {
	type item struct {
		id       string
		priority int
		seq      int64
	}
	var items []item
	add := func(id string, read pendingRead) {
		if read.NextRetryHeight > height {
			return
		}
		items = append(items, item{id, read.Priority, read.EnqueueSeq})
	}
	if processor.liquidity.Mode == LiquidityShadow {
		for id, read := range processor.shadowPending {
			add(id, read)
		}
	} else {
		for id, read := range processor.pending.values {
			add(id, read)
		}
	}
	slices.SortFunc(items, func(left, right item) int {
		return cmp.Or(cmp.Compare(left.priority, right.priority), cmp.Compare(left.seq, right.seq))
	})
	ids := make([]string, len(items))
	for index, item := range items {
		ids[index] = item.id
	}
	return ids
}

func (processor *Processor) noteFailure(height int64, id string, err error) {
	processor.options.Logger.Warn("seed read failed", "pool", id, "height", height, "error", err)
	shift := func(attempts int) int64 {
		if attempts > 5 {
			attempts = 5
		}
		return int64(1 << attempts)
	}
	if processor.liquidity.Mode == LiquidityShadow {
		current, ok := processor.shadowPending[id]
		if !ok {
			return
		}
		current.Attempts++
		current.NextRetryHeight = height + shift(current.Attempts)
		processor.shadowPending[id] = current
		return
	}
	current, ok := processor.pending.get(id)
	if !ok {
		return
	}
	current.Attempts++
	current.NextRetryHeight = height + shift(current.Attempts)
	processor.pending.set(height, id, current)
}

func (processor *Processor) notePending() {
	metrics.LiquidityPending.WithLabelValues(processor.chainLabel()).Set(float64(len(processor.pending.values) + len(processor.shadowPending)))
}

func (processor *Processor) startBackground(ctx context.Context, pool PoolSeed) bool {
	if processor.seedResults == nil || processor.liquidity.Seeder == nil {
		return false
	}
	if _, ok := processor.inFlight[pool.PoolID]; ok || len(processor.inFlight) >= processor.workers() {
		return false
	}
	runCtx, cancel := context.WithCancel(ctx)
	epoch := processor.reorgEpoch
	processor.inFlight[pool.PoolID] = epoch
	processor.flightCancels[pool.PoolID] = cancel
	go func() {
		defer cancel()
		read, err := processor.liquidity.Seeder.Read(runCtx, pool, -1)
		select {
		case processor.seedResults <- seedDelivery{epoch: epoch, pool: pool.PoolID, read: read, err: err}:
		case <-runCtx.Done():
			select {
			case processor.seedResults <- seedDelivery{epoch: epoch, pool: pool.PoolID, err: runCtx.Err()}:
			default:
			}
		}
	}()
	return true
}

func (processor *Processor) drainSeeds(height int64, hash string, tables, touched map[string]struct{}, block *streamv1.BlockEvent) {
	if processor.seedResults == nil {
		return
	}
	for {
		select {
		case delivery := <-processor.seedResults:
			// An older attempt must not clear a read that started after the reorg.
			if started, ok := processor.inFlight[delivery.pool]; ok && started == delivery.epoch {
				delete(processor.inFlight, delivery.pool)
				delete(processor.flightCancels, delivery.pool)
			}
			if delivery.epoch != processor.reorgEpoch {
				continue
			}
			if delivery.err != nil {
				if errors.Is(delivery.err, context.Canceled) {
					processor.circuitProbe = false
				} else {
					processor.seedFailed(height, delivery.pool, delivery.err)
				}
				continue
			}
			processor.acceptRead(height, hash, delivery.read, tables, touched, block)
			processor.circuitSuccess()
		default:
			return
		}
	}
}

func (processor *Processor) acceptRead(height int64, hash string, read SeedRead, tables, touched map[string]struct{}, block *streamv1.BlockEvent) {
	if read.PoolID == "" || !processor.seedingReadNow(height, read.Protocol) {
		return
	}
	if processor.liquidity.Mode == LiquidityShadow {
		processor.installShadow(height, hash, read)
		return
	}
	if read.Kind == seedKindBalance || read.Balance != nil {
		switch {
		case read.Height > height:
			processor.queueFuture(height, read)
		case read.Height == height && read.Hash == hash:
			processor.installBalance(height, read, touched)
		case read.Height == height:
			processor.noteFailure(height, read.PoolID, errors.New("seed hash does not match the canonical block"))
		default:
			snap, found := processor.blockAt(read.Height)
			if !found || snap.Hash != read.Hash {
				processor.noteFailure(height, read.PoolID, errors.New("balance snapshot cannot be verified on the canonical branch"))
				return
			}
			processor.installBalance(height, read, touched)
		}
		return
	}
	switch {
	case read.Height > height:
		processor.queueFuture(height, read)
	case read.Height == height && read.Hash == hash:
		processor.installTable(height, read, read.Height, tables)
	case read.Height == height:
		processor.noteFailure(height, read.PoolID, errors.New("seed hash does not match the canonical block"))
	default:
		if !processor.replayInstall(height, read, tables) {
			processor.noteFailure(height, read.PoolID, errors.New("seed snapshot cannot be replayed on the canonical branch"))
			return
		}
		if block != nil {
			processor.reapply(height, block, read.PoolID, tables)
		}
	}
}

func (processor *Processor) parked(id string) bool {
	for _, reads := range processor.pendingFuture {
		for _, read := range reads {
			if read.PoolID == id {
				return true
			}
		}
	}
	return false
}

func (processor *Processor) seedingReadNow(height int64, protocol string) bool {
	switch processor.liquidity.Mode {
	case LiquidityShadow:
		return true
	case LiquidityActive:
		return processor.activeAt(protocol, height)
	default:
		return false
	}
}

func (processor *Processor) installFuture(height int64, hash string, tables, touched map[string]struct{}) {
	reads := processor.pendingFuture[height]
	delete(processor.pendingFuture, height)
	for _, read := range reads {
		if read.Hash != hash || !processor.seedingReadNow(height, read.Protocol) {
			continue
		}
		if processor.liquidity.Mode == LiquidityShadow {
			processor.installShadow(height, hash, read)
			continue
		}
		if read.Kind == seedKindBalance || read.Balance != nil {
			processor.installBalance(height, read, touched)
			continue
		}
		processor.installTable(height, read, read.Height, tables)
	}
}

func (processor *Processor) replayInstall(height int64, read SeedRead, tables map[string]struct{}) bool {
	snap, found := processor.blockAt(read.Height)
	if !found || snap.Hash != read.Hash {
		return false
	}
	trades, ok := processor.eventsBetween(read.Height, height-1)
	if !ok {
		return false
	}
	record, ticks, usable := replayTable(read, trades)
	if !usable {
		return false
	}
	read.Ticks = ticks
	read.SqrtPriceX96 = record.SqrtPriceX96
	processor.installTable(height, read, height-1, tables)
	return true
}

func (processor *Processor) reapply(height int64, block *streamv1.BlockEvent, id string, tables map[string]struct{}) {
	for _, trade := range block.GetTrades() {
		if normalize(trade.GetPoolId()) != id {
			continue
		}
		processor.applyRange(height, trade, tables)
		processor.checkSwap(height, trade, tables)
	}
}

func (processor *Processor) installTable(journalHeight int64, read SeedRead, covered int64, tables map[string]struct{}) {
	id := read.PoolID
	record := model.CLAMMPool{
		Protocol: read.Protocol, Fee: read.Fee, SnapshotHeight: read.Height, SnapshotHash: read.Hash,
		SqrtPriceX96: read.SqrtPriceX96, SwapDeltaHooks: read.SwapDeltaHooks, Tokens: read.Tokens,
	}
	if record.Protocol == "" {
		record.Protocol = protocolUniswapV3
	}
	if covered > read.Height {
		record.AppliedThrough = covered
	}
	if read.Meta != nil {
		processor.poolMeta.set(journalHeight, id, *read.Meta)
	}
	next := map[int32]string{}
	for tick, net := range read.Ticks {
		if net != "" && net != "0" {
			next[tick] = net
		}
	}
	for tick := range processor.poolTicks[id] {
		if _, kept := next[tick]; !kept {
			processor.setTick(journalHeight, id, tick, "")
		}
	}
	for _, tick := range slices.Sorted(maps.Keys(next)) {
		if current, _ := processor.ticks.get(tickKey{id, tick}); current != next[tick] {
			processor.setTick(journalHeight, id, tick, next[tick])
		}
	}
	delete(processor.books, id)
	if _, err := processor.book(id); err != nil {
		record.Stale = true
	}
	processor.clamm.set(journalHeight, id, record)
	processor.indexCLAMM(id, record)
	if tables != nil {
		tables[id] = struct{}{}
	}
	if record.Stale {
		processor.enqueueRead(journalHeight, id, record.Protocol, "unusable")
		return
	}
	processor.clearPending(journalHeight, id)
}

func (processor *Processor) installBalance(journalHeight int64, read SeedRead, touched map[string]struct{}) {
	if read.Balance == nil {
		return
	}
	id := normalize(read.PoolID)
	if id == "" {
		return
	}
	if prev, ok := processor.balances.get(id); ok && prev.SnapshotHeight > read.Height {
		// Newer snapshot already installed; still clear pending if nothing touched it after prev.
		if p, has := processor.pending.get(id); !has || p.LastTouchedHeight <= prev.SnapshotHeight {
			processor.clearPending(journalHeight, id)
		}
		return
	}
	record := *read.Balance
	record.Protocol = normalize(record.Protocol)
	record.PoolAddress = normalize(record.PoolAddress)
	record.SnapshotHeight = read.Height
	record.SnapshotHash = read.Hash
	tokens := make([]string, len(record.Tokens))
	for i, t := range record.Tokens {
		tokens[i] = normalize(t)
	}
	record.Tokens = tokens
	record.Balances = slices.Clone(record.Balances)
	record.Weights = slices.Clone(record.Weights)
	record.Rates = slices.Clone(record.Rates)
	if len(record.Ladders) > 0 {
		record.LadderHeight = read.Height
	} else if prev, ok := processor.balances.get(id); ok && prev.Curve == record.Curve && slices.Equal(prev.Tokens, record.Tokens) {
		record.Ladders, record.LadderHeight = prev.Ladders, prev.LadderHeight
	}
	for i := range record.Derived {
		record.Derived[i].Token = normalize(record.Derived[i].Token)
		for j := range record.Derived[i].Underlyings {
			record.Derived[i].Underlyings[j] = normalize(record.Derived[i].Underlyings[j])
		}
	}
	if read.Meta != nil {
		processor.poolMeta.set(journalHeight, id, *read.Meta)
	}
	processor.balances.set(journalHeight, id, record)
	delete(processor.balanceEdges, id)
	processor.indexBalancePool(id, record)
	if touched != nil {
		for _, token := range record.Tokens {
			touched[processor.options.Catalog.Canonical(token)] = struct{}{}
		}
		for _, derived := range record.Derived {
			touched[processor.options.Catalog.Canonical(derived.Token)] = struct{}{}
		}
	}
	if p, ok := processor.pending.get(id); ok && p.LastTouchedHeight > read.Height {
		// Pool was touched after this read point; keep pending_reads for a fresh post-touch read.
		p.Attempts = 0
		p.NextRetryHeight = journalHeight
		p.Reason = "touched"
		processor.pending.set(journalHeight, id, p)
		return
	}
	processor.clearPending(journalHeight, id)
}

// installShadow folds a read into the shadow chain. A read of an earlier
// block is replayed to the parent of height. finishShadow then applies this
// block, so the comparison is the end of block height rather than the raw
// upstream snapshot, which in exact mode is the parent.
func (processor *Processor) installShadow(height int64, hash string, read SeedRead) {
	if read.Height > height {
		processor.queueFuture(height, read)
		return
	}
	if read.Height == height && read.Hash != hash {
		return
	}
	if read.Kind == seedKindBalance || read.Balance != nil {
		if read.Balance == nil {
			return
		}
		tipHash := read.Hash
		if read.Height < height {
			snap, found := processor.blockAt(read.Height)
			if !found || snap.Hash != read.Hash {
				return
			}
			tipHash = snap.Hash
		}
		processor.shadowBalances[read.PoolID] = shadowBalance{
			Record: *read.Balance, TipHeight: read.Height, TipHash: tipHash,
		}
		if processor.shadowPending[read.PoolID].LastTouchedHeight <= read.Height {
			delete(processor.shadowPending, read.PoolID)
		}
		return
	}
	record := model.CLAMMPool{
		Protocol: read.Protocol, Fee: read.Fee, SnapshotHeight: read.Height, SnapshotHash: read.Hash,
		SqrtPriceX96: read.SqrtPriceX96, SwapDeltaHooks: read.SwapDeltaHooks, Tokens: read.Tokens,
	}
	ticks := maps.Clone(read.Ticks)
	if ticks == nil {
		ticks = map[int32]string{}
	}
	tip, tipHash := read.Height, read.Hash
	if read.Height < height {
		snap, found := processor.blockAt(read.Height)
		if !found || snap.Hash != read.Hash {
			return
		}
		trades, ok := processor.eventsBetween(read.Height, height-1)
		if !ok {
			return
		}
		replayed, replayedTicks, usable := replayTable(read, trades)
		if !usable {
			return
		}
		record.SqrtPriceX96 = replayed.SqrtPriceX96
		record.Stale = replayed.Stale
		ticks = replayedTicks
		tip = height - 1
		if parent, ok := processor.blockAt(tip); ok {
			tipHash = parent.Hash
		}
	}
	processor.shadow[read.PoolID] = shadowTable{Record: record, Ticks: ticks, TipHeight: tip, TipHash: tipHash}
	delete(processor.shadowPending, read.PoolID)
}

func (processor *Processor) finishShadow(block *streamv1.BlockEvent) {
	if processor.liquidity.Mode != LiquidityShadow {
		return
	}
	height, hash := block.GetBlockHeight(), block.GetBlockHash()
	processor.advanceShadow(block)
	chain := processor.chainLabel()
	compared := map[string]struct{}{}
	for id, shadow := range processor.shadow {
		if shadow.TipHeight != height || shadow.TipHash != hash {
			continue
		}
		main, ok := processor.clamm.get(id)
		compared[id] = struct{}{}
		// A snapshot read above this block is not this block's end state, so
		// it is unpaired instead of a difference against the RPC sample.
		switch shadowResult(main, ok, processor.tickNets(id), shadow, height) {
		case "match":
			metrics.LiquidityShadow.WithLabelValues(chain, "match").Inc()
		case "differ":
			metrics.LiquidityShadow.WithLabelValues(chain, "differ").Inc()
		default:
			metrics.LiquidityShadow.WithLabelValues(chain, "unpaired").Inc()
		}
	}
	for _, snapshot := range block.GetTickSnapshots() {
		if !isCLAMMProtocol(normalize(snapshot.GetProtocol())) {
			continue
		}
		id := normalize(snapshot.GetPoolId())
		if id == "" {
			continue
		}
		if _, ok := compared[id]; ok {
			continue
		}
		metrics.LiquidityShadow.WithLabelValues(chain, "unpaired").Inc()
	}
	comparedBal := map[string]struct{}{}
	cutoff := height - int64(processor.replayWindow())
	for id, shadow := range processor.shadowBalances {
		if shadow.TipHeight < cutoff {
			delete(processor.shadowBalances, id)
			continue
		}
		if shadow.Compared || shadow.TipHeight > height {
			continue
		}
		if snap, found := processor.blockAt(shadow.TipHeight); !found || snap.Hash != shadow.TipHash {
			continue
		}
		main, ok := processor.balances.get(id)
		comparedBal[id] = struct{}{}
		switch shadowBalanceResult(main, ok && processor.balanceUnchanged(id, main.SnapshotHeight, shadow.TipHeight), shadow) {
		case "match":
			metrics.LiquidityShadow.WithLabelValues(chain, "match").Inc()
		case "differ":
			metrics.LiquidityShadow.WithLabelValues(chain, "differ").Inc()
		default:
			metrics.LiquidityShadow.WithLabelValues(chain, "unpaired").Inc()
		}
		shadow.Compared = true
		processor.shadowBalances[id] = shadow
	}
	for _, snapshot := range block.GetPoolBalances() {
		if !isBalanceProtocol(normalize(snapshot.GetProtocol())) {
			continue
		}
		id := normalize(snapshot.GetPoolId())
		if id == "" {
			continue
		}
		if _, ok := comparedBal[id]; ok {
			continue
		}
		metrics.LiquidityShadow.WithLabelValues(chain, "unpaired").Inc()
	}
}

// advanceShadow applies this block's events to shadow tables that stopped
// at the parent, so both paths are at the end of the block before the diff.
func (processor *Processor) advanceShadow(block *streamv1.BlockEvent) {
	height, hash := block.GetBlockHeight(), block.GetBlockHash()
	for id, table := range processor.shadow {
		if table.TipHeight >= height || table.Record.Stale {
			continue
		}
		if table.TipHeight != height-1 && table.Record.SnapshotHeight != height-1 {
			continue
		}
		read := SeedRead{
			PoolID: id, Protocol: table.Record.Protocol, Fee: table.Record.Fee,
			Tokens: table.Record.Tokens, Height: table.Record.SnapshotHeight, Hash: table.Record.SnapshotHash,
			SqrtPriceX96: table.Record.SqrtPriceX96, Ticks: table.Ticks,
		}
		replayed, ticks, _ := replayTable(read, block.GetTrades())
		table.Record.SqrtPriceX96 = replayed.SqrtPriceX96
		table.Record.Stale = replayed.Stale
		table.Record.AppliedThrough = height
		table.Ticks = ticks
		table.TipHeight, table.TipHash = height, hash
		processor.shadow[id] = table
	}
}

// revertShadow drops shadow tables that already include a reverted block.
// The table is not journaled, so a partial undo would keep the old fork's mint.
func (processor *Processor) revertShadow(rollbackTo int64) {
	for id, table := range processor.shadow {
		if table.TipHeight > rollbackTo || table.Record.AppliedThrough > rollbackTo || table.Record.SnapshotHeight > rollbackTo {
			delete(processor.shadow, id)
		}
	}
	for id, bal := range processor.shadowBalances {
		if bal.TipHeight > rollbackTo || bal.Record.SnapshotHeight > rollbackTo {
			delete(processor.shadowBalances, id)
		}
	}
}

func (processor *Processor) balanceUnchanged(id string, snapshotHeight, height int64) bool {
	if snapshotHeight > height || height-snapshotHeight > int64(len(processor.recent)) {
		return false
	}
	var seen int64
	for _, block := range processor.recent {
		if block.Height <= snapshotHeight || block.Height > height {
			continue
		}
		if _, touched := block.BalanceTouches[id]; touched {
			return false
		}
		seen++
	}
	return seen == height-snapshotHeight
}

func shadowBalanceResult(main model.BalancePool, paired bool, shadow shadowBalance) string {
	if !paired {
		return "unpaired"
	}
	if main.Curve == shadow.Record.Curve &&
		slices.Equal(main.Tokens, shadow.Record.Tokens) &&
		slices.Equal(main.Balances, shadow.Record.Balances) &&
		main.Fee == shadow.Record.Fee {
		return "match"
	}
	return "differ"
}

func (processor *Processor) tickNets(id string) map[int32]string {
	nets := make(map[int32]string, len(processor.poolTicks[id]))
	for tick := range processor.poolTicks[id] {
		if net, ok := processor.ticks.get(tickKey{id, tick}); ok && net != "" {
			nets[tick] = net
		}
	}
	return nets
}

func shadowResult(main model.CLAMMPool, ok bool, ticks map[int32]string, shadow shadowTable, height int64) string {
	if !ok || main.SnapshotHeight > height {
		return "unpaired"
	}
	if shadowMatches(main, ticks, shadow) {
		return "match"
	}
	return "differ"
}

func shadowMatches(main model.CLAMMPool, mainTicks map[int32]string, shadow shadowTable) bool {
	if main.Usable() != shadow.Record.Usable() || main.SqrtPriceX96 != shadow.Record.SqrtPriceX96 || main.Fee != shadow.Record.Fee {
		return false
	}
	if len(mainTicks) != len(shadow.Ticks) {
		return false
	}
	for tick, net := range mainTicks {
		if shadow.Ticks[tick] != net {
			return false
		}
	}
	return true
}

func (processor *Processor) blockAt(height int64) (canonicalBlock, bool) {
	var found canonicalBlock
	ok := false
	for _, snap := range processor.recent {
		if snap.Height == height {
			found, ok = snap, true
		}
	}
	return found, ok
}

func (processor *Processor) eventsBetween(from, to int64) ([]*streamv1.Trade, bool) {
	if to <= from {
		return nil, true
	}
	byHeight := make(map[int64]canonicalBlock, len(processor.recent))
	for _, snap := range processor.recent {
		byHeight[snap.Height] = snap
	}
	var trades []*streamv1.Trade
	for height := from + 1; height <= to; height++ {
		snap, ok := byHeight[height]
		if !ok {
			return nil, false
		}
		trades = append(trades, snap.Trades...)
	}
	return trades, true
}

func replayTable(read SeedRead, trades []*streamv1.Trade) (model.CLAMMPool, map[int32]string, bool) {
	record := model.CLAMMPool{
		Protocol: read.Protocol, Fee: read.Fee, SnapshotHeight: read.Height, SnapshotHash: read.Hash,
		SqrtPriceX96: read.SqrtPriceX96, Tokens: read.Tokens,
	}
	ticks := maps.Clone(read.Ticks)
	if ticks == nil {
		ticks = map[int32]string{}
	}
	for _, trade := range trades {
		if normalize(trade.GetPoolId()) != read.PoolID || record.Stale {
			continue
		}
		if span := trade.GetLiquidityRange(); span != nil {
			delta, ok := new(big.Int).SetString(span.GetLiquidityDelta(), 10)
			if !ok || span.GetTickLower() >= span.GetTickUpper() {
				record.Stale = true
				continue
			}
			if delta.Sign() != 0 {
				addTick(ticks, span.GetTickLower(), delta)
				addTick(ticks, span.GetTickUpper(), new(big.Int).Neg(delta))
			}
		}
		state := trade.GetPoolState()
		if trade.GetAction() != streamv1.TradeAction_TRADE_ACTION_SWAP || state.GetSqrtPriceX96() == "" {
			continue
		}
		record.SqrtPriceX96 = state.GetSqrtPriceX96()
		if state.GetLiquidity() == "" || state.GetTick() == "" {
			continue
		}
		reported, ok := new(big.Int).SetString(state.GetLiquidity(), 10)
		tick, err := strconv.ParseInt(state.GetTick(), 10, 32)
		book := newTickBook(tickMap(ticks))
		if !ok || err != nil || book.err != nil || book.active(int32(tick)).Cmp(reported) != 0 {
			record.Stale = true
		}
	}
	if book := newTickBook(tickMap(ticks)); book.err != nil {
		record.Stale = true
	}
	return record, ticks, !record.Stale
}

func addTick(ticks map[int32]string, tick int32, delta *big.Int) {
	net := new(big.Int)
	if current, ok := ticks[tick]; ok {
		net.SetString(current, 10)
	}
	net.Add(net, delta)
	if net.Sign() == 0 {
		delete(ticks, tick)
		return
	}
	ticks[tick] = net.String()
}

func tickMap(ticks map[int32]string) map[int]*big.Int {
	table := make(map[int]*big.Int, len(ticks))
	for tick, raw := range ticks {
		net, ok := new(big.Int).SetString(raw, 10)
		if !ok {
			net = nil
		}
		table[int(tick)] = net
	}
	return table
}
