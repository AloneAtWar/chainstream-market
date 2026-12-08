package biz

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"math/big"
	"slices"
	"strconv"
	"time"

	"github.com/AloneAtWar/chainstream-market/internal/pkg/metrics"
	"github.com/AloneAtWar/chainstream-market/internal/pkg/model"
	streamv1 "github.com/AloneAtWar/chainstream-market/proto/stream/v1"
	"github.com/shopspring/decimal"
	"google.golang.org/protobuf/proto"
)

const (
	// LiquidityOff keeps upstream tick snapshots.
	// LiquidityOff 继续使用上游的 tick 快照。
	LiquidityOff = "off"
	// LiquidityShadow reads Uniswap V3 itself and compares that with the
	// upstream snapshot. It does not write the new state kinds.
	// LiquidityShadow 自己读取 Uniswap V3 并和上游快照比对，不写新的状态种类。
	LiquidityShadow = "shadow"
	// LiquidityActive replaces upstream snapshots inside the configured ranges.
	// LiquidityActive 在配置的区间内用内置读取替换上游快照。
	LiquidityActive = "active"

	protocolUniswapV3 = "uniswap_v3"
)

// ErrDefer means one pool needs more calls than the block's sync budget, so
// the read continues in the background.
// ErrDefer 表示这个池子需要的调用超过了本块的同步预算，读取改到后台继续。
var ErrDefer = errors.New("liquidity: pool exceeds the sync call budget")

// LiquidityConfig selects how this process seeds Uniswap V3 tick tables.
// LiquidityConfig 选择本进程如何为 Uniswap V3 播种 tick 表。
type LiquidityConfig struct {
	Mode           string
	CutoverHeight  int64
	Ranges         []HeightRange
	SyncCallBudget int
	ReplayWindow   int
	Workers        int
	SyncTimeout    time.Duration
	Chain          string
	Seeder         TickSeeder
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
	PoolID   string
	Protocol string
	Fee      uint32
}

// SeedRead is a tick table locked to one block hash.
// SeedRead 是锁定在某一个区块哈希上的 tick 表。
type SeedRead struct {
	PoolID       string
	Protocol     string
	Fee          uint32
	Tokens       [2]string
	Height       int64
	Hash         string
	SqrtPriceX96 string
	Ticks        map[int32]string
	Calls        int
}

// TickSeeder reads one pool. budget is the calls still allowed in this
// block; negative means the background limit. ErrDefer asks for a later try.
// TickSeeder 读取一个池子。budget 是本块还允许的调用次数，负数表示后台读取。
// 返回 ErrDefer 表示这次先不做，交给后台。
type TickSeeder interface {
	Read(ctx context.Context, pool PoolSeed, budget int) (SeedRead, error)
}

type pendingRead struct {
	Protocol        string `json:"protocol"`
	Kind            string `json:"kind"`
	Priority        int    `json:"priority"`
	Reason          string `json:"reason"`
	EnqueuedHeight  int64  `json:"enqueued_height"`
	EnqueueSeq      int64  `json:"enqueue_seq"`
	Attempts        int    `json:"attempts"`
	NextRetryHeight int64  `json:"next_retry_height"`
}

type pendingInvalidation struct {
	Height int64 `json:"height"`
}

type canonicalBlock struct {
	Height int64
	Hash   string
	Trades []*streamv1.Trade
}

type shadowTable struct {
	Record    model.CLAMMPool
	Ticks     map[int32]string
	TipHeight int64
	TipHash   string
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

// activeAt reports whether built-in seeding owns protocol at height.
func (processor *Processor) activeAt(protocol string, height int64) bool {
	if processor.liquidity.Mode != LiquidityActive || protocol != protocolUniswapV3 {
		return false
	}
	for _, span := range processor.liquidity.ranges() {
		if span.Protocol != "" && span.Protocol != protocolUniswapV3 {
			continue
		}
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

func (processor *Processor) openHeight(height int64, hash string, tables map[string]struct{}) {
	processor.drainSeeds(height, hash, tables, nil)
	processor.installFuture(height, hash, tables)
	processor.isolateActive(height, tables)
}

func (processor *Processor) isolateActive(height int64, tables map[string]struct{}) {
	if !processor.activeAt(protocolUniswapV3, height) {
		return
	}
	entered := height == 0 || !processor.activeAt(protocolUniswapV3, height-1)
	for _, id := range slices.Sorted(maps.Keys(processor.clamm.values)) {
		record := processor.clamm.values[id]
		if record.Protocol != protocolUniswapV3 {
			continue
		}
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
			processor.enqueueRead(height, id, protocolUniswapV3, "cutover")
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
			if priority < current.Priority {
				current.Priority, current.Reason = priority, reason
				processor.shadowPending[id] = current
			}
			return
		}
		processor.enqueueSeq++
		processor.shadowPending[id] = pendingRead{
			Protocol: protocol, Kind: "clamm", Priority: priority, Reason: reason,
			EnqueuedHeight: height, EnqueueSeq: processor.enqueueSeq, NextRetryHeight: height,
		}
		return
	}
	if !processor.activeAt(protocol, height) {
		return
	}
	if current, ok := processor.pending.get(id); ok {
		if priority < current.Priority {
			current.Priority, current.Reason = priority, reason
			processor.pending.set(height, id, current)
		}
		return
	}
	processor.enqueueSeq++
	processor.pending.set(height, id, pendingRead{
		Protocol: protocol, Kind: "clamm", Priority: priority, Reason: reason,
		EnqueuedHeight: height, EnqueueSeq: processor.enqueueSeq, NextRetryHeight: height,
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
	}
	removed := map[string]struct{}{}
	for token, price := range processor.prices.values {
		if price.FromOracle || price.Pool != poolID {
			continue
		}
		processor.prices.remove(height, token)
		removed[token] = struct{}{}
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
	if !writeInvalidation {
		return
	}
	for token := range removed {
		processor.invalidations.set(height, token, pendingInvalidation{Height: height})
		processor.publishLoss[token] = struct{}{}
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
	for _, trade := range block.GetTrades() {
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

func (processor *Processor) seedOutstanding(ctx context.Context, height int64, hash string, block *streamv1.BlockEvent, tables map[string]struct{}) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	processor.drainSeeds(height, hash, tables, block)
	if processor.liquidity.Mode == LiquidityOff || processor.liquidity.Seeder == nil {
		processor.notePending()
		return ctx.Err()
	}
	if processor.liquidity.Mode == LiquidityActive && !processor.activeAt(protocolUniswapV3, height) {
		processor.notePending()
		return ctx.Err()
	}
	seen := make(map[string]struct{})
	for _, trade := range block.GetTrades() {
		if normalize(trade.GetProtocol()) != protocolUniswapV3 {
			continue
		}
		id := normalize(trade.GetPoolId())
		if id == "" {
			continue
		}
		if _, ok := seen[id]; ok {
			continue
		}
		seen[id] = struct{}{}
		record, ok := processor.clamm.get(id)
		if ok && record.Usable() && record.SnapshotHash != "" {
			continue
		}
		if processor.liquidity.Mode == LiquidityShadow {
			if _, compared := processor.shadow[id]; compared && ok && record.Usable() {
				continue
			}
		}
		processor.enqueueRead(height, id, protocolUniswapV3, "touched")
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
		pool := processor.poolSeed(id)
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
			processor.circuitFailure(height)
			if timedOut {
				processor.noteFailure(height, id, err)
				if processor.circuitFailures < 3 {
					processor.startBackground(ctx, pool)
				}
				continue
			}
			processor.noteFailure(height, id, err)
			continue
		}
		budget -= seedCalls(read)
		processor.acceptRead(height, hash, read, tables, block)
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
	if seed.Protocol == "" {
		seed.Protocol = protocolUniswapV3
	}
	return seed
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

func (processor *Processor) drainSeeds(height int64, hash string, tables map[string]struct{}, block *streamv1.BlockEvent) {
	if processor.seedResults == nil {
		return
	}
	for {
		select {
		case delivery := <-processor.seedResults:
			if errors.Is(delivery.err, context.Canceled) {
				processor.circuitProbe = false
			}
			// An older attempt must not clear a read that started after the reorg.
			if started, ok := processor.inFlight[delivery.pool]; ok && started == delivery.epoch {
				delete(processor.inFlight, delivery.pool)
				delete(processor.flightCancels, delivery.pool)
			}
			if delivery.epoch != processor.reorgEpoch {
				continue
			}
			if delivery.err != nil {
				if !errors.Is(delivery.err, context.Canceled) {
					processor.circuitFailure(height)
					processor.noteFailure(height, delivery.pool, delivery.err)
				}
				continue
			}
			processor.acceptRead(height, hash, delivery.read, tables, block)
			processor.circuitSuccess()
		default:
			return
		}
	}
}

func (processor *Processor) acceptRead(height int64, hash string, read SeedRead, tables map[string]struct{}, block *streamv1.BlockEvent) {
	if read.PoolID == "" || !processor.seedingNow(height) {
		return
	}
	if processor.liquidity.Mode == LiquidityShadow {
		processor.installShadow(height, hash, read)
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

func (processor *Processor) seedingNow(height int64) bool {
	switch processor.liquidity.Mode {
	case LiquidityShadow:
		return true
	case LiquidityActive:
		return processor.activeAt(protocolUniswapV3, height)
	default:
		return false
	}
}

func (processor *Processor) installFuture(height int64, hash string, tables map[string]struct{}) {
	reads := processor.pendingFuture[height]
	delete(processor.pendingFuture, height)
	if !processor.seedingNow(height) {
		return
	}
	for _, read := range reads {
		if read.Hash != hash {
			continue
		}
		if processor.liquidity.Mode == LiquidityShadow {
			processor.installShadow(height, hash, read)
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
		SqrtPriceX96: read.SqrtPriceX96, Tokens: read.Tokens,
	}
	if record.Protocol == "" {
		record.Protocol = protocolUniswapV3
	}
	if covered > read.Height {
		record.AppliedThrough = covered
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
	record := model.CLAMMPool{
		Protocol: read.Protocol, Fee: read.Fee, SnapshotHeight: read.Height, SnapshotHash: read.Hash,
		SqrtPriceX96: read.SqrtPriceX96, Tokens: read.Tokens,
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
		if snapshot.GetProtocol() != protocolUniswapV3 {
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
