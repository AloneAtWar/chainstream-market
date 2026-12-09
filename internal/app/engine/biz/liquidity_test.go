package biz

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/AloneAtWar/chainstream-market/internal/pkg/chainsync"
	"github.com/AloneAtWar/chainstream-market/internal/pkg/metrics"
	"github.com/AloneAtWar/chainstream-market/internal/pkg/model"
	streamv1 "github.com/AloneAtWar/chainstream-market/proto/stream/v1"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/shopspring/decimal"
)

func useLiquidity(t *testing.T, processor *Processor, config LiquidityConfig) {
	t.Helper()
	if err := config.validate(); err != nil {
		t.Fatalf("liquidity config: %v", err)
	}
	processor.liquidity = config
	processor.options.Liquidity = config
	if config.Seeder != nil && processor.seedResults == nil {
		processor.seedResults = make(chan seedDelivery, 8)
	}
}

type scriptSeeder struct {
	read  SeedRead
	err   error
	calls int
}

func (seeder *scriptSeeder) Read(context.Context, PoolSeed, int) (SeedRead, error) {
	seeder.calls++
	return seeder.read, seeder.err
}

type gateSeeder struct {
	started chan struct{}
	release chan struct{}
	read    SeedRead
	err     error
}

func (seeder *gateSeeder) Read(context.Context, PoolSeed, int) (SeedRead, error) {
	close(seeder.started)
	<-seeder.release
	return seeder.read, seeder.err
}

func TestCutoverIsolatesHashlessSnapshotOnTheCrossingBlock(t *testing.T) {
	processor := newTestProcessor(t)
	useLiquidity(t, processor, LiquidityConfig{Mode: LiquidityActive, CutoverHeight: 105, Chain: "eth"})
	ctx := context.Background()
	price := clSqrtAt(-269400)
	liquidity := "1000000000000000000"
	block := testBlock(104, 0, clSwap(clPool, price, liquidity, "-269400"))
	block.TickSnapshots = []*streamv1.PoolTickSnapshot{clSnapshot(103, price, 3000, map[int32]string{-270000: liquidity, -268800: "-" + liquidity})}
	if _, err := processor.Apply(ctx, block); err != nil {
		t.Fatalf("Apply(104) error = %v", err)
	}
	if _, ok := processor.priceOf(meme); !ok {
		t.Fatal("MEME has no price before the cutover")
	}
	processor.AfterRestore(104)
	if record, _ := processor.clamm.get(clPool); record.Stale {
		t.Fatal("restore at 104 isolated a pool that is still on the old source")
	}

	output, err := processor.Apply(ctx, testBlock(105, 12))
	if err != nil {
		t.Fatalf("Apply(105) error = %v", err)
	}
	record, _ := processor.clamm.get(clPool)
	if !record.Stale || record.SnapshotHash != "" {
		t.Fatalf("after cutover: %+v", record)
	}
	if _, ok := processor.pending.get(clPool); !ok {
		t.Fatal("cutover did not keep a pending read")
	}
	if _, ok := processor.priceOf(meme); ok {
		t.Fatal("stale pool still prices MEME")
	}
	invalid := false
	for _, price := range output.Prices {
		if price.Token == meme && price.Source == model.PriceSourceUnknown {
			invalid = true
		}
	}
	if !invalid {
		t.Fatalf("prices = %+v, want a MEME invalidation", output.Prices)
	}

	if err := processor.Revert(ctx, 104); err != nil {
		t.Fatalf("Revert(104) error = %v", err)
	}
	record, _ = processor.clamm.get(clPool)
	if record.Stale {
		t.Fatalf("revert restored a stale table: %+v", record)
	}
	if _, ok := processor.pending.get(clPool); ok {
		t.Fatal("pending read survived the revert of the cutover block")
	}
	if _, err := processor.Apply(ctx, testBlock(105, 24)); err != nil {
		t.Fatalf("Apply(105B) error = %v", err)
	}
	if _, ok := processor.pending.get(clPool); !ok {
		t.Fatal("the replacement cutover block did not schedule a read")
	}
}

func TestRestoreInsideTheRangeIsolatesWithoutANewBlock(t *testing.T) {
	processor := newTestProcessor(t)
	useLiquidity(t, processor, LiquidityConfig{Mode: LiquidityActive, CutoverHeight: 104, Chain: "eth"})
	price := clSqrtAt(-269400)
	liquidity := "1000000000000000000"
	block := testBlock(100, 0, clSwap(clPool, price, liquidity, "-269400"))
	block.TickSnapshots = []*streamv1.PoolTickSnapshot{clSnapshot(99, price, 3000, map[int32]string{-270000: liquidity, -268800: "-" + liquidity})}
	if _, err := processor.Apply(context.Background(), block); err != nil {
		t.Fatalf("Apply(100) error = %v", err)
	}
	processor.AfterRestore(104)
	record, _ := processor.clamm.get(clPool)
	if !record.Stale {
		t.Fatal("restore inside the active range left the hashless snapshot usable")
	}
	if _, ok := processor.pending.get(clPool); !ok {
		t.Fatal("restore did not record a pending read")
	}
	if _, ok := processor.invalidations.get(meme); !ok {
		t.Fatal("restore did not keep the price invalidation for the next block")
	}
	state, _ := processor.pools.get(clPool)
	if state.HasReserves {
		t.Fatal("isolated pool still has reserves before the next block")
	}
}

func TestSeedWithoutSwapRestoresThePoolPrice(t *testing.T) {
	processor := newTestProcessor(t)
	price := clSqrtAt(-269400)
	liquidity := "1000000000000000000"
	seeder := &scriptSeeder{read: SeedRead{
		PoolID: clPool, Protocol: protocolUniswapV3, Fee: 3000,
		Tokens: [2]string{meme, usdc}, Height: 100, Hash: "0xhash", SqrtPriceX96: price,
		Ticks: map[int32]string{-270000: liquidity, -268800: "-" + liquidity}, Calls: 4,
	}}
	useLiquidity(t, processor, LiquidityConfig{Mode: LiquidityActive, CutoverHeight: 100, Seeder: seeder, Chain: "eth"})
	processor.enqueueRead(100, clPool, protocolUniswapV3, "touched")
	block := testBlock(100, 0)
	block.Assets = []*streamv1.AssetFact{assetFact(usdc, recognized, 6)}
	if _, err := processor.Apply(context.Background(), block); err != nil {
		t.Fatalf("Apply(100) error = %v", err)
	}
	if _, ok := processor.priceOf(meme); ok {
		t.Fatal("MEME was priced before its decimals arrived")
	}
	woke := testBlock(101, 12)
	woke.Assets = []*streamv1.AssetFact{assetFact(meme, recognized, 18)}
	if _, err := processor.Apply(context.Background(), woke); err != nil {
		t.Fatalf("Apply(101) error = %v", err)
	}
	quote, ok := processor.priceOf(meme)
	if !ok || quote.Pool != clPool {
		t.Fatalf("MEME price after decimals = %+v, %t", quote, ok)
	}
	state, _ := processor.pools.get(clPool)
	if !state.HasPrice || !state.HasReserves {
		t.Fatalf("settled pool = %+v", state)
	}
}

func TestLateSeedReplaysThenRevertRestoresTheRead(t *testing.T) {
	processor := newTestProcessor(t)
	useLiquidity(t, processor, LiquidityConfig{Mode: LiquidityActive, CutoverHeight: 100, Chain: "eth"})
	liquidity := "1000000000000000000"
	price := clSqrtAt(-269400)
	processor.rememberBlock(testBlock(103, 0))
	processor.recent[0].Hash = "0xa103"
	mint := clMint(clPool, -269460, -269340, "500000000000000000")
	swap := clSwap(clPool, price, "1500000000000000000", "-269400")
	block104 := testBlock(104, 12, mint, swap)
	block104.BlockHash = "0xa104"
	processor.rememberBlock(block104)
	processor.enqueueRead(103, clPool, protocolUniswapV3, "stale")

	read := SeedRead{
		PoolID: clPool, Protocol: protocolUniswapV3, Fee: 3000, Height: 103, Hash: "0xa103",
		SqrtPriceX96: price, Ticks: map[int32]string{-270000: liquidity, -268800: "-" + liquidity},
	}
	if !processor.replayInstall(105, read, map[string]struct{}{}) {
		t.Fatal("replayInstall() = false")
	}
	record, _ := processor.clamm.get(clPool)
	if record.Stale || record.SnapshotHeight != 103 || record.SnapshotHash != "0xa103" || record.AppliedThrough != 104 {
		t.Fatalf("installed record = %+v", record)
	}
	if _, ok := processor.pending.get(clPool); ok {
		t.Fatal("a usable replay cleared nothing")
	}
	if err := processor.Revert(context.Background(), 104); err != nil {
		t.Fatalf("Revert(104) error = %v", err)
	}
	if _, ok := processor.clamm.get(clPool); ok {
		t.Fatal("revert left the installed table in place")
	}
	if _, ok := processor.pending.get(clPool); !ok {
		t.Fatal("revert did not restore the pending read")
	}
}

func TestReplayMismatchKeepsThePendingRead(t *testing.T) {
	processor := newTestProcessor(t)
	useLiquidity(t, processor, LiquidityConfig{Mode: LiquidityActive, CutoverHeight: 100, Chain: "eth"})
	price := clSqrtAt(-269400)
	processor.rememberBlock(&streamv1.BlockEvent{BlockHeight: 103, BlockHash: "0xa103"})
	swap := clSwap(clPool, price, "7", "-269400")
	block104 := testBlock(104, 12, swap)
	block104.BlockHash = "0xa104"
	processor.rememberBlock(block104)
	processor.enqueueRead(103, clPool, protocolUniswapV3, "stale")
	read := SeedRead{
		PoolID: clPool, Protocol: protocolUniswapV3, Height: 103, Hash: "0xa103", SqrtPriceX96: price,
		Ticks: map[int32]string{-270000: "1000000000000000000", -268800: "-1000000000000000000"},
	}
	if processor.replayInstall(105, read, nil) {
		t.Fatal("replayInstall() accepted a swap the table cannot explain")
	}
	if _, ok := processor.pending.get(clPool); !ok {
		t.Fatal("failed replay dropped the pending read")
	}
	if _, ok := processor.clamm.get(clPool); ok {
		t.Fatal("failed replay installed a table")
	}
}

func TestReorgDropsALateSeedResult(t *testing.T) {
	processor := newTestProcessor(t)
	seeder := &gateSeeder{started: make(chan struct{}), release: make(chan struct{}), err: errors.New("429")}
	useLiquidity(t, processor, LiquidityConfig{Mode: LiquidityActive, CutoverHeight: 100, Seeder: seeder, Chain: "eth"})
	processor.enqueueRead(100, clPool, protocolUniswapV3, "stale")
	processor.startBackground(context.Background(), processor.poolSeed(clPool))
	select {
	case <-seeder.started:
	case <-time.After(time.Second):
		t.Fatal("background read did not start")
	}
	if err := processor.RevertUnapplied(context.Background(), 100); err != nil {
		t.Fatalf("RevertUnapplied() error = %v", err)
	}
	close(seeder.release)
	deadline := time.After(time.Second)
	for len(processor.inFlight) > 0 {
		processor.drainSeeds(101, "0xhash", nil, nil, nil)
		select {
		case <-deadline:
			t.Fatal("late result was not drained")
		default:
		}
	}
	current, _ := processor.pending.get(clPool)
	if current.Attempts != 0 {
		t.Fatalf("old branch advanced the backoff: %+v", current)
	}
}

func TestShadowDoesNotPersistPendingReads(t *testing.T) {
	processor := newTestProcessor(t)
	useLiquidity(t, processor, LiquidityConfig{Mode: LiquidityShadow, Chain: "eth"})
	price := clSqrtAt(-269400)
	block := testBlock(100, 0)
	block.Pools = []*streamv1.PoolFact{{PoolId: clPool, Protocol: protocolUniswapV3}}
	block.TickSnapshots = []*streamv1.PoolTickSnapshot{clSnapshot(99, price, 3000, map[int32]string{-270000: "1", -268800: "-1"})}
	if _, err := processor.Apply(context.Background(), block); err != nil {
		t.Fatalf("Apply() error = %v", err)
	}
	if _, ok := processor.shadowPending[clPool]; !ok {
		t.Fatal("shadow did not queue a comparison")
	}
	delta, err := processor.TakeDelta()
	if err != nil {
		t.Fatalf("TakeDelta() error = %v", err)
	}
	for _, entry := range delta.Entries {
		if entry.Kind == model.StateKindPendingReads || entry.Kind == model.StateKindPendingPriceInvalidations || entry.Kind == model.StateKindPoolMeta {
			t.Fatalf("shadow wrote %s", entry.Kind)
		}
	}
}

func TestPoolFactsFollowActiveRangesAndPreserveVerifiedMeta(t *testing.T) {
	for _, mode := range []string{"", LiquidityOff, LiquidityActive} {
		t.Run(mode, func(t *testing.T) {
			processor := newTestProcessor(t)
			useLiquidity(t, processor, LiquidityConfig{Mode: mode, Ranges: []HeightRange{{Protocol: protocolCurve, From: 100}}})
			b := testBlock(100, 0)
			b.Pools = []*streamv1.PoolFact{
				{PoolId: clPool, Protocol: protocolCurve, TokenAddresses: []string{meme, usdc}},
				{PoolId: "0xother", Protocol: protocolBalancerV3},
			}
			before := testBlock(99, 0)
			before.Pools = b.Pools
			if _, err := processor.Apply(t.Context(), before); err != nil {
				t.Fatal(err)
			}
			if len(processor.poolMeta.values) != 0 {
				t.Fatal("pool metadata written before the active range")
			}
			if _, err := processor.Apply(t.Context(), b); err != nil {
				t.Fatal(err)
			}
			delta, err := processor.TakeDelta()
			if err != nil {
				t.Fatal(err)
			}
			count := 0
			for _, entry := range delta.Entries {
				if entry.Kind == model.StateKindPoolMeta {
					count++
				}
			}
			if mode != LiquidityActive {
				if count != 0 {
					t.Fatalf("persisted %d pool meta entries", count)
				}
				return
			}
			meta, ok := processor.poolMeta.get(clPool)
			if count != 1 || !ok || meta.SnapshotHash != "" || meta.SnapshotHeight != 100 || len(meta.Tokens) != 2 {
				t.Fatalf("active metadata = %+v, entries = %d", meta, count)
			}
			verified := balanceTestRead(clPool, protocolCurve, 100, b.BlockHash)
			processor.installBalance(100, verified, nil)
			later := testBlock(101, 12)
			later.Pools = b.Pools
			if _, err := processor.Apply(t.Context(), later); err != nil {
				t.Fatal(err)
			}
			meta, _ = processor.poolMeta.get(clPool)
			if meta.SnapshotHash != b.BlockHash || meta.SnapshotHeight != 100 || meta.Vault != "0xverified" {
				t.Fatalf("later PoolFact overwrote verified metadata: %+v", meta)
			}
		})
	}
}

func TestOffAndShadowExpirePricesInMemory(t *testing.T) {
	for _, mode := range []string{LiquidityOff, LiquidityShadow} {
		t.Run(mode, func(t *testing.T) {
			p := newTestProcessor(t)
			useLiquidity(t, p, LiquidityConfig{Mode: mode, MaxSnapshotAge: 10})
			p.prices.set(90, meme, tokenPrice{USD: decimal.NewFromInt(2), ExpiresAfter: 100})
			if _, ok := p.priceOf(meme); !ok {
				t.Fatal("fixture has no price")
			}
			out, err := p.Apply(t.Context(), testBlock(101, 12))
			if err != nil {
				t.Fatal(err)
			}
			if _, ok := p.prices.get(meme); ok {
				t.Fatal("expiration retained cached price")
			}
			for _, row := range out.Prices {
				if row.Source == model.PriceSourceUnknown {
					t.Fatalf("expiration published a loss: %+v", row)
				}
			}
		})
	}
}

func balanceTestRead(id, protocol string, height int64, hash string) SeedRead {
	return SeedRead{
		Kind: seedKindBalance, PoolID: id, Protocol: protocol, Height: height, Hash: hash,
		Meta: &model.PoolMeta{Protocol: protocol, PoolAddress: id, Vault: "0xverified", SnapshotHeight: height, SnapshotHash: hash},
		Balance: &model.BalancePool{
			Protocol: protocol, PoolAddress: id, SnapshotHeight: height, SnapshotHash: hash,
			Tokens: []string{meme, usdc}, Balances: []string{"1", "2"}, Curve: model.CurveCrypto,
		},
	}
}

func TestActiveBalanceSuppressionAndTradeEnqueue(t *testing.T) {
	for _, protocol := range []string{protocolCurve, protocolBalancerV3} {
		t.Run(protocol, func(t *testing.T) {
			p := newTestProcessor(t)
			seeder := &scriptSeeder{err: errDeterministicSeed}
			useLiquidity(t, p, LiquidityConfig{Mode: LiquidityActive, Seeder: seeder, Ranges: []HeightRange{{Protocol: protocol, From: 100}}})
			b := testBlock(100, 0, &streamv1.Trade{PoolId: clPool, Protocol: protocol})
			b.PoolBalances = []*streamv1.PoolBalanceSnapshot{{
				PoolId: clPool, Protocol: protocol, SnapshotHeight: 100,
				Tokens: []string{meme, usdc}, Balances: []string{"1", "2"},
			}}
			if _, err := p.Apply(t.Context(), b); err != nil {
				t.Fatal(err)
			}
			pending, ok := p.pending.get(clPool)
			if !ok || pending.Protocol != protocol || pending.LastTouchedHeight != 100 || seeder.calls != 1 {
				t.Fatalf("trade did not enqueue balance read: pending = %+v, calls = %d", pending, seeder.calls)
			}
			if _, ok := p.balances.get(clPool); ok {
				t.Fatal("active range accepted an upstream balance")
			}
		})
	}
}

func TestBalanceIsolationAndRevertDropDependentPrices(t *testing.T) {
	for _, revert := range []bool{false, true} {
		t.Run(fmt.Sprint(revert), func(t *testing.T) {
			p := newTestProcessor(t)
			useLiquidity(t, p, LiquidityConfig{Mode: LiquidityActive, Ranges: []HeightRange{{Protocol: protocolCurve, From: 100}}})
			read := balanceTestRead(clPool, protocolCurve, 101, "")
			p.balances.set(99, clPool, *read.Balance)
			p.prices.set(99, meme, tokenPrice{USD: decimal.NewFromInt(2), Pool: clPool})
			p.prices.set(99, "0xdependent", tokenPrice{USD: decimal.NewFromInt(2), Pool: "0xother", Via: meme})
			if revert {
				if err := p.Revert(t.Context(), 100); err != nil {
					t.Fatal(err)
				}
			} else {
				p.AfterRestore(100)
			}
			if _, ok := p.balances.get(clPool); ok {
				t.Fatal("unusable balance survived")
			}
			for _, token := range []string{meme, "0xdependent"} {
				if _, ok := p.prices.get(token); ok {
					t.Fatalf("retained dependent price %s", token)
				}
				if _, ok := p.invalidations.get(token); !ok {
					t.Fatalf("missing invalidation for %s", token)
				}
			}
			if _, ok := p.pending.get(clPool); !ok {
				t.Fatal("missing replacement read")
			}
		})
	}
}

func TestLateBalanceChecksCanonicalHashAndKeepsLatestState(t *testing.T) {
	p := newTestProcessor(t)
	useLiquidity(t, p, LiquidityConfig{Mode: LiquidityActive, Ranges: []HeightRange{{Protocol: protocolCurve, From: 90}}})
	old := balanceTestRead(clPool, protocolCurve, 99, "0x99")
	old.Balance.Ladders = []model.QuoteLadder{{In: 0, Out: 1, Amounts: []string{"1"}, Quotes: []string{"2"}}}
	p.installBalance(99, old, nil)
	p.enqueueRead(102, clPool, protocolCurve, "touched")
	p.rememberBlock(&streamv1.BlockEvent{BlockHeight: 100, BlockHash: "0x100"})
	p.rememberBlock(&streamv1.BlockEvent{BlockHeight: 101, BlockHash: "0x101"})
	late := balanceTestRead(clPool, protocolCurve, 101, "0xorphan")
	p.acceptRead(102, "0x102", late, nil, nil, nil)
	if got, _ := p.balances.get(clPool); got.SnapshotHeight != 99 {
		t.Fatalf("installed orphan balance: %+v", got)
	}
	late.Hash = "0x101"
	late.Meta.SnapshotHash = late.Hash
	p.acceptRead(102, "0x102", late, nil, nil, nil)
	got, _ := p.balances.get(clPool)
	if got.SnapshotHeight != 101 || got.SnapshotHash != late.Hash || got.LadderHeight != 99 || len(got.Ladders) != 1 {
		t.Fatalf("late canonical read installed %+v", got)
	}
	pending, ok := p.pending.get(clPool)
	if !ok || pending.LastTouchedHeight != 102 || pending.Attempts != 0 || pending.NextRetryHeight != 102 {
		t.Fatalf("late read consumed the newer touch: %+v, exists %t", pending, ok)
	}
	p.acceptRead(102, "0x102", balanceTestRead(clPool, protocolCurve, 100, "0x100"), nil, nil, nil)
	got, _ = p.balances.get(clPool)
	meta, _ := p.poolMeta.get(clPool)
	if got.SnapshotHeight != 101 || meta.SnapshotHash != "0x101" || !p.hasPending(clPool) {
		t.Fatalf("older read overwrote newer snapshot, metadata or pending work: %+v %+v", got, meta)
	}
}

func TestFutureBalanceInstallsOnlyOnItsCanonicalHash(t *testing.T) {
	for _, hash := range []string{"0x101", "0xorphan"} {
		t.Run(hash, func(t *testing.T) {
			p := newTestProcessor(t)
			useLiquidity(t, p, LiquidityConfig{Mode: LiquidityActive, Ranges: []HeightRange{{Protocol: protocolCurve, From: 100}}})
			p.acceptRead(100, "0x100", balanceTestRead(clPool, protocolCurve, 101, hash), nil, nil, nil)
			if !p.parked(clPool) || len(p.balances.values) != 0 || len(p.poolMeta.values) != 0 {
				t.Fatal("future balance installed early or was not parked")
			}
			b := testBlock(101, 12)
			b.BlockHash = "0x101"
			if _, err := p.Apply(t.Context(), b); err != nil {
				t.Fatal(err)
			}
			want := hash == b.BlockHash
			balance, hasBalance := p.balances.get(clPool)
			meta, hasMeta := p.poolMeta.get(clPool)
			if p.parked(clPool) || hasBalance != want || hasMeta != want ||
				want && (balance.SnapshotHash != hash || meta.SnapshotHash != hash) {
				t.Fatalf("future state after canonical %s: %+v %+v", b.BlockHash, balance, meta)
			}
		})
	}
}

func TestShadowBalancePairsUnchangedSnapshotsAndPrunes(t *testing.T) {
	for _, test := range []struct {
		label  string
		touch  bool
		differ bool
	}{
		{label: "match"},
		{label: "differ", differ: true},
		{label: "unpaired", touch: true},
	} {
		t.Run(test.label, func(t *testing.T) {
			p := newTestProcessor(t)
			chain := "shadow-balance-" + test.label
			useLiquidity(t, p, LiquidityConfig{Mode: LiquidityShadow, Chain: chain, ReplayWindow: 2})
			read := balanceTestRead(clPool, protocolCurve, 100, "0x100")
			p.balances.set(99, clPool, *balanceTestRead(clPool, protocolCurve, 99, "").Balance)
			p.enqueueRead(99, clPool, protocolCurve, "shadow")
			if test.differ {
				read.Balance.Balances[0] = "3"
			}
			p.acceptRead(100, "0x100", read, nil, nil, nil)
			b := testBlock(100, 0)
			b.BlockHash = "0x100"
			if test.touch {
				b.BalancePoolsTouched = []*streamv1.TouchedPool{{PoolId: clPool, Protocol: protocolCurve}}
			}
			counter := metrics.LiquidityShadow.WithLabelValues(chain, test.label)
			before := testutil.ToFloat64(counter)
			if _, err := p.Apply(t.Context(), b); err != nil {
				t.Fatal(err)
			}
			if testutil.ToFloat64(counter) != before+1 || p.hasPending(clPool) || len(p.poolMeta.values) != 0 {
				t.Fatalf("shadow balance comparison did not record %s or changed active state", test.label)
			}
			if _, err := p.Apply(t.Context(), testBlock(103, 12)); err != nil {
				t.Fatal(err)
			}
			if len(p.shadowBalances) != 0 {
				t.Fatal("expired shadow balance survived the replay window")
			}
		})
	}
}

func TestLateShadowBalanceComparesAtReadHeightOnce(t *testing.T) {
	p := newTestProcessor(t)
	const chain = "shadow-late-balance"
	useLiquidity(t, p, LiquidityConfig{Mode: LiquidityShadow, Chain: chain})
	p.balances.set(99, clPool, *balanceTestRead(clPool, protocolCurve, 99, "").Balance)
	b100 := testBlock(100, 0)
	b100.BlockHash = "0x100"
	if _, err := p.Apply(t.Context(), b100); err != nil {
		t.Fatal(err)
	}
	p.acceptRead(101, "0x101", balanceTestRead(clPool, protocolCurve, 100, "0x100"), nil, nil, nil)
	counter := metrics.LiquidityShadow.WithLabelValues(chain, "match")
	before := testutil.ToFloat64(counter)
	for _, height := range []int64{101, 102} {
		b := testBlock(height, height-100, &streamv1.Trade{PoolId: clPool, Protocol: protocolCurve})
		if _, err := p.Apply(t.Context(), b); err != nil {
			t.Fatal(err)
		}
		if got := testutil.ToFloat64(counter); got != before+1 {
			t.Fatalf("after block %d, match count = %f, want %f", height, got, before+1)
		}
	}
}

func TestTriangleDropsPricesThatDependOnAStalePool(t *testing.T) {
	processor := newTestProcessor(t)
	useLiquidity(t, processor, LiquidityConfig{Mode: LiquidityActive, CutoverHeight: 102, Chain: "eth"})
	ctx := context.Background()
	price := clSqrtAt(-269400)
	liquidity := "1000000000000000000"
	block := testBlock(100, 0, clSwap(clPool, price, liquidity, "-269400"))
	block.TickSnapshots = []*streamv1.PoolTickSnapshot{clSnapshot(99, price, 3000, map[int32]string{-270000: liquidity, -268800: "-" + liquidity})}
	if _, err := processor.Apply(ctx, block); err != nil {
		t.Fatalf("Apply(100) error = %v", err)
	}
	alt := "0x3333333333333333333333333333333333333333"
	mid := "0x4444444444444444444444444444444444444444"
	// ALT is priced through MEME, MID through ALT, and MEME can also see MID.
	// The only anchor path is the CLAMM pool.
	follow := testBlock(101, 12,
		swap("0xpool-alt-meme",
			leg{alt, "-1000000000000000000", "1000000000000000000000", 18},
			leg{meme, "1000000000000000000", "1000000000000000000000", 18},
		),
		swap("0xpool-mid-alt",
			leg{mid, "-1000000000000000000", "1000000000000000000000", 18},
			leg{alt, "1000000000000000000", "1000000000000000000000", 18},
		),
		swap("0xpool-meme-mid",
			leg{meme, "-1000000000000000000", "1000000000000000000000", 18},
			leg{mid, "1000000000000000000", "1000000000000000000000", 18},
		),
	)
	if _, err := processor.Apply(ctx, follow); err != nil {
		t.Fatalf("Apply(101) error = %v", err)
	}
	for _, token := range []string{meme, alt, mid} {
		if _, ok := processor.priceOf(token); !ok {
			t.Fatalf("%s has no price before the pool goes stale", token)
		}
	}
	output, err := processor.Apply(ctx, testBlock(102, 24, clSwap(clPool, price, "7", "-269400")))
	if err != nil {
		t.Fatalf("Apply(102) error = %v", err)
	}
	for _, token := range []string{meme, alt, mid} {
		if _, ok := processor.priceOf(token); ok {
			t.Fatalf("%s kept a price after its only anchor pool went stale", token)
		}
	}
	seen := map[string]int{}
	for _, row := range output.Prices {
		if row.Token == meme || row.Token == alt || row.Token == mid {
			seen[row.Token]++
			if row.Source != model.PriceSourceUnknown {
				t.Fatalf("%s price = %+v, want one invalidation", row.Token, row)
			}
		}
	}
	if len(seen) != 3 {
		t.Fatalf("invalidations = %v", seen)
	}
}

func TestFutureSnapshotKeepsTheBlockPrice(t *testing.T) {
	processor := newTestProcessor(t)
	now := clSqrtAt(-269400)
	future := clSqrtAt(-269000)
	liquidity := "1000000000000000000"
	block := testBlock(100, 0, clSwap(clPool, now, liquidity, "-269400"))
	block.TickSnapshots = []*streamv1.PoolTickSnapshot{clSnapshot(103, future, 3000, map[int32]string{-270000: liquidity, -268800: "-" + liquidity})}
	if _, err := processor.Apply(context.Background(), block); err != nil {
		t.Fatalf("Apply() error = %v", err)
	}
	state, _ := processor.pools.get(clPool)
	_, want, ok := concentratedPrice(now, 18, 6)
	if !ok || !state.HasPrice || !state.Price.Equal(want) {
		t.Fatalf("price = %s, want the block 100 swap %s", state.Price, want)
	}
}

func TestRevertDropsTheOrphanBlockAndStaleReserves(t *testing.T) {
	processor := newTestProcessor(t)
	ctx := context.Background()
	price := clSqrtAt(-269400)
	liquidity := "1000000000000000000"
	block := testBlock(100, 0, clSwap(clPool, price, liquidity, "-269400"))
	block.BlockHash = "0xa100"
	block.TickSnapshots = []*streamv1.PoolTickSnapshot{clSnapshot(102, price, 3000, map[int32]string{-270000: liquidity, -268800: "-" + liquidity})}
	if _, err := processor.Apply(ctx, block); err != nil {
		t.Fatalf("Apply(100) error = %v", err)
	}
	orphan := testBlock(103, 12)
	orphan.BlockHash = "0xa103"
	processor.rememberBlock(orphan)
	if err := processor.Revert(ctx, 101); err != nil {
		t.Fatalf("Revert(101) error = %v", err)
	}
	if _, ok := processor.blockAt(103); ok {
		t.Fatal("rollback kept the orphan block")
	}
	state, _ := processor.pools.get(clPool)
	if state.HasReserves || state.HasDepth {
		t.Fatalf("stale pool kept reserves: %+v", state)
	}
	replacement := testBlock(103, 24)
	replacement.BlockHash = "0xb103"
	processor.rememberBlock(replacement)
	read := SeedRead{
		PoolID: clPool, Protocol: protocolUniswapV3, Height: 103, Hash: "0xa103", SqrtPriceX96: price,
		Ticks: map[int32]string{-270000: liquidity, -268800: "-" + liquidity},
	}
	if processor.replayInstall(104, read, nil) {
		t.Fatal("orphan hash 0xa103 was accepted after 0xb103 replaced it")
	}
	next := testBlock(102, 36, swap("0xdust",
		leg{meme, "-1", "1", 18},
		leg{usdc, "1", "1", 6},
	))
	if _, err := processor.Apply(ctx, next); err != nil {
		t.Fatalf("Apply(102) error = %v", err)
	}
	if _, ok := processor.priceOf(meme); ok {
		t.Fatal("the block after the rollback priced MEME from stale reserves")
	}
}

func TestSyncBudgetCountsAFailedRead(t *testing.T) {
	processor := newTestProcessor(t)
	seeder := &budgetSeeder{err: errors.New("429")}
	useLiquidity(t, processor, LiquidityConfig{
		Mode: LiquidityActive, CutoverHeight: 100, SyncCallBudget: 1, Seeder: seeder, Chain: "eth",
	})
	processor.enqueueRead(100, "0xpool-a", protocolUniswapV3, "touched")
	processor.enqueueRead(100, "0xpool-b", protocolUniswapV3, "touched")
	if _, err := processor.Apply(context.Background(), testBlock(100, 0)); err != nil {
		t.Fatalf("Apply() error = %v", err)
	}
	if seeder.sync != 1 {
		t.Fatalf("synchronous reads = %d, want 1", seeder.sync)
	}
}

type budgetSeeder struct {
	sync int
	err  error
}

func (seeder *budgetSeeder) Read(_ context.Context, _ PoolSeed, budget int) (SeedRead, error) {
	if budget >= 0 {
		seeder.sync++
	}
	return SeedRead{Calls: 1}, seeder.err
}

func TestRestoredReadsKeepTheirQueuePosition(t *testing.T) {
	processor := newTestProcessor(t)
	useLiquidity(t, processor, LiquidityConfig{Mode: LiquidityActive, CutoverHeight: 1, Chain: "eth"})
	processor.pending.set(1, "0xold", pendingRead{Protocol: protocolUniswapV3, Priority: 1, EnqueueSeq: 40, NextRetryHeight: 1})
	processor.rebuildCLAMM()
	processor.enqueueRead(1, "0xnew", protocolUniswapV3, "touched")
	got, ok := processor.pending.get("0xnew")
	if !ok || got.EnqueueSeq != 41 {
		t.Fatalf("new read = %+v, %t, want seq 41", got, ok)
	}
	if due := processor.due(1); len(due) < 2 || due[0] != "0xold" {
		t.Fatalf("due = %v, want the restored read first", due)
	}
}

func TestOldSeedDoesNotClearTheNewFlight(t *testing.T) {
	processor := newTestProcessor(t)
	release := make(chan struct{})
	done := make(chan struct{})
	seeder := &releaseSeeder{started: make(chan struct{}), release: release, done: done}
	useLiquidity(t, processor, LiquidityConfig{Mode: LiquidityActive, CutoverHeight: 100, Seeder: seeder, Chain: "eth"})
	processor.enqueueRead(100, clPool, protocolUniswapV3, "stale")
	processor.startBackground(context.Background(), processor.poolSeed(clPool))
	select {
	case <-seeder.started:
	case <-time.After(time.Second):
		t.Fatal("read did not start")
	}
	if err := processor.RevertUnapplied(context.Background(), 100); err != nil {
		t.Fatalf("RevertUnapplied() error = %v", err)
	}
	processor.inFlight[clPool] = processor.reorgEpoch
	close(release)
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("read did not finish")
	}
	processor.drainSeeds(101, "0xhash", nil, nil, nil)
	if _, ok := processor.inFlight[clPool]; !ok {
		t.Fatal("the old result cleared the in-flight mark of the new read")
	}
}

type releaseSeeder struct {
	started chan struct{}
	release chan struct{}
	done    chan struct{}
	once    bool
}

func (seeder *releaseSeeder) Read(context.Context, PoolSeed, int) (SeedRead, error) {
	if !seeder.once {
		seeder.once = true
		close(seeder.started)
	}
	<-seeder.release
	close(seeder.done)
	return SeedRead{Calls: 1}, errors.New("429")
}

func TestFutureReadIsDroppedAfterTheRange(t *testing.T) {
	processor := newTestProcessor(t)
	useLiquidity(t, processor, LiquidityConfig{
		Mode: LiquidityActive, Chain: "eth",
		Ranges: []HeightRange{{Protocol: protocolUniswapV3, From: 100, To: 105}},
	})
	processor.pendingFuture[105] = []SeedRead{{
		PoolID: clPool, Protocol: protocolUniswapV3, Height: 105, Hash: "0xhash",
		SqrtPriceX96: clSqrtAt(-269400),
		Ticks:        map[int32]string{-270000: "1", -268800: "-1"},
	}}
	processor.installFuture(105, "0xhash", map[string]struct{}{}, nil)
	if _, ok := processor.clamm.get(clPool); ok {
		t.Fatal("a parked read was installed after active_ranges ended")
	}
}

func TestShadowDiffUsesTheEndOfTheBlock(t *testing.T) {
	processor := newTestProcessor(t)
	useLiquidity(t, processor, LiquidityConfig{Mode: LiquidityShadow, Chain: "eth"})
	price := clSqrtAt(-269400)
	liquidity := "1000000000000000000"
	sqrt, _ := new(big.Int).SetString(price, 10)
	moved := new(big.Int).Add(sqrt, big.NewInt(1000)).String()
	processor.shadow[clPool] = shadowTable{
		Record: model.CLAMMPool{
			Protocol: protocolUniswapV3, Fee: 3000, SnapshotHeight: 99, SqrtPriceX96: price,
		},
		Ticks:     map[int32]string{-270000: liquidity, -268800: "-" + liquidity},
		TipHeight: 99,
	}
	block := testBlock(100, 0, clSwap(clPool, moved, liquidity, "-269400"))
	block.TickSnapshots = []*streamv1.PoolTickSnapshot{clSnapshot(99, price, 3000, map[int32]string{-270000: liquidity, -268800: "-" + liquidity})}
	if _, err := processor.Apply(context.Background(), block); err != nil {
		t.Fatalf("Apply() error = %v", err)
	}
	main, _ := processor.clamm.get(clPool)
	shadow := processor.shadow[clPool]
	if shadow.TipHeight != 100 || shadow.Record.SqrtPriceX96 != main.SqrtPriceX96 || shadow.Record.SqrtPriceX96 == price {
		t.Fatalf("shadow sqrt = %s tip %d, main sqrt = %s", shadow.Record.SqrtPriceX96, shadow.TipHeight, main.SqrtPriceX96)
	}
}

func TestRestorePersistsCutoverIsolation(t *testing.T) {
	ctx := context.Background()
	memory := NewMemory()
	writer := newTestProcessor(t)
	price := clSqrtAt(-269400)
	liquidity := "1000000000000000000"
	block := testBlock(100, 0, clSwap(clPool, price, liquidity, "-269400"))
	block.TickSnapshots = []*streamv1.PoolTickSnapshot{clSnapshot(99, price, 3000, map[int32]string{-270000: liquidity, -268800: "-" + liquidity})}
	if _, err := writer.Apply(ctx, block); err != nil {
		t.Fatalf("Apply() error = %v", err)
	}
	delta, err := writer.TakeDelta()
	if err != nil {
		t.Fatalf("TakeDelta() error = %v", err)
	}
	checkpoint := chainsync.Checkpoint{ChainID: 1, Offset: 0, Height: 100, Hash: block.GetBlockHash()}
	if commitErr := memory.Commit(ctx, checkpoint, delta); commitErr != nil {
		t.Fatalf("Commit() error = %v", commitErr)
	}
	reader := newTestProcessor(t)
	useLiquidity(t, reader, LiquidityConfig{Mode: LiquidityActive, CutoverHeight: 100, Chain: "eth"})
	handler, err := NewHandler(HandlerOptions{ChainID: 1, Processor: reader, Output: memory, State: memory})
	if err != nil {
		t.Fatalf("NewHandler() error = %v", err)
	}
	if _, _, restoreErr := handler.Restore(ctx, 1); restoreErr != nil {
		t.Fatalf("Restore() error = %v", restoreErr)
	}
	state, ok, err := memory.LoadState(ctx, 1)
	if err != nil || !ok {
		t.Fatalf("LoadState() = %v, %v", ok, err)
	}
	stale, pending := false, false
	for _, entry := range state.Entries {
		switch entry.Kind {
		case model.StateKindCLAMMPools:
			var pool model.CLAMMPool
			if err := json.Unmarshal(entry.Value, &pool); err != nil {
				t.Fatalf("decode pool: %v", err)
			}
			stale = pool.Stale
		case model.StateKindPendingReads:
			pending = true
		}
	}
	if !stale || !pending {
		t.Fatalf("persisted isolation stale=%t pending=%t", stale, pending)
	}
}

func TestCutoverDropsThePriceOfAStalePool(t *testing.T) {
	processor := newTestProcessor(t)
	useLiquidity(t, processor, LiquidityConfig{Mode: LiquidityActive, CutoverHeight: 100, Chain: "eth"})
	processor.clamm.set(90, clPool, model.CLAMMPool{Protocol: protocolUniswapV3, Stale: true, SnapshotHeight: 90})
	processor.prices.set(90, meme, tokenPrice{USD: decimal.NewFromInt(2), Pool: clPool, Height: 90})
	processor.isolateActive(100, nil)
	if _, ok := processor.prices.get(meme); ok {
		t.Fatal("stale pool kept its cached price")
	}
	if _, ok := processor.pending.get(clPool); !ok {
		t.Fatal("stale pool was not queued for a read")
	}
	if _, ok := processor.publishLoss[meme]; !ok {
		t.Fatal("stale pool did not publish an invalidation")
	}
}

func TestRangeEntryDropsAZeroLiquidityPrice(t *testing.T) {
	processor := newTestProcessor(t)
	useLiquidity(t, processor, LiquidityConfig{
		Mode: LiquidityActive, Chain: "eth",
		Ranges: []HeightRange{
			{Protocol: protocolUniswapV3, From: 100, To: 110},
			{Protocol: protocolUniswapV3, From: 120},
		},
	})
	processor.clamm.set(120, clPool, model.CLAMMPool{
		Protocol: protocolUniswapV3, SnapshotHeight: 120, SnapshotHash: "0xzero",
		SqrtPriceX96: clSqrtAt(-269400), Fee: 3000,
	})
	processor.prices.set(110, meme, tokenPrice{USD: decimal.NewFromInt(2), Pool: clPool, Height: 110})
	processor.isolateActive(120, map[string]struct{}{})
	if _, ok := processor.prices.get(meme); ok {
		t.Fatal("zero-liquidity snapshot left the old price in place")
	}
}

func TestSyncTimeoutBacksOffAndContinuesInBackground(t *testing.T) {
	processor := newTestProcessor(t)
	seeder := &scriptSeeder{err: context.DeadlineExceeded, read: SeedRead{Calls: 1}}
	useLiquidity(t, processor, LiquidityConfig{
		Mode: LiquidityActive, CutoverHeight: 100, SyncCallBudget: 64, Seeder: seeder, Chain: "eth",
	})
	processor.enqueueRead(100, clPool, protocolUniswapV3, "touched")
	if _, err := processor.Apply(context.Background(), testBlock(100, 0)); err != nil {
		t.Fatalf("Apply() error = %v", err)
	}
	read, ok := processor.pending.get(clPool)
	if !ok || read.Attempts == 0 || read.NextRetryHeight <= 100 {
		t.Fatalf("pending after timeout = %+v, %t", read, ok)
	}
	if _, flying := processor.inFlight[clPool]; !flying {
		t.Fatal("timed out read was not moved to the background")
	}
}

func TestRevertDropsShadowStateFromTheOldFork(t *testing.T) {
	processor := newTestProcessor(t)
	processor.shadow[clPool] = shadowTable{
		Record:    model.CLAMMPool{Protocol: protocolUniswapV3, SnapshotHeight: 99},
		Ticks:     map[int32]string{-10: "5", 10: "-4", 20: "-1"},
		TipHeight: 101, TipHash: "0xa101",
	}
	if err := processor.Revert(context.Background(), 100); err != nil {
		t.Fatalf("Revert() error = %v", err)
	}
	if _, ok := processor.shadow[clPool]; ok {
		t.Fatal("shadow table kept the reverted fork's mint")
	}
}

func TestFutureSnapshotDoesNotCountAsAShadowDiff(t *testing.T) {
	main := model.CLAMMPool{SnapshotHeight: 103, SqrtPriceX96: "9"}
	shadow := shadowTable{Record: model.CLAMMPool{SqrtPriceX96: "1", SnapshotHeight: 100}, TipHeight: 100, TipHash: "0x100"}
	if got := shadowResult(main, true, map[int32]string{}, shadow, 100); got != "unpaired" {
		t.Fatalf("shadow result = %s, want unpaired", got)
	}
	matched := model.CLAMMPool{SnapshotHeight: 100, SqrtPriceX96: "1"}
	if got := shadowResult(matched, true, map[int32]string{}, shadow, 100); got != "match" {
		t.Fatalf("shadow result = %s, want match", got)
	}
}

func TestPriceCurrentUsesTheChainHead(t *testing.T) {
	if model.PriceCurrent(model.PriceSourceGraph, 100, 101) {
		t.Fatal("price stayed current after its expiry")
	}
	if !model.PriceCurrent(model.PriceSourceGraph, 100, 100) {
		t.Fatal("price was expired on its last valid height")
	}
	if model.PriceCurrent(model.PriceSourceUnknown, 0, 10) {
		t.Fatal("unknown source was treated as a price")
	}
}

func TestHeldPricesDoNotLeakAcrossBlocks(t *testing.T) {
	processor := newTestProcessor(t)
	processor.decimals.set(1, meme, 18)
	processor.decimals.set(1, usdc, 6)
	ready := []readyTrade{
		{held: lateTrade{Height: 100, Prices: map[string]decimal.Decimal{usdc: decimal.NewFromInt(1)}}, source: swap(clPool,
			leg{meme, "-1000000000000000000", "1000000000000000000000", 18},
			leg{usdc, "2000000", "3000000000000", 6},
		)},
		{held: lateTrade{Height: 101}, source: swap(clPool,
			leg{meme, "-1000000000000000000", "1000000000000000000000", 18},
			leg{usdc, "2000000", "3000000000000", 6},
		)},
	}
	past := processor.pastPrices(1, ready, nil, map[string]struct{}{meme: {}})
	if _, ok := past.at(meme, 101); ok {
		t.Fatal("block 101 reused block 100's held USDC price")
	}
}

func assertNoInvalidationState(t *testing.T, processor *Processor) {
	t.Helper()
	delta, err := processor.TakeDelta()
	if err != nil {
		t.Fatalf("TakeDelta() error = %v", err)
	}
	for _, entry := range delta.Entries {
		if entry.Kind == model.StateKindPendingPriceInvalidations {
			t.Fatalf("persisted invalidation = %+v", entry)
		}
	}
}

func assertNoUnknownPrice(t *testing.T, output model.BlockOutput) {
	t.Helper()
	for _, price := range output.Prices {
		if price.Source == model.PriceSourceUnknown {
			t.Fatalf("unknown price = %+v", price)
		}
	}
}

func TestNonActiveModesDoNotPersistStaleInvalidations(t *testing.T) {
	for _, mode := range []string{LiquidityOff, LiquidityShadow} {
		t.Run(mode, func(t *testing.T) {
			t.Run("apply", func(t *testing.T) {
				processor := newTestProcessor(t)
				useLiquidity(t, processor, LiquidityConfig{Mode: mode, Chain: "eth"})
				price, liquidity := clSqrtAt(-269400), "1000000000000000000"
				block := testBlock(100, 0, clSwap(clPool, price, liquidity, "-269400"))
				block.TickSnapshots = []*streamv1.PoolTickSnapshot{
					clSnapshot(99, price, 3000, map[int32]string{-270000: liquidity, -268800: "-" + liquidity}),
				}
				if _, err := processor.Apply(context.Background(), block); err != nil {
					t.Fatalf("Apply(100) error = %v", err)
				}
				if _, ok := processor.priceOf(meme); !ok {
					t.Fatal("test fixture did not derive a price before the stale transition")
				}
				assertNoInvalidationState(t, processor)
				output, err := processor.Apply(context.Background(), testBlock(101, 12, clSwap(clPool, price, "7", "-269400")))
				if err != nil {
					t.Fatalf("Apply(101) error = %v", err)
				}
				if record, _ := processor.clamm.get(clPool); !record.Stale {
					t.Fatal("mismatched swap did not mark the pool stale")
				}
				assertNoUnknownPrice(t, output)
				assertNoInvalidationState(t, processor)
			})

			t.Run("revert", func(t *testing.T) {
				processor := newTestProcessor(t)
				useLiquidity(t, processor, LiquidityConfig{Mode: mode, Chain: "eth"})
				price, liquidity := clSqrtAt(-269400), "1000000000000000000"
				block := testBlock(100, 0, clSwap(clPool, price, liquidity, "-269400"))
				block.TickSnapshots = []*streamv1.PoolTickSnapshot{
					clSnapshot(102, price, 3000, map[int32]string{-270000: liquidity, -268800: "-" + liquidity}),
				}
				if _, err := processor.Apply(context.Background(), block); err != nil {
					t.Fatalf("Apply(100) error = %v", err)
				}
				if _, ok := processor.priceOf(meme); !ok {
					t.Fatal("test fixture did not derive a price before the revert")
				}
				assertNoInvalidationState(t, processor)
				if err := processor.Revert(context.Background(), 100); err != nil {
					t.Fatalf("Revert(100) error = %v", err)
				}
				if record, _ := processor.clamm.get(clPool); !record.Stale {
					t.Fatal("revert did not mark the future snapshot stale")
				}
				assertNoInvalidationState(t, processor)
				output, err := processor.Apply(context.Background(), testBlock(101, 12, memeSell()))
				if err != nil {
					t.Fatalf("Apply(101) error = %v", err)
				}
				assertNoUnknownPrice(t, output)
				assertNoInvalidationState(t, processor)
			})
		})
	}
}

type deferBudgetSeeder struct {
	backgroundStarted chan struct{}
	backgroundDone    chan struct{}
	mu                sync.Mutex
	budgets           map[string][]int
}

func (seeder *deferBudgetSeeder) Read(ctx context.Context, pool PoolSeed, budget int) (SeedRead, error) {
	seeder.mu.Lock()
	seeder.budgets[pool.PoolID] = append(seeder.budgets[pool.PoolID], budget)
	seeder.mu.Unlock()
	if budget < 0 {
		close(seeder.backgroundStarted)
		<-ctx.Done()
		close(seeder.backgroundDone)
		return SeedRead{}, ctx.Err()
	}
	if pool.PoolID == "0xpool-a" {
		return SeedRead{}, ErrDefer
	}
	return SeedRead{Calls: 1}, errors.New("stop")
}

func (seeder *deferBudgetSeeder) syncBudget(pool string) int {
	seeder.mu.Lock()
	defer seeder.mu.Unlock()
	for _, budget := range seeder.budgets[pool] {
		if budget >= 0 {
			return budget
		}
	}
	return -1
}

func TestBudgetOnlyDeferKeepsAttemptsAndSyncBudget(t *testing.T) {
	processor := newTestProcessor(t)
	seeder := &deferBudgetSeeder{
		backgroundStarted: make(chan struct{}), backgroundDone: make(chan struct{}), budgets: make(map[string][]int),
	}
	useLiquidity(t, processor, LiquidityConfig{
		Mode: LiquidityActive, CutoverHeight: 100, SyncCallBudget: 5, Workers: 1, Seeder: seeder, Chain: "eth",
	})
	processor.enqueueRead(100, "0xpool-a", protocolUniswapV3, "touched")
	processor.enqueueRead(100, "0xpool-b", protocolUniswapV3, "touched")
	if _, err := processor.Apply(context.Background(), testBlock(100, 0)); err != nil {
		t.Fatalf("Apply() error = %v", err)
	}
	pending, ok := processor.pending.get("0xpool-a")
	if !ok || pending.Attempts != 0 {
		t.Fatalf("deferred pending read = %+v, %t", pending, ok)
	}
	if got := seeder.syncBudget("0xpool-b"); got != 5 {
		t.Fatalf("second pool budget = %d, want 5", got)
	}
	select {
	case <-seeder.backgroundStarted:
	case <-time.After(time.Second):
		t.Fatal("deferred read did not continue in the background")
	}
	if err := processor.RevertUnapplied(context.Background(), 100); err != nil {
		t.Fatalf("RevertUnapplied() error = %v", err)
	}
	select {
	case <-seeder.backgroundDone:
	case <-time.After(time.Second):
		t.Fatal("background read did not stop")
	}
}

func TestReplayRejectionKeepsReadAndAppliesBackoff(t *testing.T) {
	processor := newTestProcessor(t)
	useLiquidity(t, processor, LiquidityConfig{Mode: LiquidityActive, CutoverHeight: 100, Chain: "eth"})
	price := clSqrtAt(-269400)
	processor.rememberBlock(&streamv1.BlockEvent{BlockHeight: 103, BlockHash: "0xa103"})
	block := testBlock(104, 12, clSwap(clPool, price, "7", "-269400"))
	block.BlockHash = "0xa104"
	processor.rememberBlock(block)
	processor.enqueueRead(103, clPool, protocolUniswapV3, "stale")
	read := SeedRead{
		PoolID: clPool, Protocol: protocolUniswapV3, Height: 103, Hash: "0xa103", SqrtPriceX96: price,
		Ticks: map[int32]string{-270000: "1000000000000000000", -268800: "-1000000000000000000"},
	}
	processor.acceptRead(105, "0xa105", read, nil, nil, nil)
	pending, ok := processor.pending.get(clPool)
	if !ok || pending.Attempts != 1 || pending.NextRetryHeight <= 105 {
		t.Fatalf("pending after rejected replay = %+v, %t", pending, ok)
	}
	if _, installed := processor.clamm.get(clPool); installed {
		t.Fatal("rejected replay installed a table")
	}
}

func TestPureLiquidityReplayRejectionKeepsRead(t *testing.T) {
	processor := newTestProcessor(t)
	useLiquidity(t, processor, LiquidityConfig{Mode: LiquidityActive, CutoverHeight: 100, Chain: "eth"})
	price, liquidity := clSqrtAt(-269400), "1000000000000000000"
	processor.rememberBlock(&streamv1.BlockEvent{BlockHeight: 103, BlockHash: "0xa103"})
	block := testBlock(104, 12, clMint(clPool, -269340, -269460, liquidity))
	block.BlockHash = "0xa104"
	processor.rememberBlock(block)
	processor.enqueueRead(103, clPool, protocolUniswapV3, "stale")
	read := SeedRead{
		PoolID: clPool, Protocol: protocolUniswapV3, Height: 103, Hash: "0xa103", SqrtPriceX96: price,
		Ticks: map[int32]string{-270000: liquidity, -268800: "-" + liquidity},
	}
	processor.acceptRead(105, "0xa105", read, nil, nil, nil)
	pending, ok := processor.pending.get(clPool)
	if !ok || pending.Attempts != 1 || pending.NextRetryHeight <= 105 {
		t.Fatalf("pending after invalid mint replay = %+v, %t", pending, ok)
	}
}

func TestOrphanOnlyPoolIsNotReenqueued(t *testing.T) {
	processor := newTestProcessor(t)
	seeder := &scriptSeeder{read: SeedRead{Calls: 1}, err: errors.New("unavailable")}
	useLiquidity(t, processor, LiquidityConfig{Mode: LiquidityActive, CutoverHeight: 100, Seeder: seeder, Chain: "eth"})
	ctx := context.Background()
	if _, err := processor.Apply(ctx, testBlock(100, 0)); err != nil {
		t.Fatalf("Apply(100) error = %v", err)
	}
	orphan := testBlock(101, 12, clMint(clPool, -270000, -268800, "1000"))
	orphan.BlockHash = "0xorphan"
	if _, err := processor.Apply(ctx, orphan); err != nil {
		t.Fatalf("Apply(orphan) error = %v", err)
	}
	if _, ok := processor.pending.get(clPool); !ok {
		t.Fatal("orphan fork did not initially queue its V3 pool")
	}
	if err := processor.Revert(ctx, 100); err != nil {
		t.Fatalf("Revert(100) error = %v", err)
	}
	for _, block := range []*streamv1.BlockEvent{testBlock(101, 24), testBlock(102, 36)} {
		if _, err := processor.Apply(ctx, block); err != nil {
			t.Fatalf("Apply(%d) error = %v", block.GetBlockHeight(), err)
		}
		if _, ok := processor.pending.get(clPool); ok {
			t.Fatalf("canonical block %d resurrected the orphan-only pool", block.GetBlockHeight())
		}
	}
}

func TestPendingFutureDropsOutOfWindowReadsAndCapsQueue(t *testing.T) {
	processor := newTestProcessor(t)
	useLiquidity(t, processor, LiquidityConfig{Mode: LiquidityActive, CutoverHeight: 100, ReplayWindow: 10, Chain: "eth"})
	processor.queueFuture(100, SeedRead{PoolID: "past", Height: 100})
	processor.queueFuture(100, SeedRead{PoolID: "too-late", Height: 111})
	if len(processor.pendingFuture) != 0 {
		t.Fatalf("out-of-window reads were parked: %+v", processor.pendingFuture)
	}
	for index := range maxFutureReads + 1 {
		processor.queueFuture(100, SeedRead{PoolID: fmt.Sprintf("pool-%d", index), Height: 101})
	}
	reads := processor.pendingFuture[101]
	if len(reads) != maxFutureReads {
		t.Fatalf("parked reads = %d, want %d", len(reads), maxFutureReads)
	}
	for _, read := range reads {
		if read.PoolID == fmt.Sprintf("pool-%d", maxFutureReads) {
			t.Fatal("the read above maxFutureReads was queued")
		}
	}
}

func TestIsolateActiveDoesNotResettleAnUntouchedStalePool(t *testing.T) {
	processor := newTestProcessor(t)
	price, liquidity := clSqrtAt(-269400), "1000000000000000000"
	seeder := &scriptSeeder{read: SeedRead{
		PoolID: clPool, Protocol: protocolUniswapV3, Fee: 3000, Tokens: [2]string{meme, usdc},
		Height: 100, Hash: "0xhash", SqrtPriceX96: price,
		Ticks: map[int32]string{-270000: liquidity, -268800: "-" + liquidity}, Calls: 1,
	}}
	useLiquidity(t, processor, LiquidityConfig{Mode: LiquidityActive, CutoverHeight: 100, Seeder: seeder, Chain: "eth"})
	processor.enqueueRead(100, clPool, protocolUniswapV3, "touched")
	block := testBlock(100, 0)
	block.Assets = []*streamv1.AssetFact{assetFact(meme, recognized, 18), assetFact(usdc, recognized, 6)}
	if _, err := processor.Apply(context.Background(), block); err != nil {
		t.Fatalf("Apply(100) error = %v", err)
	}
	record, _ := processor.clamm.get(clPool)
	processor.liquidity.Seeder = nil
	processor.markStale(100, clPool, record, "test steady state")
	touched := make(map[string]struct{})
	processor.collectInvalidations(100, touched)
	loss := processor.reprice(100, NewBlockOutput(block), touched)
	if len(loss) != 1 || loss[0].Token != meme || loss[0].Source != model.PriceSourceUnknown {
		t.Fatalf("initial stale invalidation = %+v", loss)
	}
	if _, err := processor.TakeDelta(); err != nil {
		t.Fatalf("TakeDelta() error = %v", err)
	}
	for height := int64(101); height <= 103; height++ {
		output, err := processor.Apply(context.Background(), testBlock(height, (height-100)*12))
		if err != nil {
			t.Fatalf("Apply(%d) error = %v", height, err)
		}
		assertNoUnknownPrice(t, output)
		for _, row := range output.Prices {
			if row.Token == meme {
				t.Fatalf("block %d rewrote an untouched token price: %+v", height, row)
			}
		}
		delta, err := processor.TakeDelta()
		if err != nil {
			t.Fatalf("TakeDelta() error = %v", err)
		}
		for _, entry := range delta.Entries {
			if (entry.Kind == kindPools || entry.Kind == model.StateKindCLAMMPools) && entry.Key == clPool {
				t.Fatalf("block %d rewrote an unchanged pool: %+v", height, entry)
			}
		}
	}
}

func TestShadowIgnoresNonV3SnapshotsAndComparesFee(t *testing.T) {
	processor := newTestProcessor(t)
	const chain = "shadow-non-v3-test"
	useLiquidity(t, processor, LiquidityConfig{Mode: LiquidityShadow, Chain: chain})
	unpaired := metrics.LiquidityShadow.WithLabelValues(chain, "unpaired")
	before := testutil.ToFloat64(unpaired)
	block := testBlock(100, 0)
	block.TickSnapshots = []*streamv1.PoolTickSnapshot{{
		PoolId: "0xunsupported-clamm", Protocol: "unknown_clamm", SnapshotHeight: 99, SqrtPriceX96: clSqrtAt(-269400),
	}}
	processor.finishShadow(block)
	if got := testutil.ToFloat64(unpaired); got != before {
		t.Fatalf("non-V3 unpaired count = %v, want %v", got, before)
	}
	ticks := map[int32]string{-10: "5", 10: "-5"}
	main := model.CLAMMPool{Protocol: protocolUniswapV3, Fee: 500, SnapshotHeight: 99, SqrtPriceX96: "10"}
	shadow := shadowTable{Record: model.CLAMMPool{Protocol: protocolUniswapV3, Fee: 3000, SnapshotHeight: 99, SqrtPriceX96: "10"}, Ticks: ticks}
	if shadowMatches(main, ticks, shadow) {
		t.Fatal("shadow snapshots with different fees matched")
	}
}

type cancelReadSeeder struct {
	cancel           context.CancelFunc
	backgroundStart  chan struct{}
	backgroundDone   chan struct{}
	backgroundOnce   sync.Once
	backgroundDoneDo sync.Once
	mu               sync.Mutex
	calls            []string
}

func (seeder *cancelReadSeeder) Read(ctx context.Context, pool PoolSeed, budget int) (SeedRead, error) {
	seeder.mu.Lock()
	seeder.calls = append(seeder.calls, fmt.Sprintf("%s/%d", pool.PoolID, budget))
	seeder.mu.Unlock()
	if budget < 0 {
		seeder.backgroundOnce.Do(func() { close(seeder.backgroundStart) })
		<-ctx.Done()
		seeder.backgroundDoneDo.Do(func() { close(seeder.backgroundDone) })
		return SeedRead{}, ctx.Err()
	}
	seeder.cancel()
	return SeedRead{}, context.Canceled
}

func (seeder *cancelReadSeeder) called(pool string) bool {
	seeder.mu.Lock()
	defer seeder.mu.Unlock()
	for _, call := range seeder.calls {
		if strings.HasPrefix(call, pool+"/") {
			return true
		}
	}
	return false
}

func (seeder *cancelReadSeeder) backgroundCalled(pool string) bool {
	seeder.mu.Lock()
	defer seeder.mu.Unlock()
	for _, call := range seeder.calls {
		if strings.HasPrefix(call, pool+"/") && strings.HasSuffix(call, "/-1") {
			return true
		}
	}
	return false
}

func TestSyncSeedCancellationDoesNotChargeAttemptOrStartBackground(t *testing.T) {
	processor := newTestProcessor(t)
	ctx, cancel := context.WithCancel(context.Background())
	seeder := &cancelReadSeeder{
		cancel: cancel, backgroundStart: make(chan struct{}), backgroundDone: make(chan struct{}),
	}
	useLiquidity(t, processor, LiquidityConfig{Mode: LiquidityActive, CutoverHeight: 100, Seeder: seeder, Chain: "eth"})
	processor.enqueueRead(100, clPool, protocolUniswapV3, "touched")
	_, err := processor.Apply(ctx, testBlock(100, 0))
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Apply() error = %v, want context.Canceled", err)
	}
	pending, ok := processor.pending.get(clPool)
	if !ok || pending.Attempts != 0 {
		t.Fatalf("pending after cancellation = %+v, %t", pending, ok)
	}
	if seeder.backgroundCalled(clPool) {
		t.Fatal("a background read started after cancellation")
	}
}

func TestCancellationStopsInFlightWorkerWithoutNewReadsOrAttempts(t *testing.T) {
	processor := newTestProcessor(t)
	ctx, cancel := context.WithCancel(context.Background())
	seeder := &cancelReadSeeder{
		cancel: cancel, backgroundStart: make(chan struct{}), backgroundDone: make(chan struct{}),
	}
	useLiquidity(t, processor, LiquidityConfig{Mode: LiquidityActive, CutoverHeight: 100, Workers: 2, Seeder: seeder, Chain: "eth"})
	processor.enqueueRead(100, "0xpool-a", protocolUniswapV3, "touched")
	if !processor.startBackground(ctx, processor.poolSeed("0xpool-a")) {
		t.Fatal("failed to start the initial background worker")
	}
	select {
	case <-seeder.backgroundStart:
	case <-time.After(time.Second):
		t.Fatal("initial background worker did not start")
	}
	processor.enqueueRead(100, "0xpool-b", protocolUniswapV3, "touched")
	processor.enqueueRead(100, "0xpool-c", protocolUniswapV3, "touched")
	_, err := processor.Apply(ctx, testBlock(100, 0))
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Apply() error = %v, want context.Canceled", err)
	}
	select {
	case <-seeder.backgroundDone:
	case <-time.After(time.Second):
		t.Fatal("in-flight worker context was not canceled promptly")
	}
	if seeder.called("0xpool-c") {
		t.Fatal("a new read started after cancellation")
	}
	for _, id := range []string{"0xpool-a", "0xpool-b", "0xpool-c"} {
		pending, ok := processor.pending.get(id)
		if !ok || pending.Attempts != 0 {
			t.Fatalf("pending %s after cancellation = %+v, %t", id, pending, ok)
		}
	}
	deadline := time.Now().Add(time.Second)
	for len(processor.inFlight) != 0 && time.Now().Before(deadline) {
		processor.drainSeeds(100, "0xhash", nil, nil, nil)
		time.Sleep(time.Millisecond)
	}
	if len(processor.inFlight) != 0 || len(processor.flightCancels) != 0 {
		t.Fatalf("flights after cancellation = %v, cancels = %v", processor.inFlight, processor.flightCancels)
	}
}

func TestDrainSeedsClearsCompletedFlightCancels(t *testing.T) {
	processor := newTestProcessor(t)
	release := make(chan struct{})
	seeder := &releaseSeeder{started: make(chan struct{}), release: release, done: make(chan struct{})}
	useLiquidity(t, processor, LiquidityConfig{Mode: LiquidityActive, CutoverHeight: 100, Seeder: seeder, Chain: "eth"})
	processor.enqueueRead(100, clPool, protocolUniswapV3, "stale")
	if !processor.startBackground(context.Background(), processor.poolSeed(clPool)) {
		t.Fatal("failed to start background read")
	}
	select {
	case <-seeder.started:
	case <-time.After(time.Second):
		t.Fatal("background read did not start")
	}
	close(release)
	select {
	case <-seeder.done:
	case <-time.After(time.Second):
		t.Fatal("background read did not finish")
	}
	deadline := time.Now().Add(time.Second)
	for len(processor.inFlight) != 0 && time.Now().Before(deadline) {
		processor.drainSeeds(101, "0xhash", nil, nil, nil)
		time.Sleep(time.Millisecond)
	}
	processor.drainSeeds(101, "0xhash", nil, nil, nil)
	if len(processor.inFlight) != 0 || len(processor.flightCancels) != 0 {
		t.Fatalf("completed flights leaked: inFlight = %v, flightCancels = %v", processor.inFlight, processor.flightCancels)
	}
}

type circuitCall struct {
	pool   string
	budget int
}

type circuitSeeder struct {
	mu     sync.Mutex
	calls  []circuitCall
	errs   []error
	height int64
	hash   string
}

func (seeder *circuitSeeder) Read(_ context.Context, pool PoolSeed, budget int) (SeedRead, error) {
	seeder.mu.Lock()
	defer seeder.mu.Unlock()
	seeder.calls = append(seeder.calls, circuitCall{pool: pool.PoolID, budget: budget})
	var err error
	if len(seeder.errs) > 0 {
		err, seeder.errs = seeder.errs[0], seeder.errs[1:]
	}
	if err != nil {
		return SeedRead{Calls: 1}, err
	}
	return SeedRead{
		PoolID: pool.PoolID, Protocol: protocolUniswapV3, Height: seeder.height, Hash: seeder.hash,
		SqrtPriceX96: clSqrtAt(-269400), Ticks: map[int32]string{-270000: "1000", -268800: "-1000"}, Calls: 1,
	}, nil
}

func (seeder *circuitSeeder) setResult(height int64, hash string, errs ...error) {
	seeder.mu.Lock()
	defer seeder.mu.Unlock()
	seeder.height, seeder.hash, seeder.errs = height, hash, errs
}

func (seeder *circuitSeeder) callCount() int {
	seeder.mu.Lock()
	defer seeder.mu.Unlock()
	return len(seeder.calls)
}

func (seeder *circuitSeeder) backgroundCalls() int {
	seeder.mu.Lock()
	defer seeder.mu.Unlock()
	count := 0
	for _, call := range seeder.calls {
		if call.budget < 0 {
			count++
		}
	}
	return count
}

func TestCircuitOpensSkipsCooldownAndResetsAfterProbe(t *testing.T) {
	processor := newTestProcessor(t)
	seeder := &circuitSeeder{}
	useLiquidity(t, processor, LiquidityConfig{
		Mode: LiquidityActive, CutoverHeight: 100, SyncCallBudget: 8, Workers: 2, Seeder: seeder, Chain: "eth",
	})
	for _, id := range []string{"0xpool-a", "0xpool-b", "0xpool-c"} {
		processor.enqueueRead(100, id, protocolUniswapV3, "touched")
	}
	seeder.setResult(100, "0xhash", errSeedRPC, errSeedRPC, errSeedRPC)
	if _, err := processor.Apply(context.Background(), testBlock(100, 0)); err != nil {
		t.Fatalf("Apply(100) error = %v", err)
	}
	if got := seeder.callCount(); got != 3 {
		t.Fatalf("opening reads = %d, want 3", got)
	}
	if processor.circuitFailures != 3 || processor.circuitOpenUntil != 108 {
		t.Fatalf("circuit = failures %d until %d", processor.circuitFailures, processor.circuitOpenUntil)
	}
	if _, err := processor.Apply(context.Background(), testBlock(101, 12)); err != nil {
		t.Fatalf("Apply(101) error = %v", err)
	}
	processor.liquidity.SyncTimeout = time.Nanosecond
	if _, err := processor.Apply(context.Background(), testBlock(102, 24)); err != nil {
		t.Fatalf("Apply(102) error = %v", err)
	}
	processor.liquidity.SyncTimeout = 0
	for height := int64(103); height <= 107; height++ {
		if _, err := processor.Apply(context.Background(), testBlock(height, (height-100)*12)); err != nil {
			t.Fatalf("Apply(%d) error = %v", height, err)
		}
	}
	if got := seeder.callCount(); got != 3 || seeder.backgroundCalls() != 0 {
		t.Fatalf("cooldown calls = %d total, %d background; want 3, 0", got, seeder.backgroundCalls())
	}
	seeder.setResult(108, "0xhash")
	if _, err := processor.Apply(context.Background(), testBlock(108, 96)); err != nil {
		t.Fatalf("Apply(108) error = %v", err)
	}
	if got := seeder.callCount(); got != 6 {
		t.Fatalf("reads after half-open success = %d, want 6", got)
	}
	if processor.circuitFailures != 0 || processor.circuitProbe || len(processor.pending.values) != 0 {
		t.Fatalf("circuit after recovery = failures %d probe %t pending %v",
			processor.circuitFailures, processor.circuitProbe, processor.pending.values)
	}
}

func TestCircuitHalfOpenFailureAllowsOnlyOneProbe(t *testing.T) {
	processor := newTestProcessor(t)
	seeder := &circuitSeeder{}
	useLiquidity(t, processor, LiquidityConfig{Mode: LiquidityActive, CutoverHeight: 100, SyncCallBudget: 8, Seeder: seeder, Chain: "eth"})
	processor.enqueueRead(100, "0xpool-a", protocolUniswapV3, "touched")
	processor.enqueueRead(100, "0xpool-b", protocolUniswapV3, "touched")
	processor.circuitFailures, processor.circuitOpenUntil = 3, 100
	seeder.setResult(100, "0xhash", errSeedRPC)
	if _, err := processor.Apply(context.Background(), testBlock(100, 0)); err != nil {
		t.Fatalf("Apply() error = %v", err)
	}
	if got := seeder.callCount(); got != 1 {
		t.Fatalf("half-open probes = %d, want 1", got)
	}
	if processor.circuitOpenUntil != 108 || processor.circuitProbe {
		t.Fatalf("failed probe circuit = until %d probe %t", processor.circuitOpenUntil, processor.circuitProbe)
	}
	first, _ := processor.pending.get("0xpool-a")
	second, _ := processor.pending.get("0xpool-b")
	if first.Attempts != 1 || second.Attempts != 0 {
		t.Fatalf("attempts after failed probe = %d, %d", first.Attempts, second.Attempts)
	}
}

func TestCircuitProbeIsNotStuckWhenNoReadIsDue(t *testing.T) {
	processor := newTestProcessor(t)
	seeder := &circuitSeeder{}
	useLiquidity(t, processor, LiquidityConfig{Mode: LiquidityActive, CutoverHeight: 100, Seeder: seeder, Chain: "eth"})
	processor.circuitFailures, processor.circuitOpenUntil = 3, 100
	if _, err := processor.Apply(context.Background(), testBlock(100, 0)); err != nil {
		t.Fatalf("Apply(100) error = %v", err)
	}
	if processor.circuitProbe {
		t.Fatal("an empty due queue left a probe in progress")
	}
	processor.enqueueRead(101, clPool, protocolUniswapV3, "touched")
	seeder.setResult(101, "0xhash")
	if _, err := processor.Apply(context.Background(), testBlock(101, 12)); err != nil {
		t.Fatalf("Apply(101) error = %v", err)
	}
	if got := seeder.callCount(); got != 1 {
		t.Fatalf("probe calls after an empty block = %d, want 1", got)
	}
	if processor.circuitFailures != 0 || processor.circuitProbe {
		t.Fatalf("successful probe did not close circuit: %+v", processor)
	}
}

func TestDerivedPricesPropagateExpiryAcrossHops(t *testing.T) {
	processor := newTestProcessor(t)
	tokenA := "0x3333333333333333333333333333333333333333"
	tokenB := "0x4444444444444444444444444444444444444444"
	tokenC := "0x5555555555555555555555555555555555555555"
	processor.prices.set(100, tokenA, tokenPrice{USD: decimal.NewFromInt(2), ExpiresAfter: 110})
	processor.pools.set(100, "0xpool-a-b", pool{
		Tokens: [2]string{tokenB, tokenA}, Reserves: [2]decimal.Decimal{decimal.NewFromInt(1000), decimal.NewFromInt(4000)},
		HasReserves: true, HasPrice: true, Price: decimal.NewFromInt(4),
	})
	processor.pools.set(100, "0xpool-b-c", pool{
		Tokens: [2]string{tokenC, tokenB}, Reserves: [2]decimal.Decimal{decimal.NewFromInt(1000), decimal.NewFromInt(4000)},
		HasReserves: true, HasPrice: true, Price: decimal.NewFromInt(4),
	})
	processor.tokenPools[tokenB] = []string{"0xpool-a-b"}
	processor.tokenPools[tokenC] = []string{"0xpool-b-c"}
	processor.currentHeight = 101
	direct, ok := processor.bestQuote(101, tokenB)
	if !ok || direct.ExpiresAfter != 110 {
		t.Fatalf("direct bestQuote() = %+v, %t, want expiry 110", direct, ok)
	}
	output := NewBlockOutput(testBlock(102, 12))
	rows := processor.reprice(102, output, map[string]struct{}{tokenB: {}, tokenC: {}})
	if len(rows) != 2 {
		t.Fatalf("reprice rows = %+v, want two hops", rows)
	}
	for _, row := range rows {
		if row.ExpiresAfter != 110 {
			t.Fatalf("derived price %s expiry = %d, want 110", row.Token, row.ExpiresAfter)
		}
	}
	processor.currentHeight = 110
	if _, ok := processor.priceOf(tokenC); !ok {
		t.Fatal("price expired on its last valid height")
	}
	processor.currentHeight = 111
	if _, ok := processor.priceOf(tokenC); ok {
		t.Fatal("price survived past ExpiresAfter")
	}
}

func TestPastPricesPreserveCounterpartExpiry(t *testing.T) {
	processor := newTestProcessor(t)
	processor.decimals.set(1, meme, 18)
	processor.decimals.set(1, usdc, 6)
	ready := []readyTrade{{
		held: lateTrade{Height: 100, Time: startTime, Prices: map[string]decimal.Decimal{}},
		source: swap(clPool,
			leg{meme, "-1000000000000000000", "1000000000000000000000", 18},
			leg{usdc, "2000000", "3000000000000", 6},
		),
	}}
	series := map[string][]model.PricePoint{usdc: {{Height: 100, USD: decimal.NewFromInt(1), ExpiresAfter: 105}}}
	past := processor.pastPrices(1, ready, series, map[string]struct{}{meme: {}})
	price, ok := past.at(meme, 100)
	if !ok || price.ExpiresAfter != 105 {
		t.Fatalf("past price = %+v, %t, want expiry 105", price, ok)
	}
	if len(past.prices) != 1 || past.prices[0].ExpiresAfter != 105 {
		t.Fatalf("published past prices = %+v, want expiry 105", past.prices)
	}
}

func TestRevertClearsPublishLossAndRestoresValidPrice(t *testing.T) {
	processor := newTestProcessor(t)
	price, liquidity := clSqrtAt(-269400), "1000000000000000000"
	seeder := &scriptSeeder{read: SeedRead{
		PoolID: clPool, Protocol: protocolUniswapV3, Fee: 3000, Tokens: [2]string{meme, usdc},
		Height: 100, Hash: "0xhash", SqrtPriceX96: price,
		Ticks: map[int32]string{-270000: liquidity, -268800: "-" + liquidity}, Calls: 1,
	}}
	useLiquidity(t, processor, LiquidityConfig{Mode: LiquidityActive, CutoverHeight: 100, Seeder: seeder, Chain: "eth"})
	processor.enqueueRead(100, clPool, protocolUniswapV3, "touched")
	block := testBlock(100, 0)
	block.Assets = []*streamv1.AssetFact{assetFact(meme, recognized, 18), assetFact(usdc, recognized, 6)}
	if _, err := processor.Apply(context.Background(), block); err != nil {
		t.Fatalf("Apply(100) error = %v", err)
	}
	if _, ok := processor.priceOf(meme); !ok {
		t.Fatal("seeded pool did not price MEME")
	}
	processor.currentHeight = 105
	processor.dropPoolPrices(105, clPool)
	if _, lost := processor.publishLoss[meme]; !lost {
		t.Fatal("test did not create a pending publish loss")
	}
	if err := processor.Revert(context.Background(), 104); err != nil {
		t.Fatalf("Revert(104) error = %v", err)
	}
	if len(processor.publishLoss) != 0 {
		t.Fatalf("publishLoss survived revert: %v", processor.publishLoss)
	}
	if _, ok := processor.priceOf(meme); !ok {
		t.Fatal("revert did not restore the older valid price")
	}
	replacement := testBlock(105, 12, swap("0xpool-meme-usdc",
		leg{meme, "-1000000000000000000", "1000000000000000000000", 18},
		leg{usdc, "2000000", "3000000000000", 6},
	))
	output, err := processor.Apply(context.Background(), replacement)
	if err != nil {
		t.Fatalf("Apply(105B) error = %v", err)
	}
	assertNoUnknownPrice(t, output)
}

func countUnknownForToken(output model.BlockOutput, token string) int {
	count := 0
	for _, price := range output.Prices {
		if price.Token == token && price.Source == model.PriceSourceUnknown {
			count++
		}
	}
	return count
}

func TestRestoreInvalidationSurvivesCrashAndReplacementBlock(t *testing.T) {
	ctx := context.Background()
	memory := NewMemory()
	writer := newTestProcessor(t)
	price, liquidity := clSqrtAt(-269400), "1000000000000000000"
	block := testBlock(100, 0, clSwap(clPool, price, liquidity, "-269400"))
	block.TickSnapshots = []*streamv1.PoolTickSnapshot{
		clSnapshot(99, price, 3000, map[int32]string{-270000: liquidity, -268800: "-" + liquidity}),
	}
	if _, err := writer.Apply(ctx, block); err != nil {
		t.Fatalf("Apply(100) error = %v", err)
	}
	delta, err := writer.TakeDelta()
	if err != nil {
		t.Fatalf("TakeDelta() error = %v", err)
	}
	if commitErr := memory.Commit(ctx, chainsync.Checkpoint{ChainID: 1, Height: 100, Hash: "0x100"}, delta); commitErr != nil {
		t.Fatalf("Commit(100) error = %v", commitErr)
	}
	if commitErr := memory.Commit(ctx, chainsync.Checkpoint{ChainID: 1, Height: 104, Hash: "0x104"}, StateDelta{}); commitErr != nil {
		t.Fatalf("Commit(104) error = %v", commitErr)
	}
	newHandler := func(processor *Processor) *processorHandler {
		useLiquidity(t, processor, LiquidityConfig{Mode: LiquidityActive, CutoverHeight: 104, Chain: "eth"})
		handler, handlerErr := NewHandler(HandlerOptions{ChainID: 1, Processor: processor, Output: memory, State: memory})
		if handlerErr != nil {
			t.Fatalf("NewHandler() error = %v", handlerErr)
		}
		return handler.(*processorHandler)
	}
	first := newHandler(newTestProcessor(t))
	if _, _, restoreErr := first.Restore(ctx, 1); restoreErr != nil {
		t.Fatalf("Restore() before crash error = %v", restoreErr)
	}
	state, ok, err := memory.LoadState(ctx, 1)
	if err != nil || !ok {
		t.Fatalf("LoadState() = %t, %v", ok, err)
	}
	committed := false
	for _, entry := range state.Entries {
		if entry.Kind == model.StateKindPendingPriceInvalidations && entry.Key == meme && entry.Value != nil {
			committed = true
		}
	}
	if !committed {
		t.Fatal("AfterRestore did not commit the pending invalidation")
	}

	restarted := newTestProcessor(t)
	handler := newHandler(restarted)
	if _, _, restoreErr := handler.Restore(ctx, 1); restoreErr != nil {
		t.Fatalf("Restore() after crash error = %v", restoreErr)
	}
	block105 := testBlock(105, 12)
	block105.BlockHash = "0xa105"
	output, err := restarted.Apply(ctx, block105)
	if err != nil {
		t.Fatalf("Apply(105) error = %v", err)
	}
	if got := countUnknownForToken(output, meme); got != 1 {
		t.Fatalf("block 105 invalidations = %d, want 1; prices = %+v", got, output.Prices)
	}
	if revertErr := restarted.Revert(ctx, 104); revertErr != nil {
		t.Fatalf("Revert(104) error = %v", revertErr)
	}
	if _, ok := restarted.invalidations.get(meme); !ok {
		t.Fatal("revert did not restore the committed invalidation")
	}
	replacement := testBlock(105, 12)
	replacement.BlockHash = "0xb105"
	output, err = restarted.Apply(ctx, replacement)
	if err != nil {
		t.Fatalf("Apply(105B) error = %v", err)
	}
	if got := countUnknownForToken(output, meme); got != 1 {
		t.Fatalf("replacement block invalidations = %d, want 1; prices = %+v", got, output.Prices)
	}
}

func TestLateDecimalsWakeSeededPoolAcrossRestore(t *testing.T) {
	ctx := context.Background()
	memory := NewMemory()
	writer := newTestProcessor(t)
	price, liquidity := clSqrtAt(-269400), "1000000000000000000"
	seeder := &scriptSeeder{read: SeedRead{
		PoolID: clPool, Protocol: protocolUniswapV3, Fee: 3000, Tokens: [2]string{meme, usdc},
		Height: 100, Hash: "0xhash", SqrtPriceX96: price,
		Ticks: map[int32]string{-270000: liquidity, -268800: "-" + liquidity}, Calls: 1,
	}}
	useLiquidity(t, writer, LiquidityConfig{Mode: LiquidityActive, CutoverHeight: 100, Seeder: seeder, Chain: "eth"})
	writer.enqueueRead(100, clPool, protocolUniswapV3, "touched")
	block := testBlock(100, 0)
	block.Assets = []*streamv1.AssetFact{assetFact(usdc, recognized, 6)}
	if _, err := writer.Apply(ctx, block); err != nil {
		t.Fatalf("Apply(100) error = %v", err)
	}
	delta, err := writer.TakeDelta()
	if err != nil {
		t.Fatalf("TakeDelta() error = %v", err)
	}
	if commitErr := memory.Commit(ctx, chainsync.Checkpoint{ChainID: 1, Height: 100, Hash: "0xhash"}, delta); commitErr != nil {
		t.Fatalf("Commit() error = %v", commitErr)
	}
	reader := newTestProcessor(t)
	useLiquidity(t, reader, LiquidityConfig{Mode: LiquidityActive, CutoverHeight: 100, Chain: "eth"})
	handler, err := NewHandler(HandlerOptions{ChainID: 1, Processor: reader, Output: memory, State: memory})
	if err != nil {
		t.Fatalf("NewHandler() error = %v", err)
	}
	if _, _, restoreErr := handler.Restore(ctx, 1); restoreErr != nil {
		t.Fatalf("Restore() error = %v", restoreErr)
	}
	if _, ok := reader.priceOf(meme); ok {
		t.Fatal("MEME had a price before its decimals arrived")
	}
	woke := testBlock(101, 12)
	woke.Assets = []*streamv1.AssetFact{assetFact(meme, recognized, 18)}
	output, err := reader.Apply(ctx, woke)
	if err != nil {
		t.Fatalf("Apply(101) error = %v", err)
	}
	found := false
	for _, row := range output.Prices {
		if row.Token == meme && row.Source == model.PriceSourceGraph && row.PriceUSD.IsPositive() {
			found = true
		}
	}
	if !found {
		t.Fatalf("late decimals did not wake restored CLAMM pool: %+v", output.Prices)
	}
}

func TestOffModeDrainsCommittedInvalidationsOnceWithoutNewState(t *testing.T) {
	ctx := context.Background()
	memory := NewMemory()
	writer := newTestProcessor(t)
	writer.invalidations.set(104, meme, pendingInvalidation{Height: 104})
	delta, err := writer.TakeDelta()
	if err != nil {
		t.Fatalf("TakeDelta() error = %v", err)
	}
	if commitErr := memory.Commit(ctx, chainsync.Checkpoint{ChainID: 1, Height: 104, Hash: "0x104"}, delta); commitErr != nil {
		t.Fatalf("Commit() error = %v", commitErr)
	}
	reader := newTestProcessor(t)
	useLiquidity(t, reader, LiquidityConfig{
		Mode: LiquidityOff, Ranges: []HeightRange{{Protocol: protocolUniswapV3, From: 100}}, Chain: "eth",
	})
	state, ok, err := memory.LoadState(ctx, 1)
	if err != nil || !ok {
		t.Fatalf("LoadState() = %t, %v", ok, err)
	}
	if restoreErr := reader.Restore(state); restoreErr != nil {
		t.Fatalf("Restore() error = %v", restoreErr)
	}
	output, err := reader.Apply(ctx, testBlock(105, 12))
	if err != nil {
		t.Fatalf("Apply(105) error = %v", err)
	}
	if got := countUnknownForToken(output, meme); got != 1 {
		t.Fatalf("committed invalidation emitted %d times, want 1", got)
	}
	delta, err = reader.TakeDelta()
	if err != nil {
		t.Fatalf("TakeDelta() error = %v", err)
	}
	for _, entry := range delta.Entries {
		if entry.Kind == model.StateKindPendingPriceInvalidations && entry.Value != nil {
			t.Fatalf("off mode persisted a new invalidation: %+v", entry)
		}
	}
	output, err = reader.Apply(ctx, testBlock(106, 24))
	if err != nil {
		t.Fatalf("Apply(106) error = %v", err)
	}
	if got := countUnknownForToken(output, meme); got != 0 {
		t.Fatalf("committed invalidation was emitted again on block 106")
	}
	assertNoInvalidationState(t, reader)
}

func TestLiquidityRollbackAndSecondActiveRange(t *testing.T) {
	ctx := context.Background()
	store := NewMemory()
	const liquidity = "1000000000000000000"
	sqrt := clSqrtAt(-269400)
	ticks := map[int32]string{-270000: liquidity, -268800: "-" + liquidity}
	seeder := &scriptSeeder{read: SeedRead{
		PoolID: clPool, Protocol: protocolUniswapV3, Tokens: [2]string{meme, usdc}, Fee: 3000,
		Height: 105, Hash: "0xhash", SqrtPriceX96: sqrt, Ticks: ticks, Calls: 4,
	}}
	config := LiquidityConfig{
		Mode: LiquidityActive, Chain: "eth", Seeder: seeder,
		Ranges: []HeightRange{
			{Protocol: protocolUniswapV3, From: 100, To: 110},
			{Protocol: protocolUniswapV3, From: 120},
		},
	}
	restart := func(config LiquidityConfig, wantHeight int64) (*Processor, chainsync.Handler) {
		t.Helper()
		processor := newTestProcessor(t)
		useLiquidity(t, processor, config)
		handler, err := NewHandler(HandlerOptions{ChainID: handlerChainID, Processor: processor, Output: store, State: store})
		if err != nil {
			t.Fatalf("NewHandler() error = %v", err)
		}
		checkpoint, ok, err := handler.Restore(ctx, handlerChainID)
		if err != nil || !ok || checkpoint.Height != wantHeight {
			t.Fatalf("Restore() = %+v, %t, %v, want height %d", checkpoint, ok, err, wantHeight)
		}
		return processor, handler
	}
	commit := func(handler chainsync.Handler, block *streamv1.BlockEvent) {
		t.Helper()
		if err := handler.Apply(ctx, block); err != nil {
			t.Fatalf("Apply(%d) error = %v", block.GetBlockHeight(), err)
		}
		checkpoint := chainsync.Checkpoint{
			ChainID: handlerChainID, Offset: block.GetBlockHeight() - 105, Height: block.GetBlockHeight(), Hash: block.GetBlockHash(),
		}
		if err := handler.Commit(ctx, checkpoint); err != nil {
			t.Fatalf("Commit(%d) error = %v", checkpoint.Height, err)
		}
	}
	upstreamBlock := func(height int64) *streamv1.BlockEvent {
		block := testBlock(height, 12*(height-105), clSwap(clPool, sqrt, liquidity, "-269400"))
		balances := stableSnapshot("2000000000000", "2000000000000000000000000")
		balances.SnapshotHeight = height
		block.PoolBalances = []*streamv1.PoolBalanceSnapshot{balances}
		block.BalancePoolsTouched = []*streamv1.TouchedPool{{PoolId: stablePool, Protocol: balances.GetProtocol()}}
		return block
	}
	assertUpstream := func(processor *Processor, height int64) {
		t.Helper()
		record, ok := processor.clamm.get(clPool)
		if !ok || !record.Usable() || record.SnapshotHash != "" || record.SnapshotHeight != height {
			t.Fatalf("upstream CLAMM at %d = %+v, %t", height, record, ok)
		}
		pool, ok := processor.pools.get(clPool)
		net, _ := processor.ticks.get(tickKey{clPool, -270000})
		if !ok || !pool.HasPrice || !pool.HasReserves || !pool.HasDepth || net != liquidity {
			t.Fatalf("upstream pool state at %d = %+v, tick net = %s", height, pool, net)
		}
		balance, ok := processor.balances.get(stablePool)
		if !ok || balance.SnapshotHash != "" || balance.SnapshotHeight != height || balance.Balances[0] != "2000000000000" {
			t.Fatalf("upstream Curve state at %d = %+v, %t", height, balance, ok)
		}
	}

	processor, handler := restart(config, 0)
	first := upstreamBlock(105)
	first.Assets = []*streamv1.AssetFact{assetFact(usdx, recognized, 18)}
	commit(handler, first)
	if record, ok := processor.clamm.get(clPool); !ok || !record.Usable() || record.SnapshotHash != first.GetBlockHash() || seeder.calls != 1 {
		t.Fatalf("active seed at 105 = %+v, %t, RPC calls = %d", record, ok, seeder.calls)
	}
	if quote, ok := processor.priceOf(usdx); !ok || quote.Pool != stablePool {
		t.Fatalf("Curve price before cutover = %+v, %t", quote, ok)
	}

	// Roll Curve onto the built-in reader at the committed checkpoint.
	config.Ranges = append(config.Ranges,
		HeightRange{Protocol: protocolCurveStableSwapNG, From: 105, To: 110}, HeightRange{Protocol: protocolCurveStableSwapNG, From: 120},
	)
	restart(config, 105)
	assertPendingInvalidation := func(want bool) {
		t.Helper()
		state, ok, err := store.LoadState(ctx, handlerChainID)
		if err != nil || !ok {
			t.Fatalf("LoadState() = %t, %v", ok, err)
		}
		for _, entry := range state.Entries {
			if entry.Kind == model.StateKindPendingPriceInvalidations {
				if !want || entry.Key != usdx {
					t.Fatalf("unexpected committed invalidation at %d: %+v", state.Checkpoint.Height, entry)
				}
				return
			}
		}
		if want {
			t.Fatalf("cutover did not commit the Curve price invalidation at %d", state.Checkpoint.Height)
		}
	}
	assertPendingInvalidation(true)

	rollback := config
	rollback.Mode = LiquidityOff
	processor, handler = restart(rollback, 105)
	for height := int64(106); height < 120; height++ {
		if height == 111 {
			processor, handler = restart(config, 110)
		}
		block := upstreamBlock(height)
		block.TickSnapshots = []*streamv1.PoolTickSnapshot{clSnapshot(height, sqrt, 3000, ticks)}
		commit(handler, block)
		assertUpstream(processor, height)
		if seeder.calls != 1 {
			t.Fatalf("RPC calls at %d = %d, want only the original seed", height, seeder.calls)
		}
		if height == 106 {
			assertPendingInvalidation(false)
			prices := store.Blocks(handlerChainID)[1].Prices
			if quote := priceMap(prices)[usdx]; quote.Source != model.PriceSourceGraph || !quote.PriceUSD.Equal(decimal.NewFromInt(1)) {
				t.Fatalf("block 106 did not restore the Curve quote: %+v", prices)
			}
			if countUnknownForToken(model.BlockOutput{Prices: prices}, usdx) != 0 {
				t.Fatalf("block 106 emitted an invalidation alongside the recovered quote: %+v", prices)
			}
		}
	}

	seeder.err = errors.New("RPC unavailable during second cutover")
	commit(handler, testBlock(120, 12*(120-105)))
	if record, ok := processor.clamm.get(clPool); !ok || !record.Stale || record.SnapshotHeight != 119 {
		t.Fatalf("second-range CLAMM = %+v, %t, want isolated block 119 snapshot", record, ok)
	}
	if pool, _ := processor.pools.get(clPool); pool.HasReserves || pool.HasDepth {
		t.Fatalf("second-range CLAMM retained old depth: %+v", pool)
	}
	if _, ok := processor.balances.get(stablePool); ok {
		t.Fatal("second-range Curve retained its hashless snapshot")
	}
	if read, ok := processor.pending.get(clPool); !ok || read.EnqueuedHeight != 120 || read.Attempts == 0 {
		t.Fatalf("second-range CLAMM pending read = %+v, %t", read, ok)
	}
	if _, ok := processor.pending.get(stablePool); !ok || seeder.calls != 3 {
		t.Fatalf("second-range reads: Curve queued = %t, total RPC calls = %d", ok, seeder.calls)
	}
	for _, token := range []string{meme, usdx} {
		if quote, ok := processor.priceOf(token); ok {
			t.Fatalf("second-range %s retained its legacy quote: %+v", token, quote)
		}
	}
	assertPendingInvalidation(false)
}

func TestBalancePoolExpiryAndBackfillRejection(t *testing.T) {
	ctx := context.Background()
	const (
		curvePool = "0xcurve-derived-expiry"
		v2Pool    = "0xv2-ba"
		tokenA    = "0xaaaa000000000000000000000000000000000001"
		tokenB    = "0xbbbb000000000000000000000000000000000002"
	)
	processor := newTestProcessor(t)
	processor.options.LateTradeBlocks = 100
	processor.options.LateTradesPerToken = 10
	useLiquidity(t, processor, LiquidityConfig{
		Mode: LiquidityActive, Ranges: []HeightRange{{Protocol: protocolCurve, From: 100}}, MaxSnapshotAge: 10, Chain: "eth",
	})

	// Block 90: Curve derived snapshot gives tokenA ExpiresAfter = 90 + 10 = 100.
	block90 := testBlock(90, 0)
	block90.Assets = []*streamv1.AssetFact{
		{Address: tokenA, Recognition: recognized, MetadataJson: []byte(`{"Decimals":18}`)},
	}
	block90.PoolBalances = []*streamv1.PoolBalanceSnapshot{{
		PoolId: curvePool, Protocol: protocolCurve, SnapshotHeight: 90,
		Tokens:   []string{tokenA, usdc},
		Balances: []string{"10000000000000000000000", "10000000000"},
		Curve:    model.CurveStable, Amp: "100", AmpPrecision: "1", Rates: []string{"1000000000000000000", "1000000000000000000"},
		Derived: []*streamv1.DerivedToken{{
			Token: tokenA, Underlyings: []string{usdc}, Rate: "2000000000000000000",
		}},
	}}
	out90, err := processor.Apply(ctx, block90)
	if err != nil {
		t.Fatalf("Apply(90) error = %v", err)
	}
	var got90 *model.TokenPrice
	for i := range out90.Prices {
		if out90.Prices[i].Token == tokenA {
			got90 = &out90.Prices[i]
		}
	}
	if got90 == nil || got90.ExpiresAfter != 100 {
		t.Fatalf("block 90 tokenA price = %+v, want ExpiresAfter=100", got90)
	}
	// Give the snapshot a canonical read hash so crossing into the active
	// range leaves this record available for the expiry path.
	record, _ := processor.balances.get(curvePool)
	record.SnapshotHash = block90.BlockHash
	processor.balances.set(90, curvePool, record)

	// Block 101: tokenA expires (101 > 100); V2(B/A) trade waits for tokenB decimals.
	block101 := testBlock(101, 12, &streamv1.Trade{
		TransactionHash: "0xtx101", LogIndex: 1, Protocol: "uniswap_v2", PoolId: v2Pool,
		Action: streamv1.TradeAction_TRADE_ACTION_SWAP,
		Amounts: []*streamv1.Amount{
			{Asset: tokenB, Raw: "-1000000", DecimalsKnown: false},
			{Asset: tokenA, Raw: "2000000000000000000", Decimals: 18, DecimalsKnown: true},
		},
		PoolState: &streamv1.PoolState{ReservesAfter: []string{"1000000000000", "2000000000000000000000"}},
	})
	out101, err := processor.Apply(ctx, block101)
	if err != nil {
		t.Fatalf("Apply(101) error = %v", err)
	}
	if countUnknownForToken(out101, tokenA) != 1 {
		t.Fatalf("block 101 did not emit PriceSourceUnknown for expired tokenA: %+v", out101.Prices)
	}
	if _, ok := processor.priceOf(tokenA); ok {
		t.Fatal("expired tokenA still returned by priceOf at block 101")
	}
	if _, ok := processor.balances.get(curvePool); !ok {
		t.Fatal("expiry removed the balance snapshot")
	}

	// Block 105: tokenB learns decimals -> backfill/replay of block 101 must NOT price tokenB from expired tokenA.
	block105 := testBlock(105, 60)
	block105.Assets = []*streamv1.AssetFact{
		{Address: tokenB, Recognition: recognized, MetadataJson: []byte(`{"Decimals":6}`)},
	}
	out105, err := processor.Apply(ctx, block105)
	if err != nil {
		t.Fatalf("Apply(105) error = %v", err)
	}
	for _, p := range out105.Prices {
		if p.Token == tokenB && p.Source == model.PriceSourceGraph {
			t.Fatalf("tokenB was priced from expired tokenA during backfill: %+v", p)
		}
	}
}

func TestBackfillDerivedPriceInheritsExpiresAfter(t *testing.T) {
	ctx := context.Background()
	const (
		curvePool = "0xcurve-exp-99"
		v2Pool    = "0xv2-xa"
		tokenA    = "0xaaaa000000000000000000000000000000000003"
		tokenX    = "0xxxx0000000000000000000000000000000000004"
	)
	processor := newTestProcessor(t)
	processor.options.LateTradeBlocks = 100
	processor.options.LateTradesPerToken = 10
	useLiquidity(t, processor, LiquidityConfig{
		Mode: LiquidityOff, MaxSnapshotAge: 10, Chain: "eth",
	})

	// Block 90: tokenA gets ExpiresAfter = 100.
	b90 := testBlock(90, 0)
	b90.Assets = []*streamv1.AssetFact{
		{Address: tokenA, Recognition: recognized, MetadataJson: []byte(`{"Decimals":18}`)},
	}
	b90.PoolBalances = []*streamv1.PoolBalanceSnapshot{{
		PoolId: curvePool, Protocol: protocolCurve, SnapshotHeight: 90,
		Tokens: []string{tokenA, usdc}, Balances: []string{"10000000000000000000000", "10000000000"},
		Curve: model.CurveStable, Amp: "100", AmpPrecision: "1", Rates: []string{"1000000000000000000", "1000000000000000000"},
		Derived: []*streamv1.DerivedToken{{Token: tokenA, Underlyings: []string{usdc}, Rate: "1000000000000000000"}},
	}}
	if _, err := processor.Apply(ctx, b90); err != nil {
		t.Fatalf("Apply(90) error = %v", err)
	}

	// Block 99 (before expiry 100): X/A trade is held waiting on X decimals.
	b99 := testBlock(99, 10, &streamv1.Trade{
		TransactionHash: "0xtx99", LogIndex: 1, Protocol: "uniswap_v2", PoolId: v2Pool,
		Action: streamv1.TradeAction_TRADE_ACTION_SWAP,
		Amounts: []*streamv1.Amount{
			{Asset: tokenX, Raw: "-1000000000000000000", DecimalsKnown: false},
			{Asset: tokenA, Raw: "2000000000000000000", Decimals: 18, DecimalsKnown: true},
		},
		PoolState: &streamv1.PoolState{ReservesAfter: []string{"1000000000000000000000", "20000000000000000000000"}},
	})
	if _, err := processor.Apply(ctx, b99); err != nil {
		t.Fatalf("Apply(99) error = %v", err)
	}

	// Block 105: X gets decimals -> block 99 X valuation is computed, AND inherits ExpiresAfter=100!
	b105 := testBlock(105, 60)
	b105.Assets = []*streamv1.AssetFact{
		{Address: tokenX, Recognition: recognized, MetadataJson: []byte(`{"Decimals":18}`)},
	}
	out105, err := processor.Apply(ctx, b105)
	if err != nil {
		t.Fatalf("Apply(105) error = %v", err)
	}
	var got99 *model.TokenPrice
	for i := range out105.Prices {
		if out105.Prices[i].Token == tokenX && out105.Prices[i].BlockHeight == 99 {
			got99 = &out105.Prices[i]
		}
	}
	if got99 == nil || !got99.PriceUSD.IsPositive() {
		t.Fatalf("block 99 backfilled X price missing or non-positive: %+v", out105.Prices)
	}
	if got99.ExpiresAfter != 100 {
		t.Fatalf("block 99 X price ExpiresAfter = %d, want 100", got99.ExpiresAfter)
	}
	if model.PriceCurrent(got99.Source, got99.ExpiresAfter, 105) {
		t.Fatal("expired historical X price was considered current at height 105")
	}
}

func TestCurveCryptoLadderExpiryPropagation(t *testing.T) {
	ctx := context.Background()
	const (
		cryptoPool = "0xcurve-crypto"
		tokenC     = "0xcccc000000000000000000000000000000000005"
	)
	processor := newTestProcessor(t)
	useLiquidity(t, processor, LiquidityConfig{
		Mode: LiquidityActive, Ranges: []HeightRange{{Protocol: protocolCurveTwoCryptoNG, From: 100}}, MaxSnapshotAge: 50, MaxLadderAge: 10, Chain: "eth",
	})

	// Block 90: snapshot + ladder at 90 (ladder expires at 100).
	b90 := testBlock(90, 0)
	b90.Assets = []*streamv1.AssetFact{
		{Address: tokenC, Recognition: recognized, MetadataJson: []byte(`{"Decimals":18}`)},
		{Address: usdc, Recognition: recognized, MetadataJson: []byte(`{"Decimals":6}`)},
	}
	b90.PoolBalances = []*streamv1.PoolBalanceSnapshot{{
		PoolId: cryptoPool, Protocol: protocolCurveTwoCryptoNG, SnapshotHeight: 90,
		Tokens: []string{tokenC, usdc}, Balances: []string{"1000000000000000000000", "5000000000"},
		Curve: model.CurveCrypto, Fee: "400000000000000",
		Ladders: []*streamv1.QuoteLadder{{
			TokenIn: 0, TokenOut: 1,
			Amounts: []string{"1000000000000000000", "10000000000000000000"},
			Quotes:  []string{"2000000", "19900000"},
		}},
	}}
	out90, err := processor.Apply(ctx, b90)
	if err != nil {
		t.Fatalf("Apply(90) error = %v", err)
	}
	var got90 *model.TokenPrice
	for i := range out90.Prices {
		if out90.Prices[i].Token == tokenC {
			got90 = &out90.Prices[i]
		}
	}
	if got90 == nil || got90.ExpiresAfter != 100 {
		t.Fatalf("block 90 crypto price = %+v, want ExpiresAfter=100", got90)
	}

	// Block 98: balance snapshot refreshes WITHOUT ladders -> LadderHeight stays 90, still expires at min(148, 100) = 100.
	b98 := testBlock(98, 20)
	b98.PoolBalances = []*streamv1.PoolBalanceSnapshot{{
		PoolId: cryptoPool, Protocol: protocolCurveTwoCryptoNG, SnapshotHeight: 98,
		Tokens: []string{tokenC, usdc}, Balances: []string{"1000000000000000000000", "5000000000"},
		Curve: model.CurveCrypto, Fee: "400000000000000",
	}}
	if _, applyErr := processor.Apply(ctx, b98); applyErr != nil {
		t.Fatalf("Apply(98) error = %v", applyErr)
	}
	record, _ := processor.balances.get(cryptoPool)
	record.SnapshotHash = b98.BlockHash
	processor.balances.set(98, cryptoPool, record)

	// Block 101: ladder expired (101 > 100) -> tokenC price revoked and emitted as unknown.
	out101, err := processor.Apply(ctx, testBlock(101, 30))
	if err != nil {
		t.Fatalf("Apply(101) error = %v", err)
	}
	if countUnknownForToken(out101, tokenC) != 1 {
		t.Fatalf("block 101 did not emit PriceSourceUnknown for ladder-expired tokenC: %+v", out101.Prices)
	}
	if snapshot, ok := processor.balances.get(cryptoPool); !ok || snapshot.SnapshotHeight != 98 || snapshot.LadderHeight != 90 {
		t.Fatalf("ladder expiry removed the refreshed balance snapshot: %+v", snapshot)
	}
}

type stubBalanceSeeder struct {
	reads []PoolSeed
	fn    func(pool PoolSeed) (SeedRead, error)
}

func (s *stubBalanceSeeder) Read(_ context.Context, pool PoolSeed, _ int) (SeedRead, error) {
	s.reads = append(s.reads, pool)
	return s.fn(pool)
}

type stubHintStore struct {
	hints map[string]PoolHint
}

func (s *stubHintStore) LookupPoolHint(_ context.Context, _ uint64, poolID string) (PoolHint, bool, error) {
	h, ok := s.hints[poolID]
	return h, ok, nil
}

func TestBalancePoolsTouchedSeedsCurveWithoutTradesOrPools(t *testing.T) {
	ctx := context.Background()
	const (
		curvePool = "0xcurve-touched-only"
		tokenD    = "0xdddd000000000000000000000000000000000006"
	)
	seeder := &stubBalanceSeeder{
		fn: func(pool PoolSeed) (SeedRead, error) {
			return SeedRead{
				Kind: seedKindBalance, PoolID: pool.PoolID, Protocol: protocolCurve,
				Height: 100, Hash: "0xhash",
				Meta: &model.PoolMeta{
					Protocol: protocolCurve, PoolAddress: pool.PoolID,
					Tokens: []string{tokenD, usdc}, SnapshotHeight: 100, SnapshotHash: "0xhash",
				},
				Balance: &model.BalancePool{
					Protocol: protocolCurve, PoolAddress: pool.PoolID,
					SnapshotHeight: 100, SnapshotHash: "0xhash",
					Tokens: []string{tokenD, usdc}, Balances: []string{"10000000000000000000000", "10000000000"},
					Curve: model.CurveStable, Amp: "100", AmpPrecision: "1",
					Rates: []string{"1000000000000000000", "1000000000000000000000000000000"},
				},
			}, nil
		},
	}
	processor := newTestProcessor(t)
	useLiquidity(t, processor, LiquidityConfig{
		Mode: LiquidityActive, Chain: "eth", Seeder: seeder,
		Ranges: []HeightRange{{Protocol: protocolCurve, From: 100}},
	})

	block := testBlock(100, 0)
	block.Assets = []*streamv1.AssetFact{
		{Address: tokenD, Recognition: recognized, MetadataJson: []byte(`{"Decimals":18}`)},
		{Address: usdc, Recognition: recognized, MetadataJson: []byte(`{"Decimals":6}`)},
	}
	block.BalancePoolsTouched = []*streamv1.TouchedPool{{PoolId: curvePool, Protocol: protocolCurve}}

	out, err := processor.Apply(ctx, block)
	if err != nil {
		t.Fatalf("Apply(100) error = %v", err)
	}
	if len(seeder.reads) != 1 || seeder.reads[0].PoolID != curvePool {
		t.Fatalf("seeder reads = %+v, want 1 read for %s", seeder.reads, curvePool)
	}
	meta, ok := processor.poolMeta.get(curvePool)
	if !ok || meta.SnapshotHash != "0xhash" {
		t.Fatalf("poolMeta = %+v (%t), want SnapshotHash=0xhash", meta, ok)
	}
	bal, ok := processor.balances.get(curvePool)
	if !ok || bal.SnapshotHash != "0xhash" {
		t.Fatalf("balance = %+v (%t), want SnapshotHash=0xhash", bal, ok)
	}
	if processor.hasPending(curvePool) {
		t.Fatal("pending_reads was not cleared after canonical balance install")
	}
	var priced bool
	for _, p := range out.Prices {
		if p.Token == tokenD && p.PriceUSD.IsPositive() {
			priced = true
		}
	}
	if !priced {
		t.Fatalf("tokenD was not priced from seeded Curve pool: %+v", out.Prices)
	}
}

func TestOrphanRegistryPoolHintDoesNotLeakPoolMetaOnFutureRevert(t *testing.T) {
	ctx := context.Background()
	const (
		curvePool = "0xcurve-orphan-hint"
		tokenE    = "0xeeee000000000000000000000000000000000007"
	)
	hints := &stubHintStore{
		hints: map[string]PoolHint{
			curvePool: {
				PoolID: curvePool, Protocol: protocolCurve, DexAddress: "0xorphan-reg",
				Metadata: []byte(`{"UnderlyingTokens":["0xorphan"]}`),
			},
		},
	}
	seeder := &stubBalanceSeeder{
		fn: func(pool PoolSeed) (SeedRead, error) {
			if pool.Hint == nil {
				t.Fatal("expected registry_pools hint to be passed to seeder")
			}
			// Node is ahead on orphan fork A103.
			return SeedRead{
				Kind: seedKindBalance, PoolID: pool.PoolID, Protocol: protocolCurve,
				Height: 103, Hash: "0xa103",
				Meta: &model.PoolMeta{
					Protocol: protocolCurve, PoolAddress: pool.PoolID,
					Tokens: []string{tokenE, usdc}, SnapshotHeight: 103, SnapshotHash: "0xa103",
				},
				Balance: &model.BalancePool{
					Protocol: protocolCurve, PoolAddress: pool.PoolID,
					SnapshotHeight: 103, SnapshotHash: "0xa103",
					Tokens: []string{tokenE, usdc}, Balances: []string{"1000", "1000"},
					Curve: model.CurveStable,
				},
			}, nil
		},
	}
	processor := newTestProcessor(t)
	useLiquidity(t, processor, LiquidityConfig{
		Mode: LiquidityActive, Chain: "eth", ChainID: 1, Seeder: seeder, PoolHints: hints,
		Ranges: []HeightRange{{Protocol: protocolCurve, From: 100}},
	})

	block100 := testBlock(100, 0)
	block100.BalancePoolsTouched = []*streamv1.TouchedPool{{PoolId: curvePool, Protocol: protocolCurve}}
	if _, err := processor.Apply(ctx, block100); err != nil {
		t.Fatalf("Apply(100) error = %v", err)
	}
	if _, ok := processor.poolMeta.get(curvePool); ok {
		t.Fatal("future/hint poolMeta leaked into height 100")
	}
	if _, ok := processor.balances.get(curvePool); ok {
		t.Fatal("future balance leaked into height 100")
	}
	if len(processor.pendingFuture[103]) != 1 {
		t.Fatalf("pendingFuture[103] = %d, want 1", len(processor.pendingFuture[103]))
	}
	if err := processor.Revert(ctx, 99); err != nil {
		t.Fatalf("Revert(99) error = %v", err)
	}
	if _, ok := processor.poolMeta.get(curvePool); ok {
		t.Fatal("orphan poolMeta remained after Revert")
	}
	if len(processor.pendingFuture) != 0 {
		t.Fatalf("pendingFuture not cleared on Revert: %+v", processor.pendingFuture)
	}
}

func TestMultiProtocolCLAMMAndBalanceCutoverIsolation(t *testing.T) {
	ctx := context.Background()
	const (
		v4Pool       = "0x00000000000000000000000000000000000000000000000000000000000000v4"
		balancerPool = "0xbalancer-legacy"
		tokenF       = "0xffff000000000000000000000000000000000008"
	)
	seeder := &stubBalanceSeeder{
		fn: func(pool PoolSeed) (SeedRead, error) {
			if pool.PoolID == v4Pool {
				return SeedRead{
					Kind: seedKindCLAMM, PoolID: v4Pool, Protocol: protocolUniswapV4,
					Fee: model.DynamicFeeFlag, Tokens: [2]string{tokenF, usdc},
					Height: 105, Hash: "0xhash", SqrtPriceX96: clSqrtAt(-269400),
					SwapDeltaHooks: true,
					Ticks:          map[int32]string{-270000: "1000", -268800: "-1000"},
				}, nil
			}
			return SeedRead{
				Kind: seedKindBalance, PoolID: balancerPool, Protocol: protocolBalancerV2,
				Height: 105, Hash: "0xhash",
				Balance: &model.BalancePool{
					Protocol: protocolBalancerV2, PoolAddress: balancerPool,
					SnapshotHeight: 105, SnapshotHash: "0xhash",
					Tokens: []string{tokenF, usdc}, Balances: []string{"1000000000000000000000", "2000000000"},
					Curve: model.CurveWeighted, Weights: []string{"500000000000000000", "500000000000000000"},
				},
			}, nil
		},
	}
	processor := newTestProcessor(t)
	useLiquidity(t, processor, LiquidityConfig{
		Mode: LiquidityActive, Chain: "eth", Seeder: seeder,
		Ranges: []HeightRange{
			{Protocol: protocolUniswapV4, From: 105},
			{Protocol: protocolBalancerV2, From: 105},
		},
	})

	// Block 104 (pre-cutover): legacy hashless Balancer V2 snapshot prices tokenF.
	b104 := testBlock(104, 0)
	b104.Assets = []*streamv1.AssetFact{
		{Address: tokenF, Recognition: recognized, MetadataJson: []byte(`{"Decimals":18}`)},
		{Address: usdc, Recognition: recognized, MetadataJson: []byte(`{"Decimals":6}`)},
	}
	b104.PoolBalances = []*streamv1.PoolBalanceSnapshot{{
		PoolId: balancerPool, Protocol: protocolBalancerV2, SnapshotHeight: 104,
		Tokens: []string{tokenF, usdc}, Balances: []string{"1000000000000000000000", "2000000000"},
		Curve: model.CurveWeighted, Weights: []string{"500000000000000000", "500000000000000000"},
	}}
	if _, err := processor.Apply(ctx, b104); err != nil {
		t.Fatalf("Apply(104) error = %v", err)
	}

	// Block 105 (cutover): hashless Balancer V2 is isolated + re-seeded with SnapshotHash,
	// and Uniswap V4 SwapDeltaHooks is propagated.
	b105 := testBlock(105, 12, &streamv1.Trade{
		TransactionHash: "0xtxv4", LogIndex: 1, Protocol: protocolUniswapV4, PoolId: v4Pool,
		Action: streamv1.TradeAction_TRADE_ACTION_SWAP,
	})
	if _, err := processor.Apply(ctx, b105); err != nil {
		t.Fatalf("Apply(105) error = %v", err)
	}
	v4Rec, ok := processor.clamm.get(v4Pool)
	if !ok || !v4Rec.SwapDeltaHooks || v4Rec.Usable() {
		t.Fatalf("v4 record = %+v (%t), want SwapDeltaHooks=true and Usable=false", v4Rec, ok)
	}
	balRec, ok := processor.balances.get(balancerPool)
	if !ok || balRec.SnapshotHash != "0xhash" {
		t.Fatalf("balancer record = %+v (%t), want re-seeded SnapshotHash=0xhash", balRec, ok)
	}
}
