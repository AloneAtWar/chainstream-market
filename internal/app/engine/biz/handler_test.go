package biz

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"

	"github.com/AloneAtWar/chainstream-market/internal/pkg/chainsync"
	"github.com/AloneAtWar/chainstream-market/internal/pkg/model"
	"github.com/AloneAtWar/chainstream-market/internal/pkg/source"
	streamv1 "github.com/AloneAtWar/chainstream-market/proto/stream/v1"
	"github.com/shopspring/decimal"
	"google.golang.org/protobuf/proto"
)

const handlerChainID = 1

// HeaderProcessor emits only block headers.
type HeaderProcessor struct{}

func (HeaderProcessor) Apply(_ context.Context, block *streamv1.BlockEvent) (model.BlockOutput, error) {
	return NewBlockOutput(block), nil
}

func (HeaderProcessor) Revert(context.Context, int64) error { return nil }

var _ BlockProcessor = HeaderProcessor{}

// listSource returns its messages from start, then cancels the run.
type listSource struct {
	messages []source.Message
	cancel   context.CancelFunc
	done     bool
}

func (list *listSource) Fetch(ctx context.Context) ([]source.Message, error) {
	if list.done {
		list.cancel()
		<-ctx.Done()
		return nil, ctx.Err()
	}
	list.done = true
	return list.messages, nil
}

func (*listSource) Close() {}

func headerBlock(height int64, hash, parent string) *streamv1.StreamRecord {
	return &streamv1.StreamRecord{Payload: &streamv1.StreamRecord_Block{Block: &streamv1.BlockEvent{
		ChainId: handlerChainID, Chain: "eth", BlockHeight: height, BlockHash: hash, ParentHash: parent,
		BlockTime: 1_700_000_000 + height, FinalizedHeight: 101,
	}}}
}

func headerRevert(rollbackTo int64) *streamv1.StreamRecord {
	return &streamv1.StreamRecord{Payload: &streamv1.StreamRecord_Revert{Revert: &streamv1.BlockRevert{
		ChainId: handlerChainID, Chain: "eth", RollbackTo: rollbackTo,
	}}}
}

func encodeRecords(t *testing.T, records ...*streamv1.StreamRecord) []source.Message {
	t.Helper()
	messages := make([]source.Message, len(records))
	for index, record := range records {
		value, err := proto.Marshal(record)
		if err != nil {
			t.Fatalf("Marshal() error = %v", err)
		}
		messages[index] = source.Message{Offset: int64(index), Value: value}
	}
	return messages
}

// runHandler runs the handler options describe over messages and returns
// the offset the engine opened the topic at.
func runHandler(t *testing.T, options HandlerOptions, messages []source.Message) (int64, error) {
	t.Helper()
	options.ChainID = handlerChainID
	handler, err := NewHandler(options)
	if err != nil {
		t.Fatalf("NewHandler() error = %v", err)
	}
	return runHandlerWithSource(t, handler, messages)
}

func runHandlerWithSource(t *testing.T, handler chainsync.Handler, messages []source.Message) (int64, error) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	start := int64(-1)
	engine, err := chainsync.New(chainsync.Options{
		ChainID: handlerChainID, Chain: "eth", Handler: handler,
		Open: func(offset int64) (source.Source, error) {
			start = offset
			var remaining []source.Message
			for _, message := range messages {
				if message.Offset >= offset {
					remaining = append(remaining, message)
				}
			}
			return &listSource{messages: remaining, cancel: cancel}, nil
		},
	})
	if err != nil {
		t.Fatalf("chainsync.New() error = %v", err)
	}
	return start, engine.Run(ctx)
}

func TestHandlerWritesOutputAndCheckpoints(t *testing.T) {
	memory := NewMemory()
	_, err := runHandler(t, HandlerOptions{Processor: HeaderProcessor{}, Output: memory, Checkpoints: memory}, encodeRecords(t,
		headerBlock(100, "a100", "a99"), headerBlock(101, "a101", "a100"), headerBlock(102, "a102", "a101"),
		headerRevert(100), headerBlock(101, "b101", "a100"),
	))
	if err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	blocks := memory.Blocks(handlerChainID)
	if len(blocks) != 2 || blocks[1].Hash != "b101" || !blocks[1].Finalized {
		t.Fatalf("blocks = %+v", blocks)
	}
	checkpoint, ok, err := memory.Load(context.Background(), handlerChainID)
	if err != nil || !ok || checkpoint.Offset != 4 || checkpoint.Hash != "b101" {
		t.Fatalf("Load() = %+v, %v, %v", checkpoint, ok, err)
	}
}

type recordingNotifier struct {
	events []string
	failAt int
}

func (notifier *recordingNotifier) record(event string) error {
	notifier.events = append(notifier.events, event)
	if len(notifier.events) == notifier.failAt {
		return errors.New("broker down")
	}
	return nil
}

func (notifier *recordingNotifier) NotifyBlock(_ context.Context, output model.BlockOutput, finalized int64) error {
	return notifier.record(fmt.Sprintf("block %d final %d", output.Height, finalized))
}

func (notifier *recordingNotifier) NotifyRevert(_ context.Context, revert model.Revert) error {
	return notifier.record(fmt.Sprintf("revert %d resets %d", revert.RollbackTo, len(revert.Candles)))
}

// resettingProcessor reports one reset per reverted height.
type resettingProcessor struct {
	HeaderProcessor
	applied int64
}

func (processor *resettingProcessor) Apply(ctx context.Context, block *streamv1.BlockEvent) (model.BlockOutput, error) {
	processor.applied = block.GetBlockHeight()
	return processor.HeaderProcessor.Apply(ctx, block)
}

func (processor *resettingProcessor) RevertedCandles(rollbackTo int64) []model.CandleReset {
	return make([]model.CandleReset, processor.applied-rollbackTo)
}

func runNotified(t *testing.T, memory *Memory, notifier *recordingNotifier, messages []source.Message) error {
	t.Helper()
	_, err := runHandler(t, HandlerOptions{
		Processor: &resettingProcessor{}, Output: memory, Checkpoints: memory, Notifier: notifier,
	}, messages)
	return err
}

func TestHandlerNotifiesBlocksAndReverts(t *testing.T) {
	messages := encodeRecords(t,
		headerBlock(100, "0xa100", "0xa099"), headerBlock(101, "0xa101", "0xa100"), headerBlock(102, "0xa102", "0xa101"),
		headerRevert(100), headerBlock(101, "0xb101", "0xa100"),
	)
	notifier := &recordingNotifier{}
	if err := runNotified(t, NewMemory(), notifier, messages); err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	want := "block 100 final 101,block 101 final 101,block 102 final 101,revert 100 resets 2,block 101 final 101"
	if got := strings.Join(notifier.events, ","); got != want {
		t.Fatalf("events = %s, want %s", got, want)
	}
}

// A failed notification stops the engine before the checkpoint, so the
// record is applied and notified again on restart.
func TestHandlerRetriesFailedNotifications(t *testing.T) {
	messages := encodeRecords(t, headerBlock(100, "0xa100", "0xa099"), headerBlock(101, "0xa101", "0xa100"))
	memory := NewMemory()
	notifier := &recordingNotifier{failAt: 2}
	if err := runNotified(t, memory, notifier, messages); err == nil || !strings.Contains(err.Error(), "broker down") {
		t.Fatalf("Run() error = %v, want the notifier's", err)
	}
	if checkpoint, _, _ := memory.Load(context.Background(), handlerChainID); checkpoint.Offset != 0 { //nolint:errcheck // memory never fails
		t.Fatalf("checkpoint offset = %d, want 0", checkpoint.Offset)
	}
	notifier.failAt = 0
	if err := runNotified(t, memory, notifier, messages); err != nil {
		t.Fatalf("Run() after failure error = %v", err)
	}
	if got := strings.Join(notifier.events, ","); got != "block 100 final 101,block 101 final 101,block 101 final 101" {
		t.Fatalf("events = %s", got)
	}
}

// countingProcessor persists how many blocks it applied.
type countingProcessor struct {
	HeaderProcessor
	applied  int
	restored bool
}

func (counter *countingProcessor) Apply(ctx context.Context, block *streamv1.BlockEvent) (model.BlockOutput, error) {
	counter.applied++
	return counter.HeaderProcessor.Apply(ctx, block)
}

func (counter *countingProcessor) Restore(state State) error {
	counter.restored = true
	for _, entry := range state.Entries {
		if entry.Kind == "count" {
			return json.Unmarshal(entry.Value, &counter.applied)
		}
	}
	return nil
}

func (counter *countingProcessor) TakeDelta() (StateDelta, error) {
	raw, err := json.Marshal(counter.applied)
	return StateDelta{Entries: []StateEntry{{Kind: "count", Key: "applied", Value: raw}}}, err
}

func runStateful(t *testing.T, memory *Memory, processor *countingProcessor, messages []source.Message) int64 {
	t.Helper()
	start, err := runHandler(t, HandlerOptions{Processor: processor, Output: memory, State: memory}, messages)
	if err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	return start
}

func TestHandlerRestoresPersistedState(t *testing.T) {
	memory := NewMemory()
	messages := encodeRecords(t,
		headerBlock(100, "a100", "a99"), headerBlock(101, "a101", "a100"), headerBlock(102, "a102", "a101"),
		headerBlock(103, "a103", "a102"), headerBlock(104, "a104", "a103"),
	)
	first := &countingProcessor{}
	if start := runStateful(t, memory, first, messages[:3]); start != 0 || first.restored {
		t.Fatalf("first run start = %d, restored = %v", start, first.restored)
	}
	second := &countingProcessor{}
	if start := runStateful(t, memory, second, messages); start != 3 || !second.restored {
		t.Fatalf("second run start = %d, restored = %v", start, second.restored)
	}
	if second.applied != 5 {
		t.Fatalf("applied = %d, want 5", second.applied)
	}
	state, ok, err := memory.LoadState(context.Background(), handlerChainID)
	if err != nil || !ok || state.Checkpoint.Offset != 4 || state.Checkpoint.Hash != "a104" {
		t.Fatalf("LoadState() = %+v, %v, %v", state.Checkpoint, ok, err)
	}
	if len(state.Entries) != 1 || string(state.Entries[0].Value) != "5" {
		t.Fatalf("entries = %+v", state.Entries)
	}
}

func TestRestoreRewindsOutputAboveTheCheckpoint(t *testing.T) {
	memory := NewMemory()
	if err := memory.Save(context.Background(), chainsync.Checkpoint{ChainID: handlerChainID, Offset: 1, Height: 100, Hash: "a100"}); err != nil {
		t.Fatalf("Save() error = %v", err)
	}
	if err := memory.WriteBlock(context.Background(), model.BlockOutput{ChainID: handlerChainID, Height: 100, Hash: "a100"}); err != nil {
		t.Fatalf("WriteBlock(100) error = %v", err)
	}
	if err := memory.WriteBlock(context.Background(), model.BlockOutput{ChainID: handlerChainID, Height: 101, Hash: "partial"}); err != nil {
		t.Fatalf("WriteBlock(101) error = %v", err)
	}
	handler, err := NewHandler(HandlerOptions{ChainID: handlerChainID, Processor: &countingProcessor{}, Output: memory, State: memory})
	if err != nil {
		t.Fatalf("NewHandler() error = %v", err)
	}
	if _, _, err := handler.Restore(context.Background(), handlerChainID); err != nil {
		t.Fatalf("Restore() error = %v", err)
	}
	blocks := memory.Blocks(handlerChainID)
	if len(blocks) != 1 || blocks[0].Height != 100 || blocks[0].Hash != "a100" {
		t.Fatalf("blocks after rewind = %+v, want committed block 100 only", blocks)
	}
}

func TestRestoreRefusesOutputWithoutACheckpoint(t *testing.T) {
	memory := NewMemory()
	if err := memory.WriteBlock(context.Background(), model.BlockOutput{ChainID: handlerChainID, Height: 100, Hash: "orphan"}); err != nil {
		t.Fatalf("WriteBlock() error = %v", err)
	}
	handler, err := NewHandler(HandlerOptions{ChainID: handlerChainID, Processor: &countingProcessor{}, Output: memory, State: memory})
	if err != nil {
		t.Fatalf("NewHandler() error = %v", err)
	}
	_, _, err = handler.Restore(context.Background(), handlerChainID)
	if err == nil || !strings.Contains(err.Error(), "paired backup") {
		t.Fatalf("Restore() error = %v", err)
	}
}

// rowsOnlyOutput models a ClickHouse write that did not reach the blocks row.
// HasRows must still stop a replay when the PostgreSQL checkpoint is absent.
type rowsOnlyOutput struct {
	*Memory
}

func (rowsOnlyOutput) HasRows(context.Context, uint64) (bool, error) { return true, nil }

func TestRestoreSavesGenesisBeforeFirstBlockAndRewindsPartialOutput(t *testing.T) {
	state := NewMemory()
	output := NewMemory()
	first, err := NewHandler(HandlerOptions{
		ChainID: handlerChainID, Processor: &countingProcessor{}, Output: output, State: state,
	})
	if err != nil {
		t.Fatalf("NewHandler() error = %v", err)
	}
	checkpoint, ok, err := first.Restore(context.Background(), handlerChainID)
	if err != nil || !ok || checkpoint.Offset != -1 || checkpoint.Height != 0 {
		t.Fatalf("initial Restore() = %+v, %v, %v", checkpoint, ok, err)
	}
	writeErr := output.WriteBlock(context.Background(), model.BlockOutput{ChainID: handlerChainID, Height: 100, Hash: "partial"})
	if writeErr != nil {
		t.Fatalf("WriteBlock() error = %v", writeErr)
	}

	second, err := NewHandler(HandlerOptions{
		ChainID: handlerChainID, Processor: &countingProcessor{}, Output: output, State: state,
	})
	if err != nil {
		t.Fatalf("NewHandler() error = %v", err)
	}
	checkpoint, ok, err = second.Restore(context.Background(), handlerChainID)
	if err != nil || !ok || checkpoint.Offset != -1 {
		t.Fatalf("restart Restore() = %+v, %v, %v", checkpoint, ok, err)
	}
	if blocks := output.Blocks(handlerChainID); len(blocks) != 0 {
		t.Fatalf("partial output after restart = %+v", blocks)
	}
}

func TestRestoreBlocksClickHouseHistoryWithoutPostgresCheckpoint(t *testing.T) {
	state := NewMemory()
	output := rowsOnlyOutput{Memory: NewMemory()}
	handler, err := NewHandler(HandlerOptions{
		ChainID: handlerChainID, Processor: &countingProcessor{}, Output: output, State: state,
	})
	if err != nil {
		t.Fatalf("NewHandler() error = %v", err)
	}
	_, ok, err := handler.Restore(context.Background(), handlerChainID)
	if ok || err == nil || !strings.Contains(err.Error(), "paired backup") {
		t.Fatalf("Restore() = ok %v, error %v", ok, err)
	}
}

func TestNewHandlerRequiresStatefulProcessorForState(t *testing.T) {
	memory := NewMemory()
	if _, err := NewHandler(HandlerOptions{ChainID: handlerChainID, Processor: HeaderProcessor{}, Output: memory, State: memory}); err == nil {
		t.Fatal("NewHandler() with a stateless processor and a state store error = nil")
	}
	if _, err := NewHandler(HandlerOptions{ChainID: handlerChainID, Output: memory, Checkpoints: memory}); err == nil {
		t.Fatal("NewHandler() without a processor error = nil")
	}
}

type revisionPriceRow struct {
	token            string
	height, revision int64
}

type priceCrashOutput struct {
	*Memory
	prices []revisionPriceRow
}

func (output *priceCrashOutput) WriteBlock(ctx context.Context, block model.BlockOutput) error {
	for _, price := range block.Prices {
		output.prices = append(output.prices, revisionPriceRow{token: price.Token, height: price.BlockHeight, revision: block.Height})
	}
	return output.Memory.WriteBlock(ctx, block)
}

func (output *priceCrashOutput) Rewind(ctx context.Context, chainID uint64, rollbackTo int64) error {
	kept := output.prices[:0]
	for _, row := range output.prices {
		if row.revision <= rollbackTo {
			kept = append(kept, row)
		}
	}
	output.prices = kept
	return output.Memory.Rewind(ctx, chainID, rollbackTo)
}

func (output *priceCrashOutput) HasRows(ctx context.Context, chainID uint64) (bool, error) {
	if len(output.prices) > 0 {
		return true, nil
	}
	return output.Memory.HasRows(ctx, chainID)
}

type priceCrashProcessor struct{ countingProcessor }

func (processor *priceCrashProcessor) Apply(ctx context.Context, block *streamv1.BlockEvent) (model.BlockOutput, error) {
	if _, err := processor.countingProcessor.Apply(ctx, block); err != nil {
		return model.BlockOutput{}, err
	}
	output := NewBlockOutput(block)
	output.Prices = []model.TokenPrice{{
		ChainID: block.GetChainId(), Token: "0xmeme", BlockHeight: block.GetBlockHeight(),
		BlockTime: output.BlockTime, PriceUSD: decimal.NewFromInt(1), Source: model.PriceSourceGraph,
	}}
	return output, nil
}

func TestRestoreRewindsTokenPricesOnlyCrashBeforeReplay(t *testing.T) {
	ctx := context.Background()
	state := NewMemory()
	checkpoint := chainsync.Checkpoint{ChainID: handlerChainID, Offset: 4, Height: 104, Hash: "a104"}
	if err := state.Commit(ctx, checkpoint, StateDelta{}); err != nil {
		t.Fatalf("Commit() error = %v", err)
	}
	output := &priceCrashOutput{Memory: NewMemory()}
	committed := model.BlockOutput{
		ChainID: handlerChainID, Height: 104, Hash: "a104",
		Prices: []model.TokenPrice{{ChainID: handlerChainID, Token: "0xcommitted", BlockHeight: 104}},
	}
	if err := output.WriteBlock(ctx, committed); err != nil {
		t.Fatalf("WriteBlock(104) error = %v", err)
	}
	// The crash wrote token_prices at revision 105 and stopped before blocks.
	output.prices = append(output.prices, revisionPriceRow{token: "0xpartial", height: 105, revision: 105})
	if blocks := output.Blocks(handlerChainID); len(blocks) != 1 || blocks[0].Height != 104 {
		t.Fatalf("crash fixture blocks = %+v", blocks)
	}
	processor := &priceCrashProcessor{}
	handler, err := NewHandler(HandlerOptions{ChainID: handlerChainID, Processor: processor, Output: output, State: state})
	if err != nil {
		t.Fatalf("NewHandler() error = %v", err)
	}
	if _, _, err := handler.Restore(ctx, handlerChainID); err != nil {
		t.Fatalf("Restore() error = %v", err)
	}
	if err := handler.Apply(ctx, headerBlock(105, "a105", "a104").GetBlock()); err != nil {
		t.Fatalf("Apply(105) error = %v", err)
	}
	counts := make(map[[2]int64]int)
	for _, row := range output.prices {
		counts[[2]int64{row.height, row.revision}]++
	}
	if got := counts[[2]int64{105, 105}]; got != 1 {
		t.Fatalf("(105, 105) token_prices rows = %d, want 1; all rows = %+v", got, output.prices)
	}
	if got := counts[[2]int64{104, 104}]; got != 1 {
		t.Fatalf("committed (104, 104) rows = %d, want 1", got)
	}
}

type recoveryHandler struct {
	chainsync.Handler
	onRestore func(chainsync.Checkpoint)
	onCommit  func(chainsync.Checkpoint)
}

func (handler recoveryHandler) Restore(ctx context.Context, chainID uint64) (chainsync.Checkpoint, bool, error) {
	checkpoint, ok, err := handler.Handler.Restore(ctx, chainID)
	if err == nil && ok && handler.onRestore != nil {
		handler.onRestore(checkpoint)
	}
	return checkpoint, ok, err
}

func (handler recoveryHandler) Commit(ctx context.Context, checkpoint chainsync.Checkpoint) error {
	if err := handler.Handler.Commit(ctx, checkpoint); err != nil {
		return err
	}
	if handler.onCommit != nil {
		handler.onCommit(checkpoint)
	}
	return nil
}

func TestPairedBackupRecoveryWithImmediateRevert(t *testing.T) {
	ctx := context.Background()
	const initialLiquidity int64 = 1_000_000_000_000_000_000
	ranges := []HeightRange{
		{Protocol: protocolUniswapV3, From: 100, To: 110}, {Protocol: protocolUniswapV3, From: 120},
		{Protocol: protocolCurve, From: 100, To: 110}, {Protocol: protocolCurve, From: 120},
	}
	blockRecord := func(height int64, replacement bool) *streamv1.StreamRecord {
		hash, parent := fmt.Sprintf("a%d", height), fmt.Sprintf("a%d", height-1)
		delta := initialLiquidity / 10
		liquidity := initialLiquidity + (height-100)*delta
		tick := -269400 + 12*int(height-100)
		if replacement {
			hash = fmt.Sprintf("b%d", height)
			if height == 105 {
				parent = "b104"
			}
			liquidity += (height - 103) * delta
			delta *= 2
			tick -= 120
		}
		record := headerBlock(height, hash, parent)
		block := record.GetBlock()
		block.BlockTime = startTime + 12*(height-100)
		block.FinalizedHeight = 99
		if height == 100 {
			block.Assets = []*streamv1.AssetFact{assetFact(usdx, recognized, 18)}
		} else {
			mint := clMint(clPool, -270000, -268800, fmt.Sprint(delta))
			mint.TransactionHash = hash + "-mint"
			block.Trades = append(block.Trades, mint)
		}
		swap := clSwap(clPool, clSqrtAt(tick), fmt.Sprint(liquidity), fmt.Sprint(tick))
		swap.TransactionHash, swap.LogIndex = hash+"-swap", 1
		block.Trades = append(block.Trades, swap)
		block.BalancePoolsTouched = []*streamv1.TouchedPool{{PoolId: stablePool, Protocol: protocolCurve}}
		return record
	}
	original := make([]*streamv1.StreamRecord, 0, 6)
	for height := int64(100); height <= 105; height++ {
		original = append(original, blockRecord(height, false))
	}
	replacements := []*streamv1.StreamRecord{blockRecord(104, true), blockRecord(105, true)}
	alternate := append(append([]*streamv1.StreamRecord(nil), original[:4]...), replacements...)
	newHandler := func(state *Memory, output *priceCrashOutput, records []*streamv1.StreamRecord) (*Processor, chainsync.Handler) {
		t.Helper()
		nextBalanceRead := 0
		seeder := &stubBalanceSeeder{fn: func(pool PoolSeed) (SeedRead, error) {
			switch pool.PoolID {
			case clPool:
				if records[0].GetBlock().GetBlockHeight() != 100 {
					return SeedRead{}, errors.New("paired recovery unexpectedly requested a new tick snapshot")
				}
				net := fmt.Sprint(initialLiquidity)
				return SeedRead{
					PoolID: clPool, Protocol: protocolUniswapV3, Tokens: [2]string{meme, usdc}, Fee: 3000,
					Height: 100, Hash: "a100", SqrtPriceX96: clSqrtAt(-269400),
					Ticks: map[int32]string{-270000: net, -268800: "-" + net}, Calls: 4,
				}, nil
			case stablePool:
				if nextBalanceRead >= len(records) {
					return SeedRead{}, errors.New("unexpected balance read")
				}
				block := records[nextBalanceRead].GetBlock()
				nextBalanceRead++
				height, hash := block.GetBlockHeight(), block.GetBlockHash()
				reserve := int64(1_000_000_000_000) + (height-100)*100_000_000_000
				if strings.HasPrefix(hash, "b") {
					reserve += 500_000_000_000
				}
				return SeedRead{
					Kind: seedKindBalance, PoolID: stablePool, Protocol: protocolCurve, Height: height, Hash: hash, Calls: 3,
					Balance: &model.BalancePool{
						Protocol: protocolCurve, SnapshotHeight: height, SnapshotHash: hash,
						Tokens: []string{usdc, usdx}, Balances: []string{fmt.Sprint(reserve), "1000000000000000000000000"},
						Curve: model.CurveStable, Amp: "20000", AmpPrecision: "100", Rates: []string{"1000000000000000000000000000000", "1000000000000000000"},
					},
				}, nil
			default:
				return SeedRead{}, fmt.Errorf("unexpected seed pool %s", pool.PoolID)
			}
		}}
		processor := newTestProcessor(t)
		useLiquidity(t, processor, LiquidityConfig{Mode: LiquidityActive, Chain: "eth", Seeder: seeder, Ranges: ranges})
		handler, err := NewHandler(HandlerOptions{ChainID: handlerChainID, Processor: processor, Output: output, State: state})
		if err != nil {
			t.Fatalf("NewHandler() error = %v", err)
		}
		return processor, handler
	}
	load := func(store *Memory) State {
		t.Helper()
		state, ok, err := store.LoadState(ctx, handlerChainID)
		if err != nil || !ok {
			t.Fatalf("LoadState() = %t, %v", ok, err)
		}
		return state
	}
	assertState := func(got, want State) {
		t.Helper()
		if got.PrunedThrough != want.PrunedThrough || !reflect.DeepEqual(got.Entries, want.Entries) || !reflect.DeepEqual(got.Undo, want.Undo) {
			t.Fatalf("persisted state at %d differs from its reference (entries %d/%d, undo %d/%d, pruned through %d/%d)",
				got.Checkpoint.Height, len(got.Entries), len(want.Entries), len(got.Undo), len(want.Undo), got.PrunedThrough, want.PrunedThrough)
		}
	}
	assertOutput := func(got *priceCrashOutput, wantBlocks []model.BlockOutput, wantPrices []revisionPriceRow) {
		t.Helper()
		blocks := got.Blocks(handlerChainID)
		if len(blocks) != len(wantBlocks) {
			t.Fatalf("output contains %d blocks, want %d", len(blocks), len(wantBlocks))
		}
		for i, block := range blocks {
			gotJSON, err := json.Marshal(block)
			if err != nil {
				t.Fatalf("marshal output at height %d: %v", block.Height, err)
			}
			wantJSON, err := json.Marshal(wantBlocks[i])
			if err != nil {
				t.Fatalf("marshal reference output at height %d: %v", wantBlocks[i].Height, err)
			}
			if string(gotJSON) != string(wantJSON) {
				t.Fatalf("output for block %d/%s: %s, want %s", block.Height, block.Hash, gotJSON, wantJSON)
			}
		}
		if !reflect.DeepEqual(got.prices, wantPrices) {
			t.Fatalf("token_prices rows = %+v, want %+v", got.prices, wantPrices)
		}
	}

	live := NewMemory()
	liveOutput := &priceCrashOutput{Memory: live}
	liveProcessor, liveHandler := newHandler(live, liveOutput, original)
	var state103 State
	var blocks103 []model.BlockOutput
	var prices103 []revisionPriceRow
	var quote103 tokenPrice
	writing := recoveryHandler{Handler: liveHandler, onCommit: func(checkpoint chainsync.Checkpoint) {
		if checkpoint.Height == 103 {
			state103, blocks103 = load(live), live.Blocks(handlerChainID)
			prices103 = append([]revisionPriceRow(nil), liveOutput.prices...)
			var ok bool
			quote103, ok = liveProcessor.priceOf(meme)
			if !ok || quote103.Height != 103 {
				t.Fatalf("original quote at 103 = %+v, %t", quote103, ok)
			}
		}
	}}
	if start, err := runHandlerWithSource(t, writing, encodeRecords(t, original...)); err != nil || start != 0 {
		t.Fatalf("original run = offset %d, %v", start, err)
	}
	backup := load(live)
	if backup.Checkpoint.Offset != 5 || backup.Checkpoint.Height != 105 || backup.PrunedThrough != 99 {
		t.Fatalf("backup checkpoint = %+v, pruned through %d", backup.Checkpoint, backup.PrunedThrough)
	}
	for _, kind := range []string{kindPools, kindPrices, model.StateKindTicks, model.StateKindBalancePools} {
		heights := make(map[int64]bool)
		for _, entry := range backup.Undo {
			if entry.Kind == kind {
				heights[entry.Height] = true
			}
		}
		for height := int64(100); height <= 105; height++ {
			if !heights[height] {
				t.Fatalf("backup has no %s undo at height %d", kind, height)
			}
		}
	}
	blocks105 := live.Blocks(handlerChainID)
	prices105 := append([]revisionPriceRow(nil), liveOutput.prices...)

	restored := NewMemory()
	restoredOutput := &priceCrashOutput{Memory: restored}
	if err := restored.Commit(ctx, backup.Checkpoint, StateDelta{
		Entries: backup.Entries, Undo: backup.Undo, PrunedThrough: backup.PrunedThrough,
	}); err != nil {
		t.Fatalf("load paired state backup: %v", err)
	}
	for _, block := range blocks105 {
		if err := restoredOutput.WriteBlock(ctx, block); err != nil {
			t.Fatalf("load paired output backup: %v", err)
		}
	}
	if err := restoredOutput.WriteBlock(ctx, model.BlockOutput{
		ChainID: handlerChainID, Height: 106, Hash: "uncommitted",
		Prices: []model.TokenPrice{{Token: meme, BlockHeight: 103}, {Token: usdx, BlockHeight: 106}},
	}); err != nil {
		t.Fatalf("inject uncommitted output: %v", err)
	}
	processor, handler := newHandler(restored, restoredOutput, replacements)
	recovery := recoveryHandler{
		Handler: handler,
		onRestore: func(checkpoint chainsync.Checkpoint) {
			if checkpoint != backup.Checkpoint {
				t.Fatalf("Restore() checkpoint = %+v, want %+v", checkpoint, backup.Checkpoint)
			}
			assertState(load(restored), backup)
			assertOutput(restoredOutput, blocks105, prices105)
		},
		onCommit: func(checkpoint chainsync.Checkpoint) {
			if checkpoint.Offset != 6 {
				return
			}
			if checkpoint.Height != 103 || checkpoint.Hash != "" {
				t.Fatalf("first post-restore commit = %+v, want revert to 103", checkpoint)
			}
			assertState(load(restored), state103)
			assertOutput(restoredOutput, blocks103, prices103)
			if quote, ok := processor.priceOf(meme); !ok || quote.Height != 103 || quote.Pool != clPool || !quote.USD.Equal(quote103.USD) {
				t.Fatalf("reverted quote = %+v, %t, want %+v", quote, ok, quote103)
			}
		},
	}
	replay := append(append([]*streamv1.StreamRecord(nil), original...), headerRevert(103))
	replay = append(replay, replacements...)
	if start, err := runHandlerWithSource(t, recovery, encodeRecords(t, replay...)); err != nil || start != 6 {
		t.Fatalf("paired recovery run = offset %d, %v, want offset 6", start, err)
	}

	expected := NewMemory()
	expectedOutput := &priceCrashOutput{Memory: expected}
	_, expectedHandler := newHandler(expected, expectedOutput, alternate)
	if start, err := runHandlerWithSource(t, expectedHandler, encodeRecords(t, alternate...)); err != nil || start != 0 {
		t.Fatalf("replacement reference run = offset %d, %v", start, err)
	}
	final := load(restored)
	if final.Checkpoint.Offset != 8 || final.Checkpoint.Height != 105 || final.Checkpoint.Hash != "b105" {
		t.Fatalf("replacement checkpoint = %+v", final.Checkpoint)
	}
	assertState(final, load(expected))
	assertOutput(restoredOutput, expected.Blocks(handlerChainID), expectedOutput.prices)
	if pool, ok := processor.balances.get(stablePool); !ok || pool.SnapshotHash != "b105" || pool.Balances[0] != "2000000000000" {
		t.Fatalf("replacement balance = %+v, %t", pool, ok)
	}
	if net, _ := processor.ticks.get(tickKey{clPool, -270000}); net != "1700000000000000000" {
		t.Fatalf("replacement tick liquidity = %s, want 1700000000000000000", net)
	}
}
