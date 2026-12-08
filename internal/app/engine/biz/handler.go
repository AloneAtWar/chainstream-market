package biz

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/AloneAtWar/chainstream-market/internal/pkg/chainsync"
	"github.com/AloneAtWar/chainstream-market/internal/pkg/model"
	streamv1 "github.com/AloneAtWar/chainstream-market/proto/stream/v1"
)

// BlockProcessor turns blocks into market output. The handler calls it in
// height order, one chain per processor, and calls Revert before replacement
// blocks after a reorg.
//
// BlockProcessor 把区块转换为市场输出；按高度顺序调用，重组时先调用 Revert 再交付替换块。
type BlockProcessor interface {
	Apply(ctx context.Context, block *streamv1.BlockEvent) (model.BlockOutput, error)
	// Revert discards in-memory state derived from blocks above rollbackTo.
	Revert(ctx context.Context, rollbackTo int64) error
}

// Stateful is a BlockProcessor whose state the handler persists through a
// StateStore, so a restart resumes where it stopped.
//
// Stateful 是可以持久化状态的 BlockProcessor（state.driver=postgres 时使用）。
type Stateful interface {
	BlockProcessor
	// Restore loads persisted state into a processor that has not applied
	// any block.
	Restore(state State) error
	// TakeDelta returns the state changed since the last call.
	TakeDelta() (StateDelta, error)
}

// CandleReverter is a BlockProcessor that can say which candle series a revert
// will change, so live clients can be corrected.
type CandleReverter interface {
	BlockProcessor
	// RevertedCandles is called before Revert with the same height.
	RevertedCandles(rollbackTo int64) []model.CandleReset
}

// Notifier pushes what each record changed to live clients. It is called
// after the output store has the change and before the checkpoint is
// committed, so a failure stops the engine and the record is applied and
// notified again after a restart. Notifications are therefore at least once.
//
// Notifier 把每条记录的变化推送给实时客户端（live push）。在输出已写入存储之后、
// 提交检查点之前调用；失败会让引擎停止并在重启后重放，所以推送是“至少一次”。
type Notifier interface {
	NotifyBlock(ctx context.Context, output model.BlockOutput, finalizedHeight int64) error
	NotifyRevert(ctx context.Context, revert model.Revert) error
}

// NewBlockOutput returns an empty output carrying block's header.
func NewBlockOutput(block *streamv1.BlockEvent) model.BlockOutput {
	finalized := block.GetFinalizedHeight()
	return model.BlockOutput{
		ChainID:   block.GetChainId(),
		Height:    block.GetBlockHeight(),
		Hash:      block.GetBlockHash(),
		BlockTime: time.Unix(block.GetBlockTime(), 0).UTC(),
		Finalized: finalized > 0 && block.GetBlockHeight() <= finalized,
	}
}

// HandlerOptions configure the chainsync.Handler that runs a BlockProcessor.
//
// HandlerOptions 配置运行 BlockProcessor 的 chainsync.Handler：输出存储、检查点或
// 状态存储、可选的实时推送。
type HandlerOptions struct {
	ChainID   uint64
	Processor BlockProcessor
	Output    Output
	// Checkpoints persists the checkpoint alone. It is used when State is
	// nil, and the processor then rebuilds its state by replaying the topic.
	Checkpoints CheckpointStore
	// State persists the processor's state with each checkpoint. The
	// processor must implement Stateful.
	State StateStore
	// Notifier, when set, receives each block's output and each revert after
	// they are stored.
	Notifier Notifier
	Logger   *slog.Logger
}

// processorHandler runs a BlockProcessor and writes its output to a store.
//
// processorHandler 实现 chainsync.Handler：Apply 调用 Processor 并写输出，Revert
// 回滚 Processor 与输出，Commit 保存检查点（或状态增量 + 检查点）。
type processorHandler struct {
	processor   BlockProcessor
	output      Output
	checkpoints CheckpointStore
	state       StateStore
	stateful    Stateful
	notifier    Notifier
	logger      *slog.Logger
	chainID     uint64
}

// NewHandler returns the chainsync.Handler that runs options.Processor and
// writes its output.
func NewHandler(options HandlerOptions) (chainsync.Handler, error) {
	if options.Processor == nil || options.Output == nil || (options.Checkpoints == nil && options.State == nil) {
		return nil, errors.New("engine: a processor, output and checkpoints or state are required")
	}
	logger := options.Logger
	if logger == nil {
		logger = slog.Default()
	}
	handler := &processorHandler{
		processor: options.Processor, output: options.Output, checkpoints: options.Checkpoints,
		state: options.State, notifier: options.Notifier, logger: logger, chainID: options.ChainID,
	}
	if options.State != nil {
		var ok bool
		if handler.stateful, ok = options.Processor.(Stateful); !ok {
			return nil, fmt.Errorf("engine: processor %T cannot persist state", options.Processor)
		}
	}
	return handler, nil
}

func (handler *processorHandler) Restore(ctx context.Context, chainID uint64) (chainsync.Checkpoint, bool, error) {
	if handler.state == nil {
		return handler.checkpoints.Load(ctx, chainID)
	}
	state, ok, err := handler.state.LoadState(ctx, chainID)
	if err != nil {
		return chainsync.Checkpoint{}, false, err
	}
	if !ok {
		return handler.restoreEmpty(ctx, chainID)
	}
	if err := handler.stateful.Restore(state); err != nil {
		return chainsync.Checkpoint{}, false, fmt.Errorf("restore state: %w", err)
	}
	// Drop output written after the committed checkpoint. A crash can insert
	// token_prices and exit before the blocks row, which loadWritten would miss.
	if err := handler.output.Rewind(ctx, chainID, state.Checkpoint.Height); err != nil {
		return chainsync.Checkpoint{}, false, fmt.Errorf("rewind uncommitted output: %w", err)
	}
	if restored, ok := handler.processor.(interface{ AfterRestore(int64) }); ok {
		restored.AfterRestore(state.Checkpoint.Height)
		// Isolation has to be visible to PostgreSQL readers before the next
		// block. Leaving it in memory keeps /liquidity on the old snapshot.
		delta, err := handler.stateful.TakeDelta()
		if err != nil {
			return chainsync.Checkpoint{}, false, fmt.Errorf("take restore isolation: %w", err)
		}
		if len(delta.Entries) > 0 || len(delta.Undo) > 0 || delta.Reverted {
			if err := handler.state.Commit(ctx, state.Checkpoint, delta); err != nil {
				return chainsync.Checkpoint{}, false, fmt.Errorf("commit restore isolation: %w", err)
			}
		}
	}
	handler.logger.Info("state restored", "entries", len(state.Entries), "undo", len(state.Undo))
	return state.Checkpoint, true, nil
}

// restoreEmpty either refuses to replay over existing output, or saves the
// offset -1 checkpoint a new chain rewinds against if the first block crashes.
func (handler *processorHandler) restoreEmpty(ctx context.Context, chainID uint64) (chainsync.Checkpoint, bool, error) {
	hasRows, err := handler.output.HasRows(ctx, chainID)
	if err != nil {
		return chainsync.Checkpoint{}, false, err
	}
	if hasRows {
		return chainsync.Checkpoint{}, false, fmt.Errorf(
			"engine: chain %d has clickhouse output but no postgres checkpoint; restore the paired backup instead of replaying", chainID)
	}
	checkpoint := chainsync.Checkpoint{ChainID: chainID, Offset: -1}
	if err := handler.state.Commit(ctx, checkpoint, StateDelta{}); err != nil {
		return chainsync.Checkpoint{}, false, fmt.Errorf("save genesis checkpoint: %w", err)
	}
	if err := handler.output.Rewind(ctx, chainID, checkpoint.Height); err != nil {
		return chainsync.Checkpoint{}, false, fmt.Errorf("rewind uncommitted output: %w", err)
	}
	handler.logger.Info("saved genesis checkpoint", "chain_id", chainID)
	return checkpoint, true, nil
}

// RevertUnapplied forwards a revert that did not move the checkpoint, so a
// read started for the old branch cannot land on the new one.
func (handler *processorHandler) RevertUnapplied(ctx context.Context, rollbackTo int64) error {
	if reverter, ok := handler.processor.(chainsync.UnappliedReverter); ok {
		return reverter.RevertUnapplied(ctx, rollbackTo)
	}
	return nil
}

func (handler *processorHandler) Apply(ctx context.Context, block *streamv1.BlockEvent) error {
	output, err := handler.processor.Apply(ctx, block)
	if err != nil {
		return fmt.Errorf("process: %w", err)
	}
	if err := handler.output.WriteBlock(ctx, output); err != nil {
		return fmt.Errorf("write output: %w", err)
	}
	if handler.notifier != nil {
		if err := handler.notifier.NotifyBlock(ctx, output, block.GetFinalizedHeight()); err != nil {
			return fmt.Errorf("notify block: %w", err)
		}
	}
	return nil
}

func (handler *processorHandler) Revert(ctx context.Context, rollbackTo int64) error {
	revert := model.Revert{ChainID: handler.chainID, RollbackTo: rollbackTo}
	if reverter, ok := handler.processor.(CandleReverter); ok && handler.notifier != nil {
		revert.Candles = reverter.RevertedCandles(rollbackTo)
	}
	if err := handler.processor.Revert(ctx, rollbackTo); err != nil {
		return fmt.Errorf("revert processor: %w", err)
	}
	if err := handler.output.Rewind(ctx, handler.chainID, rollbackTo); err != nil {
		return fmt.Errorf("rewind output: %w", err)
	}
	if handler.notifier != nil {
		if err := handler.notifier.NotifyRevert(ctx, revert); err != nil {
			return fmt.Errorf("notify revert: %w", err)
		}
	}
	return nil
}

// Commit saves the checkpoint, with the processor's state changes when state
// is persisted.
func (handler *processorHandler) Commit(ctx context.Context, checkpoint chainsync.Checkpoint) error {
	if handler.state == nil {
		return handler.checkpoints.Save(ctx, checkpoint)
	}
	delta, err := handler.stateful.TakeDelta()
	if err != nil {
		return fmt.Errorf("take state delta: %w", err)
	}
	return handler.state.Commit(ctx, checkpoint, delta)
}
