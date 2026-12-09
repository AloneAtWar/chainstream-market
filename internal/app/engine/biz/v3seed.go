package biz

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/big"
	"strings"
	"sync/atomic"

	"github.com/AloneAtWar/chainstream-market/internal/pkg/model"
	"github.com/AloneAtWar/chainstream-market/internal/pkg/rpc"
	"github.com/AloneAtWar/oh-my-blockchain/chain/evm"
	"github.com/AloneAtWar/oh-my-blockchain/chain/evm/feature/dex"
	"github.com/AloneAtWar/oh-my-blockchain/chain/evm/feature/dex/mechanism/clamm"
	"github.com/AloneAtWar/oh-my-blockchain/chain/evm/feature/dex/protocol/balancer"
	balancerbalances "github.com/AloneAtWar/oh-my-blockchain/chain/evm/feature/dex/protocol/balancer/balances"
	balancerv2 "github.com/AloneAtWar/oh-my-blockchain/chain/evm/feature/dex/protocol/balancer/v2"
	balancerv3 "github.com/AloneAtWar/oh-my-blockchain/chain/evm/feature/dex/protocol/balancer/v3"
	"github.com/AloneAtWar/oh-my-blockchain/chain/evm/feature/dex/protocol/curve"
	curvebalances "github.com/AloneAtWar/oh-my-blockchain/chain/evm/feature/dex/protocol/curve/balances"
	curvemetaregistry "github.com/AloneAtWar/oh-my-blockchain/chain/evm/feature/dex/protocol/curve/metaregistry"
	"github.com/AloneAtWar/oh-my-blockchain/chain/evm/feature/dex/protocol/curve/stableswapng"
	"github.com/AloneAtWar/oh-my-blockchain/chain/evm/feature/dex/protocol/curve/tricryptong"
	"github.com/AloneAtWar/oh-my-blockchain/chain/evm/feature/dex/protocol/curve/twocryptong"
	pancakev4 "github.com/AloneAtWar/oh-my-blockchain/chain/evm/feature/dex/protocol/pancakeswap/v4clamm"
	uniswapv3 "github.com/AloneAtWar/oh-my-blockchain/chain/evm/feature/dex/protocol/uniswap/v3"
	uniswapv4 "github.com/AloneAtWar/oh-my-blockchain/chain/evm/feature/dex/protocol/uniswap/v4"
	evmsdk "github.com/AloneAtWar/oh-my-blockchain/chain/evm/sdk"
	"github.com/ethereum/go-ethereum/common"
)

// V3Seeder reads CLAMM (Uniswap V3/V4, PancakeSwap V3/V4) and balance pools
// (Curve and Balancer V2/V3) through EIP-1898 block-hash calls on EVM
// or whole-read consistent latest calls on TRON.
//
// V3Seeder 通过 EIP-1898 区块哈希锁定（EVM）或整次一致读（TRON）读取 CLAMM 与 Curve/Balancer 池状态。
type V3Seeder struct {
	client *rpc.Client
}

// NewV3Seeder constructs a multi-protocol pool seeder backed by client.
// NewV3Seeder 构造基于 client 的多协议池子播种器。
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

// Read reads one CLAMM or balance pool at a single near-head block (pinned by
// EIP-1898 blockHash on EVM, or verified by before==after head on TRON).
//
// Read 在单个近头读点读取 CLAMM tick 表或 Curve/Balancer 余额快照，返回带有读点证据与校验后元数据的 SeedRead。
func (seeder *V3Seeder) Read(ctx context.Context, pool PoolSeed, budget int) (SeedRead, error) {
	if seeder == nil || seeder.client == nil {
		return seedSpent(1), fmt.Errorf("%w: seeder is not configured", errDeterministicSeed)
	}
	protocol := normalize(pool.Protocol)
	if protocol == "" && pool.Hint != nil {
		protocol = normalize(pool.Hint.Protocol)
	}
	if protocol == "" {
		protocol = protocolUniswapV3
	}
	pool.Protocol = protocol

	if isBalanceProtocol(protocol) {
		return seeder.readBalancePool(ctx, pool, budget)
	}
	if protocol == protocolUniswapV3 {
		return seeder.readUniswapV3(ctx, pool, budget)
	}
	if isCLAMMProtocol(protocol) {
		return seeder.readCLAMM(ctx, pool, budget)
	}
	return seedSpent(1), fmt.Errorf("%w: unsupported seed protocol %q", errDeterministicSeed, protocol)
}

func (seeder *V3Seeder) readAtConsistentHead(
	ctx context.Context,
	budget int,
	fn func(caller evmsdk.ContractCaller, head rpc.Block) (SeedRead, error),
) (SeedRead, error) {
	if seeder.client.IsTron() {
		var result SeedRead
		head, err := seeder.client.ReadTronConsistent(ctx, func(caller evmsdk.ContractCaller, head rpc.Block) error {
			counter := &countingCaller{inner: caller, budget: budget}
			read, readErr := fn(counter, head)
			result = read
			result.Calls = int(counter.calls.Load())
			return seedReadError(readErr)
		})
		if err != nil {
			if !errors.Is(err, errDeterministicSeed) && !errors.Is(err, ErrDefer) && !isCircuitTrippingError(err) {
				err = seedRPCError(err)
			}
			return seedSpent(result.Calls), err
		}
		result.Height = head.Height
		result.Hash = head.Hash
		return result, nil
	}
	head, err := seeder.client.LatestHead(ctx)
	if err != nil {
		return seedSpent(1), seedRPCError(err)
	}
	counter := &countingCaller{inner: hashCaller{inner: seeder.client.Caller(), hash: head.Hash}, budget: budget}
	counter.calls.Store(1)
	read, err := fn(counter, head)
	if read.Calls == 0 {
		read.Calls = int(counter.calls.Load())
	}
	if err != nil {
		return seedSpent(read.Calls), seedReadError(err)
	}
	read.Height = head.Height
	read.Hash = head.Hash
	return read, nil
}

func seedReadError(err error) error {
	if err == nil || errors.Is(err, ErrDefer) || errors.Is(err, context.Canceled) ||
		errors.Is(err, errDeterministicSeed) || isCircuitTrippingError(err) {
		return err
	}
	return fmt.Errorf("%w: %w", errDeterministicSeed, err)
}

func seedRPCError(err error) error {
	if errors.Is(err, evmsdk.ErrHistoricalStateUnsupported) {
		return seedReadError(err)
	}
	return fmt.Errorf("%w: %w", errSeedRPC, err)
}

func (seeder *V3Seeder) readUniswapV3(ctx context.Context, pool PoolSeed, budget int) (SeedRead, error) {
	if !v3ReadStarts(budget) {
		return SeedRead{}, ErrDefer
	}
	isTron := seeder.client.IsTron()
	queryID := pool.queryID(isTron)
	var deferred bool
	read, err := seeder.readAtConsistentHead(ctx, -1, func(caller evmsdk.ContractCaller, head rpc.Block) (SeedRead, error) {
		reader := uniswapv3.NewReader(caller)
		keys, _, err := reader.GetPoolKeyMap(ctx, []string{queryID}, 0)
		if err != nil {
			return seedSpent(6), err
		}
		key, ok := keys[queryID]
		if !ok {
			return seedSpent(6), fmt.Errorf("%w: %s is not a uniswap v3 pool", errDeterministicSeed, pool.PoolID)
		}
		spacing := key.TickSpacing()
		words, err := spacing.GetSparseWords()
		if err != nil {
			return seedSpent(6), fmt.Errorf("%w: %w", errDeterministicSeed, err)
		}
		calls := 7 + len(words)
		if budget >= 0 && calls > budget {
			deferred = true
			return SeedRead{}, ErrDefer
		}
		prices, err := reader.GetSqrtX96Map(ctx, []string{queryID}, 0)
		if err != nil {
			return seedSpent(7), err
		}
		sqrt := prices[queryID]
		if sqrt == nil || sqrt.Sign() <= 0 {
			return seedSpent(7), fmt.Errorf("%w: %s has no sqrt price at %s", errDeterministicSeed, pool.PoolID, head.Hash)
		}
		initialized, err := reader.GetTickInit(ctx, map[string]clamm.TickSpacing{queryID: spacing}, 0)
		if err != nil {
			return seedSpent(calls), err
		}
		tickCount := len(initialized[queryID])
		if budget >= 0 && calls+tickCount > budget {
			deferred = true
			return SeedRead{}, ErrDefer
		}
		liquidity, err := reader.GetTickLiquidity(ctx, map[string][]int{queryID: initialized[queryID]}, 0)
		if err != nil {
			return seedSpent(calls + tickCount), err
		}
		ticks := map[int32]string{}
		for tick, net := range liquidity[queryID] {
			if net == nil || net.Sign() == 0 {
				continue
			}
			ticks[int32(tick)] = net.String()
		}
		t0 := rpc.FromEVMHexAddress(isTron, key.Currency0().Hex())
		t1 := rpc.FromEVMHexAddress(isTron, key.Currency1().Hex())
		poolID := rpc.FromEVMHexAddress(isTron, pool.PoolID)
		return SeedRead{
			Kind: seedKindCLAMM, PoolID: poolID, Protocol: protocolUniswapV3, Fee: uint32(key.Fee()),
			Tokens: [2]string{t0, t1}, SqrtPriceX96: sqrt.String(),
			Ticks: ticks, Calls: calls + tickCount,
			Meta: &model.PoolMeta{
				Protocol: protocolUniswapV3, PoolAddress: rpc.FromEVMHexAddress(isTron, queryID), Tokens: []string{t0, t1},
				SnapshotHeight: head.Height, SnapshotHash: head.Hash,
			},
		}, nil
	})
	if deferred {
		return SeedRead{}, ErrDefer
	}
	return read, err
}

func (seeder *V3Seeder) readCLAMM(ctx context.Context, pool PoolSeed, budget int) (SeedRead, error) {
	if budget == 0 {
		return SeedRead{}, ErrDefer
	}
	isTron := seeder.client.IsTron()
	chainType := seeder.client.ChainType()
	var spec dex.PoolInfoSpec
	switch pool.Protocol {
	case protocolPancakeswapV3:
		spec = uniswapv3.NewDetectPoolInfoSpec(false, true)
	case protocolUniswapV4:
		spec = uniswapv4.NewPoolInfoSpec(chainType, true)
	case protocolPancakeswapV4:
		spec = pancakev4.NewPoolInfoSpec(chainType, true)
	}
	if pool.Protocol != protocolPancakeswapV3 && chainType == evm.UnknownChainType {
		return seedSpent(1), fmt.Errorf("%w: unknown chain type for %s", errDeterministicSeed, pool.Protocol)
	}
	queryID := pool.queryID(isTron)
	return seeder.readAtConsistentHead(ctx, budget, func(caller evmsdk.ContractCaller, head rpc.Block) (SeedRead, error) {
		strategy, err := dex.NewAggregateStrategy(caller, spec)
		if err != nil {
			return SeedRead{}, fmt.Errorf("%w: %w", errDeterministicSeed, err)
		}
		expected := map[string][]dex.Protocol{queryID: {dex.Protocol(pool.Protocol)}}
		infos, _, err := strategy.GetPoolInfo(ctx, []string{queryID}, dex.WithExpectProtocolMap(expected))
		if err != nil {
			return SeedRead{}, err
		}
		if len(infos) == 0 || string(infos[0].Protocol()) != pool.Protocol {
			return SeedRead{}, fmt.Errorf("%w: %s (%s) pool info not found", errDeterministicSeed, pool.PoolID, pool.Protocol)
		}
		dynamic, ok := infos[0].(clamm.PoolInfoWithDynamic)
		if !ok {
			return SeedRead{}, fmt.Errorf("%w: %s (%T) has no tick table", errDeterministicSeed, pool.PoolID, infos[0])
		}
		sqrt := dynamic.SqrtPriceX96()
		if sqrt == nil || sqrt.Sign() <= 0 {
			return SeedRead{}, fmt.Errorf("%w: %s has no sqrt price", errDeterministicSeed, pool.PoolID)
		}
		ticks := map[int32]string{}
		for tick, net := range dynamic.TickLiquidityMap() {
			if net == nil || net.Sign() == 0 {
				continue
			}
			ticks[int32(tick)] = net.String()
		}
		rawTokens := infos[0].Tokens()
		var tokens [2]string
		if len(rawTokens) >= 2 {
			tokens[0] = rpc.FromEVMHexAddress(isTron, rawTokens[0])
			tokens[1] = rpc.FromEVMHexAddress(isTron, rawTokens[1])
		}
		var fee uint32
		if f := dynamic.PoolKey().Fee(); f >= 0 && f <= math.MaxUint32 {
			fee = uint32(f)
		}
		var swapDeltaHooks bool
		if hooks, ok := dynamic.PoolKey().(clamm.SwapDeltaHooks); ok {
			swapDeltaHooks = hooks.HooksReturnSwapDelta()
		}
		address := infos[0].DexAddress()
		if pool.Protocol == protocolPancakeswapV3 {
			address = infos[0].PoolID()
		}
		return SeedRead{
			Kind: seedKindCLAMM, PoolID: pool.PoolID, Protocol: string(infos[0].Protocol()),
			Fee: fee, Tokens: tokens, SqrtPriceX96: sqrt.String(),
			SwapDeltaHooks: swapDeltaHooks, Ticks: ticks,
			Meta: &model.PoolMeta{
				Protocol: string(infos[0].Protocol()), PoolAddress: rpc.FromEVMHexAddress(isTron, address),
				Tokens: []string{tokens[0], tokens[1]}, SnapshotHeight: head.Height, SnapshotHash: head.Hash,
			},
		}, nil
	})
}

func (seeder *V3Seeder) readBalancePool(ctx context.Context, pool PoolSeed, budget int) (SeedRead, error) {
	if budget == 0 {
		return SeedRead{}, ErrDefer
	}
	isTron := seeder.client.IsTron()
	chainType := seeder.client.ChainType()
	if chainType == evm.UnknownChainType {
		return seedSpent(1), fmt.Errorf("%w: unknown chain type for %s", errDeterministicSeed, pool.Protocol)
	}
	queryID := pool.queryID(isTron)
	locator := pool.dexLocator(isTron)
	curveReader := curvebalances.NewReader(chainType)
	if _, ok := curvemetaregistry.DefaultMetaRegistry(chainType); !ok && pool.Protocol == protocolCurve && locator != "" {
		curveReader = curvebalances.NewReader(chainType, curvebalances.WithMetaRegistries(map[evm.ChainType]string{chainType: locator}))
	}

	return seeder.readAtConsistentHead(ctx, budget, func(caller evmsdk.ContractCaller, head rpc.Block) (SeedRead, error) {
		var info dex.PoolInfo
		var err error
		if pool.Meta != nil && pool.Meta.SnapshotHash != "" {
			info = poolInfoFromMeta(queryID, pool.Protocol, *pool.Meta, isTron)
		}
		if info == nil {
			info, err = queryBalancePoolInfo(ctx, chainType, caller, queryID, pool.Protocol, locator)
			if err != nil {
				return SeedRead{}, err
			}
		}
		var balances []dex.PoolBalances
		switch typed := info.(type) {
		case curve.PoolInfo:
			var ladders map[string]bool
			if pool.LadderIntervalBlocks > 0 &&
				(pool.PrevLadderHeight == 0 || head.Height-pool.PrevLadderHeight >= pool.LadderIntervalBlocks) {
				ladders = map[string]bool{strings.ToLower(typed.PoolID()): true}
			}
			balances, err = curveReader.Read(ctx, caller, []curve.PoolInfo{typed}, ladders)
		case balancer.PoolInfo:
			balances, err = balancerbalances.Read(ctx, caller, []balancer.PoolInfo{typed})
		default:
			return SeedRead{}, fmt.Errorf("%w: unsupported pool info type %T", errDeterministicSeed, info)
		}
		if err != nil {
			return SeedRead{}, err
		}
		if len(balances) == 0 {
			return SeedRead{}, fmt.Errorf("%w: %s (%s) returned no balances", errDeterministicSeed, pool.PoolID, pool.Protocol)
		}
		meta := poolMetaFromInfo(info, head.Height, head.Hash, isTron)
		bal := balancePoolFromOMB(balances[0], head.Height, head.Hash, isTron)
		return SeedRead{
			Kind: seedKindBalance, PoolID: pool.PoolID, Protocol: bal.Protocol,
			Meta: &meta, Balance: &bal,
		}, nil
	})
}

func queryBalancePoolInfo(
	ctx context.Context,
	chainType evm.ChainType,
	caller evmsdk.ContractCaller,
	queryID, protocol, locator string,
) (dex.PoolInfo, error) {
	spec, err := balancePoolSpec(chainType, protocol, locator)
	if err != nil {
		return nil, err
	}
	strategy, err := dex.NewAggregateStrategy(caller, spec)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", errDeterministicSeed, err)
	}
	expected := map[string][]dex.Protocol{queryID: {dex.Protocol(protocol)}}
	infos, _, err := strategy.GetPoolInfo(ctx, []string{queryID}, dex.WithExpectProtocolMap(expected))
	if err != nil {
		return nil, err
	}
	if len(infos) == 0 {
		return nil, fmt.Errorf("%w: %s (%s) pool info not found on-chain", errDeterministicSeed, queryID, protocol)
	}
	return infos[0], nil
}

func balancePoolSpec(chainType evm.ChainType, protocol, locator string) (dex.PoolInfoSpec, error) {
	addresses := map[evm.ChainType]string{chainType: locator}
	switch protocol {
	case protocolCurve:
		if _, ok := curvemetaregistry.DefaultMetaRegistry(chainType); !ok && locator != "" {
			return curvemetaregistry.NewPoolInfoSpec(chainType, curvemetaregistry.WithMetaRegistries(addresses)), nil
		}
		return curvemetaregistry.NewPoolInfoSpec(chainType), nil
	case protocolCurveStableSwapNG:
		if _, ok := stableswapng.DefaultFactory(chainType); !ok && locator != "" {
			return stableswapng.NewPoolInfoSpec(chainType, stableswapng.WithFactories(addresses)), nil
		}
		return stableswapng.NewPoolInfoSpec(chainType), nil
	case protocolCurveTwoCryptoNG:
		if _, ok := twocryptong.DefaultFactory(chainType); !ok && locator != "" {
			return twocryptong.NewPoolInfoSpec(chainType, twocryptong.WithFactories(addresses)), nil
		}
		return twocryptong.NewPoolInfoSpec(chainType), nil
	case protocolCurveTriCryptoNG:
		if _, ok := tricryptong.DefaultFactory(chainType); !ok && locator != "" {
			return tricryptong.NewPoolInfoSpec(chainType, tricryptong.WithFactories(addresses)), nil
		}
		return tricryptong.NewPoolInfoSpec(chainType), nil
	case protocolBalancerV2:
		if _, ok := balancerv2.DefaultVault(chainType); !ok && locator != "" {
			return balancerv2.NewPoolInfoSpec(chainType, balancerv2.WithVaults(addresses)), nil
		}
		return balancerv2.NewPoolInfoSpec(chainType), nil
	case protocolBalancerV3:
		if _, ok := balancerv3.DefaultVault(chainType); !ok && locator != "" {
			return balancerv3.NewPoolInfoSpec(chainType, balancerv3.WithVaults(addresses)), nil
		}
		return balancerv3.NewPoolInfoSpec(chainType), nil
	default:
		return nil, fmt.Errorf("%w: unsupported balance protocol %q", errDeterministicSeed, protocol)
	}
}

func (pool PoolSeed) dexLocator(isTron bool) string {
	if pool.Hint != nil && pool.Meta == nil && normalize(pool.Hint.Protocol) == pool.Protocol {
		address := rpc.ToEVMHexAddress(isTron, pool.Hint.DexAddress)
		if common.IsHexAddress(address) {
			return address
		}
	}
	if pool.Meta != nil && pool.Meta.SnapshotHash != "" {
		switch pool.Protocol {
		case protocolCurve:
			var md curve.PoolMetadata
			if err := json.Unmarshal(pool.Meta.Metadata, &md); err == nil {
				return rpc.ToEVMHexAddress(isTron, md.RegistryAddress)
			}
		case protocolBalancerV2, protocolBalancerV3:
			return rpc.ToEVMHexAddress(isTron, pool.Meta.Vault)
		}
	}
	return ""
}

func (pool PoolSeed) queryID(isTron bool) string {
	id := rpc.ToEVMHexAddress(isTron, pool.PoolID)
	if dex.IsBytes32PoolID(id) {
		return id
	}
	var address string
	switch {
	case pool.Meta != nil && pool.Meta.SnapshotHash != "":
		address = rpc.ToEVMHexAddress(isTron, pool.Meta.PoolAddress)
	case pool.Meta == nil && pool.Hint != nil && normalize(pool.Hint.Protocol) == pool.Protocol:
		address = rpc.ToEVMHexAddress(isTron, pool.Hint.PoolAddress)
	}
	if common.IsHexAddress(address) && (!common.IsHexAddress(id) || common.HexToAddress(id) == common.HexToAddress(address)) {
		return address
	}
	return id
}

func poolInfoFromMeta(queryID, protocol string, meta model.PoolMeta, isTron bool) dex.PoolInfo {
	if len(meta.Tokens) < 2 {
		return nil
	}
	tokens := make([]string, len(meta.Tokens))
	for i, t := range meta.Tokens {
		tokens[i] = rpc.ToEVMHexAddress(isTron, t)
	}
	if protocol == protocolBalancerV2 || protocol == protocolBalancerV3 {
		var md balancer.PoolMetadata
		if len(meta.Metadata) > 0 {
			_ = json.Unmarshal(meta.Metadata, &md)
		}
		vault := rpc.ToEVMHexAddress(isTron, firstNonEmpty(md.VaultAddress, meta.Vault))
		poolAddr := rpc.ToEVMHexAddress(isTron, firstNonEmpty(md.PoolAddress, meta.PoolAddress))
		factory := rpc.ToEVMHexAddress(isTron, md.FactoryAddress)
		if vault == "" || poolAddr == "" {
			return nil
		}
		return balancer.NewBasePoolInfo(queryID, dex.Protocol(protocol), vault, poolAddr, factory, tokens)
	}
	var md curve.PoolMetadata
	if len(meta.Metadata) > 0 {
		_ = json.Unmarshal(meta.Metadata, &md)
	}
	underlying := make([]string, len(md.UnderlyingTokens))
	for i, u := range md.UnderlyingTokens {
		underlying[i] = rpc.ToEVMHexAddress(isTron, u)
	}
	if len(underlying) == 0 && len(meta.BaseTokens) > 0 {
		underlying = make([]string, len(meta.BaseTokens))
		for i, u := range meta.BaseTokens {
			underlying[i] = rpc.ToEVMHexAddress(isTron, u)
		}
	}
	lpToken := rpc.ToEVMHexAddress(isTron, firstNonEmpty(md.LPToken, meta.BasePool))
	isMeta := md.Meta || meta.Metapool
	if md.FactoryAddress != "" {
		return curve.NewFactoryPoolInfo(queryID, dex.Protocol(protocol), rpc.ToEVMHexAddress(isTron, md.FactoryAddress), tokens, underlying, lpToken, isMeta)
	}
	if md.RegistryAddress != "" {
		return curve.NewBasePoolInfo(queryID, rpc.ToEVMHexAddress(isTron, md.RegistryAddress), tokens, underlying, lpToken, isMeta)
	}
	return nil
}

func poolMetaFromInfo(info dex.PoolInfo, height int64, hash string, isTron bool) model.PoolMeta {
	rawTokens := info.Tokens()
	tokens := make([]string, len(rawTokens))
	for i, t := range rawTokens {
		tokens[i] = rpc.FromEVMHexAddress(isTron, t)
	}
	meta := model.PoolMeta{
		Protocol:       string(info.Protocol()),
		PoolAddress:    rpc.FromEVMHexAddress(isTron, info.DexAddress()),
		Tokens:         tokens,
		SnapshotHeight: height,
		SnapshotHash:   hash,
	}
	if withMeta, ok := info.(dex.PoolInfoWithMetadata); ok {
		if encoded, err := json.Marshal(withMeta.PoolMetadata()); err == nil {
			meta.Metadata = encoded
		}
	}
	switch typed := info.(type) {
	case curve.PoolInfo:
		meta.PoolAddress = rpc.FromEVMHexAddress(isTron, typed.PoolID())
		meta.Metapool = typed.IsMeta()
		meta.BasePool = rpc.FromEVMHexAddress(isTron, typed.LPToken())
		for _, u := range typed.UnderlyingTokens() {
			meta.BaseTokens = append(meta.BaseTokens, rpc.FromEVMHexAddress(isTron, u))
		}
	case balancer.PoolInfo:
		meta.Vault = rpc.FromEVMHexAddress(isTron, typed.VaultAddress())
		meta.PoolAddress = rpc.FromEVMHexAddress(isTron, typed.PoolAddress())
	}
	return meta
}

func balancePoolFromOMB(balances dex.PoolBalances, height int64, hash string, isTron bool) model.BalancePool {
	tokens := make([]string, len(balances.Tokens))
	for i, t := range balances.Tokens {
		tokens[i] = rpc.FromEVMHexAddress(isTron, t)
	}
	out := model.BalancePool{
		Protocol:       string(balances.Protocol),
		PoolAddress:    rpc.FromEVMHexAddress(isTron, balances.PoolAddress),
		SnapshotHeight: height,
		SnapshotHash:   hash,
		Tokens:         tokens,
		Balances:       bigIntStrings(balances.Balances),
		Curve:          string(balances.Curve),
		Reason:         balances.Reason,
		Fee:            bigIntString(balances.Fee),
		DynamicFee:     balances.DynamicFee,
		Weights:        bigIntStrings(balances.Weights),
		Amp:            bigIntString(balances.Amp),
		AmpPrecision:   bigIntString(balances.AmpPrecision),
		Rates:          bigIntStrings(balances.Rates),
	}
	for _, l := range balances.Ladders {
		if l.In < 0 || l.Out < 0 {
			continue
		}
		out.Ladders = append(out.Ladders, model.QuoteLadder{
			In:      l.In,
			Out:     l.Out,
			Amounts: bigIntStrings(l.Amounts),
			Quotes:  bigIntStrings(l.Quotes),
		})
	}
	if len(out.Ladders) > 0 {
		out.LadderHeight = height
	}
	for _, d := range balances.Derived {
		underlyings := make([]string, len(d.Underlyings))
		for i, u := range d.Underlyings {
			underlyings[i] = rpc.FromEVMHexAddress(isTron, u)
		}
		out.Derived = append(out.Derived, model.DerivedRate{
			Token:       rpc.FromEVMHexAddress(isTron, d.Token),
			Underlyings: underlyings,
			Rate:        bigIntString(d.Rate),
		})
	}
	return out
}

func bigIntString(v *big.Int) string {
	if v == nil {
		return ""
	}
	return v.String()
}

func bigIntStrings(values []*big.Int) []string {
	if len(values) == 0 {
		return nil
	}
	out := make([]string, len(values))
	for i, v := range values {
		out[i] = bigIntString(v)
	}
	return out
}

func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if v != "" {
			return v
		}
	}
	return ""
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

type countingCaller struct {
	inner  evmsdk.ContractCaller
	calls  atomic.Int64
	budget int
}

func (c *countingCaller) CallContract(ctx context.Context, requests []evmsdk.RPCCallReq) ([]evmsdk.RPCCallResp, error) {
	for {
		spent := c.calls.Load()
		needed := spent + int64(len(requests))
		if c.budget >= 0 && needed > int64(c.budget) {
			return nil, ErrDefer
		}
		if c.calls.CompareAndSwap(spent, needed) {
			break
		}
	}
	responses, err := c.inner.CallContract(ctx, requests)
	if err != nil {
		return nil, seedRPCError(err)
	}
	return responses, nil
}
