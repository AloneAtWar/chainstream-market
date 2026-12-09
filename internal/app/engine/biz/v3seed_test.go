package biz

import (
	"context"
	"encoding/json"
	"errors"
	"math/big"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/AloneAtWar/chainstream-market/internal/pkg/model"
	"github.com/AloneAtWar/chainstream-market/internal/pkg/rpc"
	streamv1 "github.com/AloneAtWar/chainstream-market/proto/stream/v1"
	"github.com/AloneAtWar/oh-my-blockchain/chain/evm"
	uniswapv3 "github.com/AloneAtWar/oh-my-blockchain/chain/evm/feature/dex/protocol/uniswap/v3"
	evmsdk "github.com/AloneAtWar/oh-my-blockchain/chain/evm/sdk"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/common/hexutil"
	"github.com/ethereum/go-ethereum/crypto"
)

func TestStampBlockHashClearsTheHeightOnEveryCall(t *testing.T) {
	requests := []evmsdk.RPCCallReq{
		{Address: "0xpool", Calldata: "aa", BlockHeight: 100, Read: evmsdk.StateRead{QueryAt: 100}},
		{Address: "0xpool", Calldata: "bb", BlockHeight: 101},
	}
	stampBlockHash(requests, "0xabc")
	for index, request := range requests {
		if request.BlockHash != "0xabc" || request.BlockHeight != 0 || !request.Read.IsZero() {
			t.Fatalf("request %d = %+v", index, request)
		}
	}
}

type recordingCaller struct {
	batches [][]evmsdk.RPCCallReq
}

func (caller *recordingCaller) CallContract(_ context.Context, requests []evmsdk.RPCCallReq) ([]evmsdk.RPCCallResp, error) {
	copied := append([]evmsdk.RPCCallReq(nil), requests...)
	caller.batches = append(caller.batches, copied)
	responses := make([]evmsdk.RPCCallResp, len(requests))
	for index := range responses {
		responses[index].Success = true
		responses[index].ReturnData = []byte{0}
	}
	return responses, nil
}

func TestHashCallerStampsEachRound(t *testing.T) {
	inner := &recordingCaller{}
	caller := hashCaller{inner: inner, hash: "0xround"}
	if _, err := caller.CallContract(context.Background(), []evmsdk.RPCCallReq{{Address: "0x1", BlockHeight: 9}}); err != nil {
		t.Fatalf("CallContract() error = %v", err)
	}
	if _, err := caller.CallContract(context.Background(), []evmsdk.RPCCallReq{{Address: "0x2", BlockHeight: 8}, {Address: "0x3"}}); err != nil {
		t.Fatalf("CallContract() second error = %v", err)
	}
	if len(inner.batches) != 2 || len(inner.batches[1]) != 2 {
		t.Fatalf("batches = %+v", inner.batches)
	}
	for _, batch := range inner.batches {
		for _, request := range batch {
			if request.BlockHash != "0xround" || request.BlockHeight != 0 {
				t.Fatalf("request = %+v", request)
			}
		}
	}
}

func TestV3ReadDoesNotStartWhenTheBudgetCannotPayTheFirstCalls(t *testing.T) {
	if v3ReadStarts(1) {
		t.Fatal("budget 1 started the head and pool-key calls")
	}
	if !v3ReadStarts(minV3SyncCalls) || !v3ReadStarts(-1) {
		t.Fatal("a budget that can pay the opening calls was refused")
	}
}

func TestBitmapWordsOfSpacingOneExceedsTheSyncBudget(t *testing.T) {
	words, err := BitmapWords(1)
	if err != nil {
		t.Fatalf("BitmapWords(1) error = %v", err)
	}
	if words < 6900 {
		t.Fatalf("BitmapWords(1) = %d, want at least 6900", words)
	}
	if budget := 256; words <= budget {
		t.Fatalf("spacing 1 fits in the default sync budget of %d", budget)
	}
}

type v3RPCCall struct {
	ID     int               `json:"id"`
	Method string            `json:"method"`
	Params []json.RawMessage `json:"params"`
}

type v3RPCNode struct {
	server        *httptest.Server
	pool          string
	hash          string
	slot0         string
	slot0Calldata string
	keyResults    map[string]string
	failSlot0     bool
	mu            sync.Mutex
	ethCalls      int
	bitmapCalls   int
	requestsSeen  []string
}

func newV3RPCNode(t *testing.T, failSlot0 bool) *v3RPCNode {
	t.Helper()
	pool := "0x6666666666666666666666666666666666666666"
	node := &v3RPCNode{
		pool: pool, hash: "0x" + strings.Repeat("a", 64), failSlot0: failSlot0,
		keyResults: make(map[string]string),
	}
	keyCalls, err := uniswapv3.BuildPoolKeyCalldatas([]string{pool}, 0)
	if err != nil {
		t.Fatalf("BuildPoolKeyCalldatas() error = %v", err)
	}
	word := func(value *big.Int) []byte { return common.LeftPadBytes(value.Bytes(), 32) }
	address := func(value string) []byte { return common.LeftPadBytes(common.HexToAddress(value).Bytes(), 32) }
	results := [][]byte{
		address("0x7777777777777777777777777777777777777777"),
		address("0x8888888888888888888888888888888888888888"),
		address("0x9999999999999999999999999999999999999999"),
		word(big.NewInt(3000)),
		word(big.NewInt(60)),
	}
	for index, call := range keyCalls[0] {
		node.keyResults[call.Calldata] = hexutil.Encode(results[index])
	}
	slot0Calls, err := uniswapv3.BuildSlot0Calldatas([]string{pool}, 0)
	if err != nil {
		t.Fatalf("BuildSlot0Calldatas() error = %v", err)
	}
	sqrt, ok := new(big.Int).SetString(clSqrtAt(-269400), 10)
	if !ok {
		t.Fatal("invalid test sqrt price")
	}
	slot0 := make([]byte, 7*32)
	copy(slot0[32-len(sqrt.Bytes()):32], sqrt.Bytes())
	slot0[len(slot0)-1] = 1
	node.slot0 = hexutil.Encode(slot0)
	node.slot0Calldata = slot0Calls[0][0].Calldata
	node.keyResults[node.slot0Calldata] = node.slot0
	node.server = httptest.NewServer(http.HandlerFunc(node.serve))
	t.Cleanup(node.server.Close)
	return node
}

func (node *v3RPCNode) serve(writer http.ResponseWriter, request *http.Request) {
	var calls []v3RPCCall
	if err := json.NewDecoder(request.Body).Decode(&calls); err != nil {
		http.Error(writer, err.Error(), http.StatusBadRequest)
		return
	}
	replies := make([]map[string]any, len(calls))
	for index, call := range calls {
		reply := map[string]any{"jsonrpc": "2.0", "id": call.ID}
		switch call.Method {
		case "eth_getBlockByNumber":
			reply["result"] = map[string]any{
				"number": "0x64", "hash": node.hash, "timestamp": "0x1",
				"parentHash": "0x" + strings.Repeat("0", 64), "gasUsed": "0x0", "gasLimit": "0x0", "transactions": []any{},
			}
		case "eth_call":
			var target struct {
				Data string `json:"data"`
			}
			_ = json.Unmarshal(call.Params[0], &target)
			calldata := strings.TrimPrefix(target.Data, "0x")
			node.mu.Lock()
			node.ethCalls++
			node.requestsSeen = append(node.requestsSeen, calldata)
			node.mu.Unlock()
			if result, ok := node.keyResults[calldata]; ok {
				if node.failSlot0 && calldata == node.slot0Calldata {
					reply["error"] = map[string]any{"code": 3, "message": "execution reverted"}
				} else {
					reply["result"] = result
				}
			} else {
				node.mu.Lock()
				node.bitmapCalls++
				node.mu.Unlock()
				reply["result"] = hexutil.Encode(make([]byte, 32))
			}
		default:
			reply["error"] = map[string]any{"code": -32601, "message": "method not found"}
		}
		replies[index] = reply
	}
	writer.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(writer).Encode(replies)
}

func (node *v3RPCNode) counts() (ethCalls, bitmapCalls int) {
	node.mu.Lock()
	defer node.mu.Unlock()
	return node.ethCalls, node.bitmapCalls
}

func (node *v3RPCNode) client(t *testing.T) *rpc.Client {
	t.Helper()
	client, err := rpc.New(rpc.Options{URL: node.server.URL, BatchSize: 1000})
	if err != nil {
		t.Fatalf("rpc.New() error = %v", err)
	}
	return client
}

func TestV3Slot0FailureDoesNotChargeUnreadBitmapWords(t *testing.T) {
	node := newV3RPCNode(t, true)
	seeder := NewV3Seeder(node.client(t))
	read, err := seeder.Read(context.Background(), PoolSeed{PoolID: node.pool}, 1000)
	if err == nil {
		t.Fatal("Read() with a failed slot0 error = nil")
	}
	ethCalls, bitmapCalls := node.counts()
	if read.Calls != 7 || ethCalls != 6 || read.Calls != ethCalls+1 {
		t.Fatalf("SeedRead.Calls = %d, eth_calls = %d; want 7 and 6 plus one head read", read.Calls, ethCalls)
	}
	if bitmapCalls != 0 {
		t.Fatalf("slot0 failure sent %d bitmap calls", bitmapCalls)
	}
}

func TestV3SuccessfulReadCountsHeadPoolKeySlot0AndBitmapCalls(t *testing.T) {
	node := newV3RPCNode(t, false)
	seeder := NewV3Seeder(node.client(t))
	read, err := seeder.Read(context.Background(), PoolSeed{PoolID: node.pool}, 1000)
	if err != nil {
		t.Fatalf("Read() error = %v", err)
	}
	words, err := BitmapWords(60)
	if err != nil {
		t.Fatalf("BitmapWords(60) error = %v", err)
	}
	ethCalls, bitmapCalls := node.counts()
	want := 1 + 5 + 1 + words
	if read.Calls != want || ethCalls != want-1 || read.Calls != ethCalls+1 {
		t.Fatalf("SeedRead.Calls = %d, eth_calls = %d, bitmap = %d; want %d, %d, %d",
			read.Calls, ethCalls, bitmapCalls, want, want-1, words)
	}
	if bitmapCalls != words {
		t.Fatalf("bitmap calls = %d, want %d", bitmapCalls, words)
	}
	if read.Height != 100 || read.Hash != node.hash || read.Fee != 3000 {
		t.Fatalf("successful read = %+v", read)
	}
}

const (
	seedTestAddress = "0x6666666666666666666666666666666666666666"
	seedTestCoin0   = "0x7777777777777777777777777777777777777777"
	seedTestCoin1   = "0x8888888888888888888888888888888888888888"
)

type seedRPCFixture struct {
	mu             sync.Mutex
	height         int64
	results        map[string][]byte
	batches        [][]string
	firstSelector  string
	firstCalls     int
	headMoves      int
	driftAttempts  int
	movedInAttempt bool
	tron           bool
	unpinned       []string
}

func (f *seedRPCFixture) client(t *testing.T, chain evm.ChainType) *rpc.Client {
	t.Helper()
	f.height = 100
	f.tron = chain == evm.TRON
	server := httptest.NewServer(http.HandlerFunc(f.serve))
	t.Cleanup(server.Close)
	client, err := rpc.New(rpc.Options{URL: server.URL, ChainID: uint64(chain), BatchSize: 1000, BatchConcurrency: 1})
	if err != nil {
		t.Fatal(err)
	}
	return client
}

func (f *seedRPCFixture) serve(writer http.ResponseWriter, request *http.Request) {
	var calls []v3RPCCall
	if err := json.NewDecoder(request.Body).Decode(&calls); err != nil {
		http.Error(writer, err.Error(), http.StatusBadRequest)
		return
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	responses := make([]map[string]any, len(calls))
	var batch []string
	for i, call := range calls {
		reply := map[string]any{"jsonrpc": "2.0", "id": call.ID}
		switch call.Method {
		case "eth_getBlockByNumber":
			reply["result"] = map[string]any{
				"number": hexutil.EncodeUint64(uint64(f.height)), "hash": seedTestHash(f.height),
				"timestamp": "0x1", "parentHash": seedTestHash(f.height - 1),
				"gasUsed": "0x0", "gasLimit": "0x0", "transactions": []any{},
			}
		case "eth_call":
			var target struct {
				Data string `json:"data"`
			}
			if len(call.Params) < 2 || json.Unmarshal(call.Params[0], &target) != nil || len(target.Data) < 10 {
				http.Error(writer, "invalid eth_call", http.StatusBadRequest)
				return
			}
			if f.tron {
				if string(call.Params[1]) != `"latest"` {
					f.unpinned = append(f.unpinned, string(call.Params[1]))
				}
			} else {
				var point struct {
					BlockHash string `json:"blockHash"`
				}
				if json.Unmarshal(call.Params[1], &point) != nil || point.BlockHash != seedTestHash(100) {
					f.unpinned = append(f.unpinned, string(call.Params[1]))
				}
			}
			selector := target.Data[:10]
			batch = append(batch, selector)
			if selector == f.firstSelector {
				f.firstCalls++
				f.movedInAttempt = false
			}
			if selector == seedSelector("tickBitmap(int16)") && !f.movedInAttempt && f.headMoves < f.driftAttempts {
				f.height++
				f.headMoves++
				f.movedInAttempt = true
			}
			if result, ok := f.results[selector]; ok {
				reply["result"] = hexutil.Encode(result)
			} else {
				reply["error"] = map[string]any{"code": 3, "message": "execution reverted"}
			}
		default:
			reply["error"] = map[string]any{"code": -32601, "message": "method not found"}
		}
		responses[i] = reply
	}
	if len(batch) > 0 {
		f.batches = append(f.batches, batch)
	}
	writer.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(writer).Encode(responses)
}

func seedTestHash(height int64) string {
	return common.BigToHash(big.NewInt(height)).Hex()
}

func seedSelector(signature string) string {
	return hexutil.Encode(crypto.Keccak256([]byte(signature))[:4])
}

func seedWords(values ...int64) []byte {
	var out []byte
	for _, value := range values {
		out = append(out, common.LeftPadBytes(big.NewInt(value).Bytes(), 32)...)
	}
	return out
}

func seedAddressWord(address string) []byte {
	return common.LeftPadBytes(common.HexToAddress(address).Bytes(), 32)
}

func seedCoinWords() []byte {
	return append(seedAddressWord(seedTestCoin0), seedAddressWord(seedTestCoin1)...)
}

func seedResults(methods map[string][]byte) map[string][]byte {
	results := make(map[string][]byte, len(methods))
	for method, result := range methods {
		results[seedSelector(method)] = result
	}
	return results
}

func seedSqrtWord() []byte {
	return common.LeftPadBytes(new(big.Int).Lsh(big.NewInt(1), 96).Bytes(), 32)
}

func seedV3Fixture(pancake bool) map[string][]byte {
	slot0 := append(seedSqrtWord(), seedWords(0, 0, 0, 0, 0, 1)...)
	if pancake {
		slot0 = append(seedSqrtWord(), seedWords(0, 0, 0, 0, 1<<16, 1)...)
	}
	return seedResults(map[string][]byte{
		"factory()":         seedAddressWord(seedTestAddress),
		"token0()":          seedAddressWord(seedTestCoin0),
		"token1()":          seedAddressWord(seedTestCoin1),
		"fee()":             seedWords(3000),
		"tickSpacing()":     seedWords(60),
		"slot0()":           slot0,
		"tickBitmap(int16)": seedWords(0),
	})
}

func seedBalancerV3Data() []byte {
	coins := append(seedWords(2), seedCoinWords()...)
	tokenInfo := seedWords(2, 0, 0, 0, 0, 0, 0)
	balances := seedWords(2, 10_000, 20_000)
	rates := seedWords(2, 1_000_000_000_000_000_000, 1_000_000_000_000_000_000)
	scaling := seedWords(2, 1, 1)
	fields := [][]byte{coins, tokenInfo, balances, balances, rates, scaling}
	data := seedWords(32, 0)
	offset := 7 * 32
	for _, field := range fields {
		data = append(data, seedWords(int64(offset))...)
		offset += len(field)
	}
	for _, field := range fields {
		data = append(data, field...)
	}
	return data
}

func TestMultiProtocolSeederPinsAllRounds(t *testing.T) {
	uniswapKey := append(seedCoinWords(), seedWords(3000, 60, 0)...)
	pancakeKey := append(seedCoinWords(), seedWords(0)...)
	pancakeKey = append(pancakeKey, seedAddressWord("0xa0ffb9c1ce1fe56963b0321b32e7a0302114058b")...)
	pancakeKey = append(pancakeKey, seedWords(3000, 60<<16)...)
	v4slot := append(seedSqrtWord(), seedWords(0, 0, 3000)...)
	poolID := "0x" + strings.Repeat("a", 64)
	tests := []struct {
		protocol string
		chain    evm.ChainType
		id       string
		results  map[string][]byte
		first    string
		last     string
	}{
		{protocolUniswapV4, evm.Ethereum, poolID, seedResults(map[string][]byte{
			"poolKeys(bytes25)": uniswapKey, "getSlot0(bytes32)": v4slot, "getTickBitmap(bytes32,int16)": seedWords(0),
		}), "poolKeys(bytes25)", "getTickBitmap(bytes32,int16)"},
		{protocolPancakeswapV4, evm.BNBChain, poolID, seedResults(map[string][]byte{
			"poolIdToPoolKey(bytes32)": pancakeKey, "getSlot0(bytes32)": v4slot, "getPoolBitmapInfo(bytes32,int16)": seedWords(0),
		}), "poolIdToPoolKey(bytes32)", "getPoolBitmapInfo(bytes32,int16)"},
		{protocolPancakeswapV3, evm.BNBChain, seedTestAddress, seedV3Fixture(true), "factory()", "tickBitmap(int16)"},
		{protocolCurveTwoCryptoNG, evm.Ethereum, seedTestAddress, seedResults(map[string][]byte{
			"get_coins(address)": seedCoinWords(), "balances(uint256)": seedWords(1_000_000_000),
			"fee()": seedWords(4_000_000), "get_dy(uint256,uint256,uint256)": seedWords(100),
		}), "get_coins(address)", "get_dy(uint256,uint256,uint256)"},
		{protocolBalancerV2, evm.Ethereum, seedTestAddress + strings.Repeat("0", 24), seedResults(map[string][]byte{
			"getPool(bytes32)":       append(seedAddressWord(seedTestAddress), seedWords(0)...),
			"getPoolTokens(bytes32)": append(append(seedWords(96, 192, 100, 2), seedCoinWords()...), seedWords(2, 10_000, 20_000)...),
			"getNormalizedWeights()": seedWords(32, 2, 500_000_000_000_000_000, 500_000_000_000_000_000),
		}), "getPool(bytes32)", "getNormalizedWeights()"},
		{protocolBalancerV3, evm.Ethereum, seedTestAddress, seedResults(map[string][]byte{
			"isPoolRegistered(address)": seedWords(1),
			"getPoolTokens(address)":    append(seedWords(32, 2), seedCoinWords()...),
			"getPoolData(address)":      seedBalancerV3Data(),
			"getNormalizedWeights()":    seedWords(32, 2, 500_000_000_000_000_000, 500_000_000_000_000_000),
		}), "isPoolRegistered(address)", "getPoolData(address)"},
	}
	for _, tc := range tests {
		t.Run(tc.protocol, func(t *testing.T) {
			node := &seedRPCFixture{results: tc.results}
			seeder := NewV3Seeder(node.client(t, tc.chain))
			pool := PoolSeed{PoolID: tc.id, Protocol: tc.protocol, LadderIntervalBlocks: 10}
			read, err := seeder.Read(t.Context(), pool, -1)
			if err != nil || read.Hash != seedTestHash(100) || read.Protocol != tc.protocol || read.Meta == nil {
				t.Fatalf("seed at pinned head = %+v, %v", read, err)
			}
			node.mu.Lock()
			firstRound, lastRound := -1, -1
			for i, batch := range node.batches {
				for _, selector := range batch {
					switch selector {
					case seedSelector(tc.first):
						firstRound = i
					case seedSelector(tc.last):
						lastRound = i
					}
				}
			}
			unpinned := append([]string(nil), node.unpinned...)
			node.mu.Unlock()
			if len(unpinned) > 0 || firstRound < 0 || lastRound <= firstRound {
				t.Fatalf("static round %d, later round %d, unpinned requests %v", firstRound, lastRound, unpinned)
			}

			limited := &seedRPCFixture{results: tc.results}
			seeder = NewV3Seeder(limited.client(t, tc.chain))
			deferred, err := seeder.Read(t.Context(), pool, read.Calls-1)
			if !errors.Is(err, ErrDefer) || deferred.Calls >= read.Calls || deferred.Meta != nil || deferred.Balance != nil {
				t.Fatalf("limited read = %+v, %v, full read cost %d", deferred, err, read.Calls)
			}
		})
	}
}

func TestTronSeederRetriesAfterRoundTwoAndFailsOpenOnExhaustion(t *testing.T) {
	for _, tries := range []int{1, 3} {
		node := &seedRPCFixture{
			results: seedV3Fixture(false), firstSelector: seedSelector("factory()"), driftAttempts: tries,
		}
		seeder := NewV3Seeder(node.client(t, evm.TRON))
		if tries == 1 {
			read, err := seeder.Read(t.Context(), PoolSeed{PoolID: seedTestAddress}, -1)
			words, wordsErr := BitmapWords(60)
			if err != nil || wordsErr != nil || read.Height != 101 || read.Hash != seedTestHash(101) || read.Calls != 6+words {
				t.Fatalf("accepted TRON read = %+v, %v, want height 101 and %d calls", read, err, 6+words)
			}
		} else {
			p := newTestProcessor(t)
			useLiquidity(t, p, LiquidityConfig{Mode: LiquidityActive, CutoverHeight: 100, Seeder: seeder})
			block := testBlock(100, 0, clSwap(seedTestAddress, clSqrtAt(0), "100", "0"))
			block.BlockHash = seedTestHash(100)
			if _, err := p.Apply(t.Context(), block); err != nil {
				t.Fatal(err)
			}
			pending, ok := p.pending.get(seedTestAddress)
			if !ok || pending.Attempts != 1 || len(p.poolMeta.values) != 0 || len(p.clamm.values) != 0 || len(p.pendingFuture) != 0 {
				t.Fatalf("unstable read installed state or lost retry: %+v, %t", pending, ok)
			}
		}
		node.mu.Lock()
		firstCalls, headMoves := node.firstCalls, node.headMoves
		unpinned := append([]string(nil), node.unpinned...)
		node.mu.Unlock()
		if firstCalls != min(tries+1, 3) || headMoves != tries || len(unpinned) > 0 {
			t.Fatalf("TRON attempts = %d, head moves = %d, unexpected block arguments = %v", firstCalls, headMoves, unpinned)
		}
	}
}

func TestCurveHintVerifiesPricingMetadataAndUsesReadHeightForLadders(t *testing.T) {
	node := &seedRPCFixture{results: seedResults(map[string][]byte{
		"get_coins(address)": seedCoinWords(), "balances(uint256)": seedWords(1_000_000_000),
		"fee()": seedWords(4_000_000), "get_dy(uint256,uint256,uint256)": seedWords(100),
	})}
	seeder := NewV3Seeder(node.client(t, evm.Ethereum))
	p := newTestProcessor(t)
	const id = "curve-hint-id"
	hints := &stubHintStore{hints: map[string]PoolHint{id: {
		PoolID: id, PoolAddress: seedTestAddress, Protocol: protocolCurveTwoCryptoNG,
		Metadata: []byte(`{"Meta": true, "UnderlyingTokens": ["0xorphan"]}`),
	}}}
	useLiquidity(t, p, LiquidityConfig{Mode: LiquidityActive, Seeder: seeder, PoolHints: hints, ChainID: 1,
		LadderIntervalBlocks: 10, Ranges: []HeightRange{{Protocol: protocolCurveTwoCryptoNG, From: 80}}})
	old := balanceTestRead(id, protocolCurveTwoCryptoNG, 90, seedTestHash(90))
	old.Balance.LadderHeight = 90
	p.balances.set(90, id, *old.Balance)
	b := testBlock(99, 0)
	b.BalancePoolsTouched = []*streamv1.TouchedPool{{PoolId: id, Protocol: protocolCurveTwoCryptoNG}}
	if _, err := p.Apply(t.Context(), b); err != nil {
		t.Fatal(err)
	}
	if len(p.poolMeta.values) != 0 || len(p.pendingFuture[100]) != 1 {
		t.Fatal("expected an on-chain read parked for height 100")
	}
	canonical := testBlock(100, 12)
	canonical.BlockHash = seedTestHash(100)
	if _, err := p.Apply(t.Context(), canonical); err != nil {
		t.Fatal(err)
	}
	meta, ok := p.poolMeta.get(id)
	balance, hasBalance := p.balances.get(id)
	if !ok || !hasBalance || meta.PoolAddress != seedTestAddress || meta.SnapshotHash != seedTestHash(100) ||
		len(meta.Tokens) != 2 || meta.Tokens[0] != seedTestCoin0 || meta.Tokens[1] != seedTestCoin1 || meta.Metapool ||
		strings.Contains(string(meta.Metadata), "0xorphan") || !slices.Equal(meta.BaseTokens, meta.Tokens) ||
		balance.Curve != model.CurveCrypto || balance.LadderHeight != 100 || len(balance.Ladders) == 0 {
		t.Fatalf("installed meta = %+v, balance = %+v", meta, balance)
	}
}

func TestDeterministicSeedingFailuresLeaveCircuitAvailable(t *testing.T) {
	node := newV3RPCNode(t, false)
	seeder := NewV3Seeder(node.client(t))
	for _, protocol := range []string{protocolUniswapV4, protocolCurve, "suncurve"} {
		_, err := seeder.Read(t.Context(), PoolSeed{PoolID: node.pool, Protocol: protocol}, 256)
		if !errors.Is(err, errDeterministicSeed) || isCircuitTrippingError(err) {
			t.Fatalf("%s error = %v, want deterministic failure", protocol, err)
		}
	}
	if ethCalls, _ := node.counts(); ethCalls != 0 {
		t.Fatalf("deterministic rejects sent %d calls", ethCalls)
	}
	p := newTestProcessor(t)
	useLiquidity(t, p, LiquidityConfig{Mode: LiquidityActive, Seeder: seeder, Ranges: []HeightRange{{From: 100}}})
	b := testBlock(100, 0, clSwap(node.pool, clSqrtAt(0), "100", "0"))
	b.BlockHash = node.hash
	for _, id := range []string{"0xmissing-a", "0xmissing-b", "0xmissing-c"} {
		b.BalancePoolsTouched = append(b.BalancePoolsTouched, &streamv1.TouchedPool{PoolId: id, Protocol: protocolCurve})
	}
	if _, err := p.Apply(t.Context(), b); err != nil {
		t.Fatal(err)
	}
	if record, ok := p.clamm.get(node.pool); !ok || record.SnapshotHash != node.hash || p.circuitFailures != 0 || p.circuitOpenUntil != 0 {
		t.Fatalf("healthy pool could not seed: record %+v, circuit failures %d", record, p.circuitFailures)
	}
	for _, pool := range b.BalancePoolsTouched {
		read, ok := p.pending.get(pool.PoolId)
		if !ok || read.Attempts != 1 || read.NextRetryHeight != 102 {
			t.Fatalf("deterministic failure did not back off: %+v", read)
		}
	}
}
