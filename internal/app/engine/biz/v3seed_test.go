package biz

import (
	"context"
	"encoding/json"
	"math/big"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/AloneAtWar/chainstream-market/internal/pkg/rpc"
	uniswapv3 "github.com/AloneAtWar/oh-my-blockchain/chain/evm/feature/dex/protocol/uniswap/v3"
	evmsdk "github.com/AloneAtWar/oh-my-blockchain/chain/evm/sdk"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/common/hexutil"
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
