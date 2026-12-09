package rpc

import (
	"context"
	"encoding/json"
	"errors"
	"math/big"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/AloneAtWar/oh-my-blockchain/chain/evm"
	evmsdk "github.com/AloneAtWar/oh-my-blockchain/chain/evm/sdk"
	"github.com/ethereum/go-ethereum/common"

	"github.com/AloneAtWar/chainstream-market/internal/pkg/rpc/rpctest"
)

const (
	token   = "0x1111111111111111111111111111111111111111"
	broken  = "0x2222222222222222222222222222222222222222"
	alice   = "0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	bob     = "0xbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	blockA  = "0x000000000000000000000000000000000000000000000000000000000000000a"
	blockB  = "0x000000000000000000000000000000000000000000000000000000000000000b"
	missing = "0x000000000000000000000000000000000000000000000000000000000000dead"
)

func TestBalancesBatchesAndDecodes(t *testing.T) {
	node := rpctest.NewNode()
	defer node.Close()
	node.SetBalance(blockA, token, alice, 42)
	node.Revert(broken)
	client, err := New(Options{URL: node.URL, BatchSize: 2, Exact: true})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	balances, err := client.Balances(context.Background(), Block{Height: 10, Hash: blockA}, []BalanceQuery{
		{Token: token, Holder: alice}, {Token: token, Holder: bob}, {Token: broken, Holder: alice},
	})
	if err != nil {
		t.Fatalf("Balances() error = %v", err)
	}
	if balances[0].Amount.Int64() != 42 || balances[1].Amount.Sign() != 0 || balances[2].Amount != nil {
		t.Fatalf("balances = %v", balances)
	}
	for _, balance := range balances {
		if balance.Height != 10 || balance.Hash != blockA {
			t.Fatalf("exact balance block = (%d, %s), want (10, %s)", balance.Height, balance.Hash, blockA)
		}
	}
	if node.Calls() != 3 {
		t.Fatalf("calls = %d", node.Calls())
	}
}

func TestBalancesFailsWithoutState(t *testing.T) {
	node := rpctest.NewNode()
	defer node.Close()
	node.Missing(missing)
	client, _ := New(Options{URL: node.URL, Exact: true})
	if _, err := client.Balances(context.Background(), Block{Height: 10, Hash: missing}, []BalanceQuery{{Token: token, Holder: alice}}); err == nil {
		t.Fatal("Balances() without block state error = nil")
	}
	if _, err := client.Balances(context.Background(), Block{Height: 10, Hash: blockA}, []BalanceQuery{{Token: token, Holder: "0x12"}}); err == nil {
		t.Fatal("Balances() with a bad holder error = nil")
	}
}

func TestBalancesReportsBatchErrors(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		_, _ = writer.Write([]byte(`{"jsonrpc":"2.0","id":null,"error":{"code":-32600,"message":"batch too large"}}`)) //nolint:errcheck // test server
	}))
	defer server.Close()
	client, _ := New(Options{URL: server.URL, Exact: true})
	if _, err := client.Balances(context.Background(), Block{Height: 10, Hash: blockA}, []BalanceQuery{{Token: token, Holder: alice}}); err == nil {
		t.Fatal("Balances() against a node rejecting the batch error = nil")
	}
	if _, err := client.Balances(context.Background(), Block{Height: 10, Hash: "0xa"}, []BalanceQuery{{Token: token, Holder: alice}}); err == nil {
		t.Fatal("Balances() with a short block hash error = nil")
	}
	if _, err := New(Options{}); err == nil {
		t.Fatal("New() without url error = nil")
	}
}

func TestRateLimitFailsWithoutRetry(t *testing.T) {
	calls := 0
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		calls++
		writer.WriteHeader(http.StatusTooManyRequests)
		_, _ = writer.Write([]byte("too many requests")) //nolint:errcheck // test server
	}))
	defer server.Close()
	client, err := New(Options{URL: server.URL, FastFailRateLimit: true, Exact: true})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	_, err = client.Balances(context.Background(), Block{Height: 10, Hash: blockA}, []BalanceQuery{{Token: token, Holder: alice}})
	if !errors.Is(err, ErrRateLimited) {
		t.Fatalf("Balances() error = %v, want ErrRateLimited", err)
	}
	if calls != 1 {
		t.Fatalf("HTTP calls = %d, want 1", calls)
	}
	// A bare "429" inside revert data or a block hash must not be misclassified as rate limiting.
	if isRateLimitError(errors.New("execution reverted: 0x00429000")) {
		t.Fatal("bare 429 in hex data was misclassified as ErrRateLimited")
	}
}

func TestCallLatestDecodesRevertsAndEmptyCode(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		var calls []struct {
			ID     int   `json:"id"`
			Params []any `json:"params"`
		}
		_ = json.NewDecoder(request.Body).Decode(&calls) //nolint:errcheck // test server
		replies := make([]map[string]any, len(calls))
		for index, call := range calls {
			reply := map[string]any{"jsonrpc": "2.0", "id": call.ID}
			to := call.Params[0].(map[string]any)["to"]
			switch {
			case call.Params[1] != "latest":
				reply["error"] = map[string]any{"code": -32602, "message": "want latest"}
			case to == broken:
				reply["error"] = map[string]any{"code": 3, "message": "execution reverted"}
			case to == alice:
				reply["result"] = "0x"
			default:
				reply["result"] = "0x00ff"
			}
			replies[index] = reply
		}
		_ = json.NewEncoder(writer).Encode(replies) //nolint:errcheck // test server
	}))
	defer server.Close()
	client, _ := New(Options{URL: server.URL, BatchSize: 2})
	results, err := client.CallLatest(context.Background(), []Call{{To: token, Data: []byte{1}}, {To: broken}, {To: alice}})
	if err != nil {
		t.Fatalf("CallLatest() error = %v", err)
	}
	if len(results[0]) != 2 || results[0][1] != 0xff || results[1] != nil || results[2] != nil {
		t.Fatalf("results = %x", results)
	}
}

func TestBalancesReadsNativeBalancesWithGetEthBalance(t *testing.T) {
	const multicall = "0xca11bde05977b3631167028862be2a173976ca11"
	node := rpctest.NewNode()
	defer node.Close()
	node.SetBalance(blockA, token, alice, 42)
	node.SetBalance(blockA, multicall, alice, 7)
	client, err := New(Options{URL: node.URL, NativeBalanceContract: multicall, Exact: true})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	balances, err := client.Balances(context.Background(), Block{Height: 10, Hash: blockA}, []BalanceQuery{
		{Token: token, Holder: alice}, {Token: NativeToken, Holder: alice}, {Token: NativeToken, Holder: bob},
	})
	if err != nil {
		t.Fatalf("Balances() error = %v", err)
	}
	if balances[0].Amount.Int64() != 42 || balances[1].Amount.Int64() != 7 || balances[2].Amount.Sign() != 0 {
		t.Fatalf("balances = %v", balances)
	}
}

func TestNativeBalancesNeedAMulticallContract(t *testing.T) {
	plain, _ := New(Options{URL: "http://127.0.0.1:1"})
	if plain.NativeBalances() {
		t.Fatal("plain node NativeBalances() = true")
	}
	if _, err := plain.Balances(context.Background(), Block{Height: 10, Hash: blockA}, []BalanceQuery{{Token: NativeToken, Holder: alice}}); err == nil {
		t.Fatal("Balances() native without multicall error = nil")
	}
	for _, chainID := range []uint64{1, 56, 8453, 4663} {
		if client, _ := New(Options{URL: "http://127.0.0.1:1", ChainID: chainID}); !client.NativeBalances() {
			t.Fatalf("chain %d NativeBalances() = false", chainID)
		}
	}
}

// Latest reads run at the latest block no older than the applied one and
// report the block they ran at; a head behind the block is an error.
func TestBalancesLatestReportsTheReadBlock(t *testing.T) {
	node := rpctest.NewNode()
	defer node.Close()
	node.SetBalance(blockB, token, alice, 50)
	node.SetHead(11, blockB)
	client, err := New(Options{URL: node.URL})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	balances, err := client.Balances(context.Background(), Block{Height: 10, Hash: blockA}, []BalanceQuery{
		{Token: token, Holder: alice}, {Token: token, Holder: bob},
	})
	if err != nil {
		t.Fatalf("Balances() error = %v", err)
	}
	if balances[0].Amount.Int64() != 50 || balances[0].Height != 11 || balances[0].Hash != blockB ||
		balances[1].Amount.Sign() != 0 || balances[1].Height != 11 || balances[1].Hash != blockB {
		t.Fatalf("balances = %+v, want alice 50 read at 11 %s", balances, blockB)
	}
	for _, argument := range node.BlockArgs() {
		if argument != `{"blockHash":"`+blockB+`"}` {
			t.Fatalf("latest eth_call block argument = %s, want hash %s", argument, blockB)
		}
	}
	if _, err := client.Balances(context.Background(), Block{Height: 12, Hash: blockA}, []BalanceQuery{
		{Token: token, Holder: alice},
	}); err == nil {
		t.Fatal("Balances() for a block above the head error = nil")
	}
}

func TestLatestRetriesAppliedHeightForkMismatch(t *testing.T) {
	expected := evmsdk.BlockHead{Number: 11, Hash: common.HexToHash(blockA)}
	otherFork := evmsdk.BlockHead{Number: 11, Hash: common.HexToHash(blockB)}
	read := &tronHeadRead{heads: []evmsdk.BlockHead{otherFork, expected}}
	client := &Client{sdk: read}
	balances, err := client.Balances(context.Background(), Block{Height: 11, Hash: blockA}, []BalanceQuery{
		{Token: token, Holder: alice},
	})
	if err != nil {
		t.Fatalf("Balances() error = %v", err)
	}
	if read.calls != 1 {
		t.Fatalf("eth_call attempts = %d, want only the matching-fork read", read.calls)
	}
	if len(balances) != 1 || balances[0].Height != 11 || balances[0].Hash != blockA {
		t.Fatalf("balances = %+v, want applied block %d %s", balances, 11, blockA)
	}
}

func TestTronHoldersAreBase58AndExactIsRefused(t *testing.T) {
	if _, err := New(Options{URL: "http://127.0.0.1:1", ChainID: uint64(evm.TRON), Exact: true}); err == nil {
		t.Fatal("New() exact on TRON error = nil")
	}
	tron, err := New(Options{URL: "http://127.0.0.1:1", ChainID: uint64(evm.TRON)})
	if err != nil {
		t.Fatalf("New() TRON error = %v", err)
	}
	// TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t is USDT on TRON, 0xa614f803b6fd780986a42c78ec9c7f77e6ded13c.
	holder, err := tron.hexAddress("TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t")
	if err != nil || holder.Hex() != "0xa614f803B6FD780986A42c78Ec9c7f77e6DeD13C" {
		t.Fatalf("hexAddress() = %s, %v", holder.Hex(), err)
	}
	if _, err := tron.hexAddress("TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6T"); err == nil {
		t.Fatal("hexAddress() with a bad checksum error = nil")
	}
	plain, _ := New(Options{URL: "http://127.0.0.1:1"})
	if _, err := plain.hexAddress("TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t"); err == nil {
		t.Fatal("hexAddress() base58 off TRON error = nil")
	}
}

type tronHeadRead struct {
	heads            []evmsdk.BlockHead
	executionHeights []int64
	calls            int
}

func (read *tronHeadRead) GetBlockHeadByTag(context.Context, evmsdk.BlockNumber) (evmsdk.BlockHead, error) {
	head := read.heads[0]
	read.heads = read.heads[1:]
	return head, nil
}

func (read *tronHeadRead) CallContract(_ context.Context, requests []evmsdk.RPCCallReq) ([]evmsdk.RPCCallResp, error) {
	read.calls++
	responses := make([]evmsdk.RPCCallResp, len(requests))
	for index, request := range requests {
		if request.BlockHeight != evmsdk.LatestBlockNumber && request.BlockHash == "" {
			return nil, evmsdk.ErrStateReadUnstable
		}
		responses[index] = evmsdk.RPCCallResp{Success: true, ReturnData: common.LeftPadBytes(big.NewInt(50).Bytes(), 32)}
		if len(read.executionHeights) > 0 {
			height := read.executionHeights[min(read.calls-1, len(read.executionHeights)-1)]
			if height >= 0 {
				responses[index].Execution = &evmsdk.BlockExecution{BlockNumber: big.NewInt(height)}
			}
		}
	}
	return responses, nil
}

func TestTronLatestRetriesSameHeightHashChange(t *testing.T) {
	headA := evmsdk.BlockHead{Number: 11, Hash: common.HexToHash(blockA)}
	headB := evmsdk.BlockHead{Number: 11, Hash: common.HexToHash(blockB)}
	read := &tronHeadRead{heads: []evmsdk.BlockHead{headA, headB, headB, headB}}
	client := &Client{sdk: read, tron: true}
	balances, err := client.Balances(context.Background(), Block{Height: 10, Hash: blockA}, []BalanceQuery{
		{Token: token, Holder: alice},
	})
	if err != nil {
		t.Fatalf("Balances() error = %v", err)
	}
	if read.calls != 2 {
		t.Fatalf("eth_call attempts = %d, want 2", read.calls)
	}
	if len(balances) != 1 || balances[0].Amount.Int64() != 50 || balances[0].Height != 11 || balances[0].Hash != headB.Hash.Hex() {
		t.Fatalf("balances = %+v, want 50 at %d %s", balances, headB.Number, headB.Hash)
	}
}

func TestTronLatestRetriesExecutionHeightMismatch(t *testing.T) {
	head := evmsdk.BlockHead{Number: 11, Hash: common.HexToHash(blockA)}
	read := &tronHeadRead{
		heads: []evmsdk.BlockHead{head, head, head}, executionHeights: []int64{12, 11},
	}
	client := &Client{sdk: read, tron: true}
	balances, err := client.Balances(context.Background(), Block{Height: 10, Hash: blockA}, []BalanceQuery{
		{Token: token, Holder: alice},
	})
	if err != nil {
		t.Fatalf("Balances() error = %v", err)
	}
	if read.calls != 2 {
		t.Fatalf("eth_call attempts = %d, want the mismatched call and one retry", read.calls)
	}
	if len(balances) != 1 || balances[0].Height != 11 || balances[0].Hash != head.Hash.Hex() {
		t.Fatalf("balances = %+v, want execution at %d %s", balances, head.Number, head.Hash)
	}
}

func TestReadTronConsistentRejectsHeadDriftAndMismatchedRoundHeight(t *testing.T) {
	headA := evmsdk.BlockHead{Number: 100, Hash: common.HexToHash(blockA)}
	headB := evmsdk.BlockHead{Number: 101, Hash: common.HexToHash(blockB)}

	// Head drifts between before and after on all 3 attempts.
	drift := &tronHeadRead{
		heads: []evmsdk.BlockHead{
			headA, headB,
			headB, headA,
			headA, headB,
		},
	}
	client := &Client{sdk: drift, tron: true}
	_, err := client.ReadTronConsistent(context.Background(), func(caller evmsdk.ContractCaller, _ Block) error {
		for range 4 {
			if _, callErr := caller.CallContract(context.Background(), []evmsdk.RPCCallReq{{Address: token}}); callErr != nil {
				return callErr
			}
		}
		return nil
	})
	if !errors.Is(err, evmsdk.ErrStateReadUnstable) {
		t.Fatalf("ReadTronConsistent drift error = %v, want ErrStateReadUnstable", err)
	}
	if drift.calls != 12 {
		t.Fatalf("drift round calls = %d, want 12 (3 attempts x 4 rounds)", drift.calls)
	}

	// Round 2 reports mismatched execution height -> immediately rejected, succeeds on retry.
	mismatch := &tronHeadRead{
		heads:            []evmsdk.BlockHead{headA, headA, headA},
		executionHeights: []int64{100, 101, 100, 100, 100, 100},
	}
	client = &Client{sdk: mismatch, tron: true}
	gotHead, err := client.ReadTronConsistent(context.Background(), func(caller evmsdk.ContractCaller, _ Block) error {
		for range 4 {
			if _, callErr := caller.CallContract(context.Background(), []evmsdk.RPCCallReq{{Address: token}}); callErr != nil {
				return callErr
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("ReadTronConsistent retry error = %v", err)
	}
	if gotHead.Height != 100 || gotHead.Hash != headA.Hash.Hex() {
		t.Fatalf("gotHead = %+v, want height 100 %s", gotHead, headA.Hash.Hex())
	}
	if mismatch.calls != 6 {
		t.Fatalf("mismatch calls = %d, want 6 (2 rounds on failed attempt and 4 on accepted attempt)", mismatch.calls)
	}

	// Every attempt executes at a different height and must be rejected.
	unstable := &tronHeadRead{
		heads:            []evmsdk.BlockHead{headA, headA, headA, headA, headA, headA},
		executionHeights: []int64{101, 101, 101},
	}
	client = &Client{sdk: unstable, tron: true}
	_, err = client.ReadTronConsistent(context.Background(), func(caller evmsdk.ContractCaller, _ Block) error {
		_, callErr := caller.CallContract(context.Background(), []evmsdk.RPCCallReq{{Address: token}})
		return callErr
	})
	if !errors.Is(err, evmsdk.ErrStateReadUnstable) {
		t.Fatalf("all mismatched execution heights error = %v, want ErrStateReadUnstable", err)
	}
}

func TestTronBase58HexRoundTrip(t *testing.T) {
	const usdtBase58 = "TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t"
	hexAddr, err := TronHexAddress(usdtBase58)
	if err != nil {
		t.Fatalf("TronHexAddress() error = %v", err)
	}
	if got := TronBase58Address(hexAddr); got != usdtBase58 {
		t.Fatalf("TronBase58Address() = %q, want %q", got, usdtBase58)
	}
	evmHex := ToEVMHexAddress(true, usdtBase58)
	if got := FromEVMHexAddress(true, evmHex); got != usdtBase58 {
		t.Fatalf("FromEVMHexAddress(true, %q) = %q, want %q", evmHex, got, usdtBase58)
	}
	const bytes32ID = "0x1234567890abcdef1234567890abcdef1234567890abcdef1234567890abcdef"
	if got := FromEVMHexAddress(true, bytes32ID); got != bytes32ID {
		t.Fatalf("32-byte pool ID mutated: %q != %q", got, bytes32ID)
	}
	if got := FromEVMHexAddress(true, "0xEEEEeeeeEEEEeeeeEEEEeeeeEEEEeeeeEEEEeeee"); got != "0xeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee" {
		t.Fatalf("native sentinel mutated: %q", got)
	}
}
