package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func fixture(t *testing.T) (string, string, string) {
	t.Helper()
	dir := t.TempDir()
	corpus := filepath.Join(dir, "requests.jsonl")
	oraclePath := filepath.Join(dir, "oracle.json")
	widths := filepath.Join(dir, "widths.json")
	var input strings.Builder
	oracle := map[string][]reply{}
	for id := 1; id <= 4; id++ {
		line := fmt.Sprintf(`{"jsonrpc":"2.0","method":"eth_call","id":%d,"params":[{},"0x4"]}`, id)
		fmt.Fprintln(&input, line)
		ok := "0x01"
		oracle[fmt.Sprintf("%x", sha256.Sum256([]byte(line)))] = []reply{{Version: "2.0", ID: id, Result: &ok}}
	}
	raw, err := json.Marshal(oracle)
	if err != nil {
		t.Fatal(err)
	}
	for path, data := range map[string][]byte{corpus: []byte(input.String()), oraclePath: raw, widths: []byte("[1,3,2]")} {
		if err := os.WriteFile(path, data, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return corpus, oraclePath, widths
}

func TestFrozenVariableWidths(t *testing.T) {
	corpus, oracle, widths := fixture(t)
	if _, err := load(corpus, oracle, "0x3"); err == nil {
		t.Fatal("accepted calls pinned to another block")
	}
	calls, err := load(corpus, oracle, "0x4")
	if err != nil {
		t.Fatal(err)
	}
	packets, maxWidth, err := batchPackets(calls, widths)
	if err != nil {
		t.Fatal(err)
	}
	if maxWidth != 3 || len(packets) != 3 || !packets[0].array || len(packets[2].expected) != 2 {
		t.Fatalf("bad batch packet shape: %+v", packets)
	}
	client := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var requests []struct {
			ID int `json:"id"`
		}
		if err := json.NewDecoder(r.Body).Decode(&requests); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		ok := "0x01"
		var replies []reply
		for i := len(requests) - 1; i >= 0; i-- {
			replies = append(replies, reply{Version: "2.0", ID: requests[i].ID, Result: &ok})
		}
		if err := json.NewEncoder(w).Encode(replies); err != nil {
			t.Error(err)
		}
	}))
	defer client.Close()
	result, err := replay(client.Client(), client.URL, packets, maxWidth, 2, 1, 0, 3, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	if result.Completed != 6 || result.OfferedItems != 6 || result.CompletedPacket != 3 {
		t.Fatalf("unexpected probe accounting: %+v", result)
	}
	var buffer bytes.Buffer
	// The validator rejects a duplicate even if both entries individually match.
	err = decodeReply([]byte(`[{"jsonrpc":"2.0","id":1,"result":"0x01"},{"jsonrpc":"2.0","id":1,"result":"0x01"}]`),
		packets[2], make([]reply, maxWidth))
	if err == nil {
		t.Fatal("accepted duplicate response ID")
	}
	if err := send(client.Client(), client.URL, packets[0], &buffer, make([]reply, maxWidth)); err != nil {
		t.Fatal(err)
	}
}

func TestOfferCountsUnsentItemsByActualWidth(t *testing.T) {
	corpus, oracle, widths := fixture(t)
	calls, err := load(corpus, oracle, "0x4")
	if err != nil {
		t.Fatal(err)
	}
	packets, _, err := batchPackets(calls, widths)
	if err != nil {
		t.Fatal(err)
	}
	jobs := make(chan offer, 1)
	var failed atomic.Bool
	report := issue(jobs, packets, time.Now().Add(-time.Minute), time.Second, 3, 0, &failed)
	if report.OfferedItems != 6 || report.DroppedItems != 5 || report.DroppedPackets != 2 {
		t.Fatalf("bad overload accounting: %+v", report)
	}
	if item := <-jobs; len(item.packet.expected) != 1 {
		t.Fatal("unexpected scheduled packet")
	}
}

func TestErrorDataPreservesStructureAndPresence(t *testing.T) {
	expected := reply{Version: "2.0", ID: 1, Error: &rpcError{
		Code: 3, Message: "execution reverted", Data: json.RawMessage(`{"a":9007199254740993,"b":["0x"]}`),
	}}
	for _, test := range []struct {
		data    string
		matches bool
	}{
		{`{"b":["0x"], "a":9007199254740993}`, true},
		{`{"b":["0x"], "a":9007199254740992}`, false},
		{`null`, false},
		{"", false},
	} {
		actual := reply{Version: "2.0", ID: 1, Error: &rpcError{
			Code: 3, Message: "execution reverted", Data: json.RawMessage(test.data),
		}}
		if matches(actual, expected) != test.matches {
			t.Errorf("wrong oracle decision for %q", test.data)
		}
	}
	expected.Error.Data = nil
	explicitNull := reply{Version: "2.0", ID: 1, Error: &rpcError{
		Code: 3, Message: "execution reverted", Data: json.RawMessage(`null`),
	}}
	if matches(explicitNull, expected) {
		t.Fatal("missing error data matched explicit null")
	}
}
