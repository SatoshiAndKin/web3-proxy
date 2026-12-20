// The replay client benchmarks private canaries with a frozen eth_call corpus.
package main

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	maxResponse = 8 << 20
	bucketWidth = 100 * time.Microsecond
)

type rpcError struct {
	Code    int             `json:"code"`
	Message string          `json:"message"`
	Data    json.RawMessage `json:"data,omitempty"`
}

type reply struct {
	Version string    `json:"jsonrpc"`
	ID      int       `json:"id"`
	Result  *string   `json:"result"`
	Error   *rpcError `json:"error"`
}

type packet struct {
	array    bool
	body     []byte
	expected [][]reply
}

func load(corpusPath, oraclePath, block string) ([]packet, error) {
	rawOracle, err := os.ReadFile(oraclePath)
	if err != nil {
		return nil, err
	}
	var oracle map[string][]reply
	if err := json.Unmarshal(rawOracle, &oracle); err != nil {
		return nil, err
	}
	corpus, err := os.Open(corpusPath)
	if err != nil {
		return nil, err
	}
	defer corpus.Close()

	var packets []packet
	ids := make(map[int]bool)
	scan := bufio.NewScanner(corpus)
	scan.Buffer(make([]byte, 64<<10), 1<<20)
	for scan.Scan() {
		if len(packets) == 100_000 {
			return nil, errors.New("corpus exceeds 100,000 calls")
		}
		line := scan.Bytes()
		var request struct {
			Version string            `json:"jsonrpc"`
			Method  string            `json:"method"`
			ID      int               `json:"id"`
			Params  []json.RawMessage `json:"params"`
		}
		var at string
		if json.Unmarshal(line, &request) != nil || request.Version != "2.0" ||
			request.Method != "eth_call" || request.ID <= 0 || len(request.Params) < 2 ||
			json.Unmarshal(request.Params[1], &at) != nil || at != block {
			return nil, fmt.Errorf("expected pinned eth_call at corpus line %d", len(packets)+1)
		}
		sum := sha256.Sum256(line)
		expected := oracle[hex.EncodeToString(sum[:])]
		if len(expected) == 0 || expected[0].ID != request.ID || ids[request.ID] {
			return nil, fmt.Errorf("missing oracle or repeated ID at corpus line %d", len(ids)+1)
		}
		id := expected[0].ID
		for _, candidate := range expected {
			if candidate.ID != id || candidate.Version != "2.0" ||
				(candidate.Result == nil) == (candidate.Error == nil) {
				return nil, fmt.Errorf("invalid oracle for ID %d", id)
			}
		}
		ids[id] = true
		packets = append(packets, packet{body: bytes.Clone(line), expected: [][]reply{expected}})
	}
	if err := scan.Err(); err != nil {
		return nil, err
	}
	if len(packets) == 0 || len(ids) != len(oracle) {
		return nil, errors.New("corpus and oracle must cover the same IDs in complete batches")
	}
	return packets, nil
}

func batchPackets(calls []packet, sizes string) ([]packet, int, error) {
	raw, err := os.ReadFile(sizes)
	if err != nil {
		return nil, 0, err
	}
	var widths []int
	if err = json.Unmarshal(raw, &widths); err != nil || len(widths) == 0 || len(widths) > 1024 {
		return nil, 0, errors.New("expected a list of array widths")
	}
	result := make([]packet, 0, len(widths))
	var offset, maxWidth int
	for _, width := range widths {
		if width < 1 || width > 256 || width > len(calls) {
			return nil, 0, fmt.Errorf("unsupported replay width %d", width)
		}
		maxWidth = max(maxWidth, width)
		item := packet{array: true, body: []byte{'['}, expected: make([][]reply, 0, width)}
		for i := range width {
			if i > 0 {
				item.body = append(item.body, ',')
			}
			call := calls[offset%len(calls)]
			item.body = append(item.body, call.body...)
			item.expected = append(item.expected, call.expected[0])
			offset++
		}
		item.body = append(item.body, ']')
		result = append(result, item)
	}
	return result, maxWidth, nil
}

func matches(actual, expected reply) bool {
	if actual.Version != expected.Version || actual.ID != expected.ID {
		return false
	}
	if expected.Result != nil {
		return actual.Error == nil && actual.Result != nil && *actual.Result == *expected.Result
	}
	return actual.Result == nil && actual.Error != nil &&
		actual.Error.Code == expected.Error.Code && actual.Error.Message == expected.Error.Message &&
		sameErrorData(actual.Error.Data, expected.Error.Data)
}

func sameErrorData(actual, expected json.RawMessage) bool {
	if bytes.Equal(actual, expected) {
		return true
	}
	if len(actual) == 0 || len(expected) == 0 {
		return false
	}
	var a, b any
	left, right := json.NewDecoder(bytes.NewReader(actual)), json.NewDecoder(bytes.NewReader(expected))
	left.UseNumber()
	right.UseNumber()
	return left.Decode(&a) == nil && right.Decode(&b) == nil && reflect.DeepEqual(a, b)
}

func validate(replies []reply, p packet) error {
	if len(replies) != len(p.expected) {
		return fmt.Errorf("got %d replies for %d calls", len(replies), len(p.expected))
	}
	var seen [4]uint64
	for _, actual := range replies {
		index := slices.IndexFunc(p.expected, func(options []reply) bool {
			return actual.ID == options[0].ID
		})
		if index == -1 {
			return fmt.Errorf("unexpected reply ID %d", actual.ID)
		}
		if !slices.ContainsFunc(p.expected[index], func(expected reply) bool {
			return matches(actual, expected)
		}) {
			return fmt.Errorf("oracle mismatch for ID %d", actual.ID)
		}
		bit := uint64(1) << (index % 64)
		if seen[index/64]&bit != 0 {
			return fmt.Errorf("duplicate reply ID %d", actual.ID)
		}
		seen[index/64] |= bit
	}
	return nil
}

func send(client *http.Client, target string, p packet, buffer *bytes.Buffer, replies []reply) error {
	req, err := http.NewRequest("POST", target, bytes.NewReader(p.body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept-Encoding", "identity")
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("unexpected HTTP response %d %s", resp.StatusCode, resp.Proto)
	}
	if resp.ProtoMajor != 1 {
		return fmt.Errorf("negotiated %s, expected HTTP/1.1", resp.Proto)
	}
	if coding := resp.Header.Get("Content-Encoding"); coding != "" && coding != "identity" {
		return fmt.Errorf("unexpected content encoding %q", coding)
	}
	buffer.Reset()
	if n, err := buffer.ReadFrom(io.LimitReader(resp.Body, maxResponse+1)); err != nil || n > maxResponse {
		return fmt.Errorf("response read failed or exceeded limit: %d bytes, %v", n, err)
	}
	return decodeReply(buffer.Bytes(), p, replies)
}

func decodeReply(body []byte, p packet, replies []reply) error {
	clear(replies)
	var err error
	if !p.array {
		err = json.Unmarshal(body, &replies[0])
	} else {
		replies = replies[:0]
		err = json.Unmarshal(body, &replies)
	}
	if err != nil {
		return fmt.Errorf("decode response: %w", err)
	}
	return validate(replies, p)
}

type offer struct {
	packet packet
	at     time.Time
}

type workerResult struct {
	completed  int64
	finishedAt time.Time
	packets    int64
	hist       map[time.Duration]int64
	err        error
}

type report struct {
	StartedAt       int64   `json:"started_at_unix_ns"`
	ElapsedSeconds  float64 `json:"elapsed_seconds"`
	OfferedItems    int64   `json:"offered_items"`
	DroppedItems    int64   `json:"dropped_items"`
	Completed       int64   `json:"completed"`
	OfferedPackets  int64   `json:"offered_packets"`
	DroppedPackets  int64   `json:"dropped_packets"`
	CompletedPacket int64   `json:"packets_completed"`
	P95             float64 `json:"p95_ms"`
	P99             float64 `json:"p99_ms"`
	Errors          int     `json:"errors"`
}

func percentile(hist map[time.Duration]int64, count int64, percent int64) float64 {
	target := (count*percent + 99) / 100
	buckets := make([]time.Duration, 0, len(hist))
	for bucket := range hist {
		buckets = append(buckets, bucket)
	}
	slices.Sort(buckets)
	for _, bucket := range buckets {
		target -= hist[bucket]
		if target <= 0 {
			return float64(bucket) / float64(time.Millisecond)
		}
	}
	return 0
}

func issue(jobs chan<- offer, packets []packet, start time.Time, duration time.Duration,
	rate, probe int, failed *atomic.Bool) (summary report) {
	defer close(jobs)
	total := probe
	if probe > 0 {
		total = min(probe, len(packets))
	} else {
		total = int(duration/time.Second) * rate
	}
	for index := range total {
		if failed.Load() {
			return summary
		}
		p := packets[index%len(packets)]
		at := time.Now()
		if probe == 0 {
			at = start.Add(time.Duration(index) * time.Second / time.Duration(rate))
			time.Sleep(time.Until(at))
		}
		summary.OfferedItems += int64(len(p.expected))
		summary.OfferedPackets++
		item := offer{p, at}
		if probe > 0 {
			// The caller sizes the probe queue for every probe.
			jobs <- item
			continue
		}
		select {
		case jobs <- item:
		default:
			summary.DroppedItems += int64(len(p.expected))
			summary.DroppedPackets++
		}
	}
	if probe == 0 {
		time.Sleep(time.Until(start.Add(duration)))
	}
	return summary
}

func replay(client *http.Client, target string, packets []packet, maxWidth, workers, queue,
	rate, probe int, duration time.Duration, startAt int64) (report, error) {
	var failed atomic.Bool
	jobs := make(chan offer, max(queue, probe))
	results := make(chan workerResult, workers)
	var ready sync.WaitGroup
	ready.Add(workers)
	for range workers {
		go func() {
			var buffer bytes.Buffer
			replies := make([]reply, maxWidth)
			result := workerResult{hist: make(map[time.Duration]int64)}
			ready.Done()
			for item := range jobs {
				if failed.Load() {
					break
				}
				if err := send(client, target, item.packet, &buffer, replies); err != nil {
					result.err = err
					failed.Store(true)
					break
				}
				result.packets++
				result.completed += int64(len(item.packet.expected))
				result.finishedAt = time.Now()
				latency := result.finishedAt.Sub(item.at)
				bucket := max(1, (latency+bucketWidth-1)/bucketWidth) * bucketWidth
				result.hist[bucket]++
			}
			results <- result
		}()
	}
	ready.Wait()
	start := time.Now()
	if startAt != 0 {
		wait := time.Unix(0, startAt).Sub(start)
		if wait < 0 || wait > 15*time.Second {
			close(jobs)
			return report{}, errors.New("shared start must be within the next 15 seconds")
		}
		start = start.Add(wait)
		time.Sleep(time.Until(start))
	}
	result := issue(jobs, packets, start, duration, rate, probe, &failed)
	finishedAt := start
	if probe == 0 {
		finishedAt = start.Add(duration)
	}
	hist := make(map[time.Duration]int64)
	var firstError error
	for range workers {
		worker := <-results
		if worker.finishedAt.After(finishedAt) {
			finishedAt = worker.finishedAt
		}
		result.Completed += worker.completed
		result.CompletedPacket += worker.packets
		for bucket, count := range worker.hist {
			hist[bucket] += count
		}
		if worker.err != nil {
			result.Errors++
			if firstError == nil {
				firstError = worker.err
			}
		}
	}
	result.StartedAt = start.UnixNano()
	result.ElapsedSeconds = finishedAt.Sub(start).Seconds()
	result.P95 = percentile(hist, result.CompletedPacket, 95)
	result.P99 = percentile(hist, result.CompletedPacket, 99)
	if firstError != nil {
		return result, firstError
	}
	if result.Completed == 0 || result.Completed+result.DroppedItems != result.OfferedItems ||
		result.CompletedPacket+result.DroppedPackets != result.OfferedPackets {
		return result, errors.New("inconsistent offer and completion counts")
	}
	return result, nil
}

func run() error {
	target := flag.String("url", "", "private canary HTTP URL")
	corpus := flag.String("corpus", "", "frozen eth_call JSONL")
	oracle := flag.String("oracle", "", "expected reply alternatives keyed by SHA-256 of corpus lines")
	widthPath := flag.String("batch-widths", "", "JSON list of array widths, omit for singles")
	block := flag.String("block", "", "fixed block as a hex quantity")
	rate := flag.Int("rate", 0, "offered packets per second")
	workers := flag.Int("workers", 16, "maximum in-flight packets")
	queue := flag.Int("queue", 128, "maximum pending packets")
	seconds := flag.Int("seconds", 30, "offer window in seconds")
	startAt := flag.Int64("start-at-unix-ns", 0, "shared start for timed windows")
	probe := flag.Int("probe", 0, "send this many packets once without timed load")
	validateOnly := flag.Bool("validate-inputs", false, "validate corpus and oracle without network traffic")
	flag.Parse()

	if !strings.HasPrefix(*block, "0x") || len(*block) < 3 ||
		strings.Trim((*block)[2:], "0123456789abcdef") != "" {
		return errors.New("block must be a fixed lowercase hex quantity")
	}
	if *workers < 1 || *workers > 32 || *queue < 1 || *queue > 256 ||
		*seconds < 1 || *seconds > 60 || *rate < 0 || *rate > 1024 ||
		*probe < 0 || *probe > 256 || (*probe > 0 && *rate != 0) {
		return errors.New("invalid replay bounds")
	}
	packets, err := load(*corpus, *oracle, *block)
	if err != nil {
		return err
	}
	maxWidth := 1
	if *widthPath != "" {
		packets, maxWidth, err = batchPackets(packets, *widthPath)
		if err != nil {
			return err
		}
	}
	if *validateOnly {
		return nil
	}
	if *probe == 0 && (*rate == 0 || *startAt == 0) {
		return errors.New("timed replay requires an explicit positive rate and shared start")
	}
	u, err := url.Parse(*target)
	if err != nil || u.Scheme != "http" || u.User != nil || u.Path != "/" ||
		u.RawQuery != "" || u.Fragment != "" || u.Port() == "" {
		return errors.New("provide a private HTTP canary URL with explicit port and root path")
	}
	address := net.ParseIP(u.Hostname())
	if address == nil || !(address.IsPrivate() || address.IsLoopback()) {
		return errors.New("canary host must be a private or loopback IP literal")
	}
	transport := &http.Transport{
		DisableCompression:  true,
		MaxConnsPerHost:     *workers,
		MaxIdleConns:        *workers,
		MaxIdleConnsPerHost: *workers,
	}
	defer transport.CloseIdleConnections()
	client := &http.Client{
		Transport: transport,
		Timeout:   10 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	result, replayError := replay(client, u.String(), packets, maxWidth, *workers, *queue,
		*rate, *probe, time.Duration(*seconds)*time.Second, *startAt)
	if err := json.NewEncoder(os.Stdout).Encode(result); err != nil {
		return err
	}
	return replayError
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
