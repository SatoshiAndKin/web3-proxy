# web3_proxy

Web3_proxy is a fast load-balancing proxy for web3 (Ethereum or similar) JSON-RPC servers.

**Under construction!** Please note that the code is currently under active development. If you wish to run the proxy yourself, please send me a public cast on [Farcaster](https://farcaster.xyz/flashprofits.eth) (not a DM, I barely check those).

Signed transactions `(eth_sendRawTransaction)` are sent in parallel to the configured private RPCs (Flashbots, etc.).

The normal `/` route uses Best mode. It selects eligible RPC servers with the existing latency tiers and load-aware ranking. Eligible primary nodes precede backups. Best retries malformed responses, wrong response IDs, and `-32603 Internal error` on another eligible node within the original deadline. Its other RPC error rules remain in place.

Finite `block_data_limit` windows include the head. Scheduling subtracts one
block from the advertised depth: a limit of 128 admits state reads at most 127
blocks behind that backend's observed head. Unlimited archive history is
unchanged. Log and separately probed proof history keep their own limits.

A backend can advance and prune state after selection. Best and Fastest recognize
the supported historical-state-unavailable errors, including Geth's
`state not available: historical state 0x<state-root>`, and retry another capable
backend within the original deadline. They preserve the request's block pin,
calldata, overrides and ID. They do not replace its pin with `latest` or retry a
genuine EVM revert as an archive failure.

At startup and reconnect, each backend uses the existing `eth_simulateV1` capability check and probes each of the nine standard `trace_*` methods. Trace probes use empty arguments: `-32602` confirms that the method exists without executing a trace; `-32601` marks it unsupported.

Best, Fastest, Versus, and batches exclude unsupported backends for that method. Other methods can still use those backends. Best and Fastest can fall back if a method becomes unavailable after the check; `-32601` triggers fallback regardless of its message. If all checked backends lack the method, the proxy returns `-32601`. `/status` includes each backend's `trace_method_support` map. These checks establish method availability, not retained historical trace data.

Set `backup = true` on standby RPCs. Backups still report heads and take part in consensus. `app.max_head_block_lag` sets the maximum allowed lag from the newest observed head; the Ethereum default is 5 blocks. Primary consensus at the limit remains valid. Lag greater than the limit makes those primaries unavailable for current-head requests. A healthy lagging primary can still serve explicit historical requests within its state or log history limits.

Best, Fastest, Versus, and batches use suitable primaries first. For head-bound requests, backups must agree with the consensus head by hash or known ancestry. Backups can serve a request when all suitable primaries have failed, are unhealthy, lack its data, have no free physical request slots, or are rate limited. Fastest does not add backups to fill its race while a primary attempt remains active. Versus chooses one class at the start and keeps its fixed-node, no-replacement contract. Pending batch calls can use backups after primary capacity fills; calls already running are not duplicated.

Full-block cache fetches follow the same primary-first rule. A backup header one block ahead does not trigger a backup full-block download while primary consensus remains within the allowed lag. Backup head subscriptions or polls and health checks remain active and can still generate provider traffic. The `backups_needed` status field describes consensus votes, not every request fallback. For now, `latest` uses the primary consensus head within the lag limit rather than waiting for the newer local head; see the follow-up in `TODO.md`.

HTTP clients can send gzip-compressed JSON-RPC bodies with `Content-Encoding: gzip`
and `Content-Type: application/json`. The proxy accepts plain and `identity`
bodies too. Both encoded and decoded bodies have a 32 MiB limit. Gzip decoding
validates every member and trailer; truncated or corrupt bodies are rejected.
Unsupported or stacked content encodings return HTTP 415. Clients must opt in;
measure compression CPU cost and the full request latency on their actual workload.

HTTP backend responses are read completely into memory before the proxy accepts or returns them. This includes responses larger than 128 KiB. The proxy validates the JSON-RPC envelope and decoded response ID before recording a successful latency sample. The backend permit stays held through the body read and validation. Large replies therefore use memory proportional to their complete size; an incomplete or stalled body cannot become a client response.

Use `/fastest` for HTTP or WebSocket tests that should race multiple fast nodes. Set `app.fastest_rpcs` in the TOML config (default `2`). Fastest uses the same latency tiers, then load-weighted latency within each tier. It starts requests on the best available synced nodes. With one synced node, it sends one request. With three synced nodes and a count of two, it selects the top two. Set the count to `1` for one node, or `0` for all synced eligible nodes.

Fastest returns the first complete valid result, including `null` or an execution revert. A transport failure, malformed response, or other RPC error does not beat a valid response. Fastest fills failed attempt slots from the remaining eligible nodes, within the original deadline. The count limits concurrent attempts, not the total number of retries. It cancels losing attempts and releases their request slots. Requests that already entered transport still count as backend attempts.

Config reloads apply the new count to new HTTP requests and new messages on existing WebSocket connections. Active requests keep their original count. Fastest preserves local and cached responses, transaction broadcast rules, subscriptions, client IDs, and batch response order.

Use `http://127.0.0.1:8544/fastest` or `ws://127.0.0.1:8544/fastest` as the default RPC URL in selected tests. Expect more RPC traffic and possible provider charges. The race can reduce latency, but it cannot guarantee the fastest answer across all nodes and network conditions.

Use `/versus` over HTTP or WebSocket to compare the eligible consensus nodes. Each comparison captures its node set and uses the same validated request and pinned block on every selected node. It waits for normal backend permits and cooldowns, then rechecks eligibility before submission. A Versus attempt is one pipeline invocation of a selected node's transport. Alloy can retry that call on the same backend, including resending it after a WebSocket reconnect. The Versus pipeline does not invoke a selected node again, replace failed nodes, add new nodes, or restart the comparison. This restriction applies to Versus; Best failover and Fastest retries retain their contracts above.

Versus returns the first complete success, including `null`, or execution revert. Other RPC errors, transport failures, and invalid responses cannot win. After handing the answer to the client, the same tracked task continues the remaining selected work, including queued nodes. Client disconnection does not cancel it. The original request deadline still applies. Shutdown allows at most 20 seconds to drain request work. Each attempt holds its permit until it finishes or expires.

Later successful completions update the existing median and peak backend latency metrics. They do not change the client answer or its recorded response time. RPC errors, including accepted reverts, do not produce successful latency samples. Local replies and cache hits start no comparison and add no backend timing samples. Transaction submission rules, subscriptions, client IDs, and batch order stay in place. A completed comparison cannot restart through application retries, gas-estimate error handling, or transaction/receipt archive fallback. If every node fails, Versus returns the first completed failure; if the deadline expires, it reports timeout.

IPC backends use a bounded pool of persistent query connections. Set
`ipc_query_connections` on each backend to a value from 1 through 32 (default: 2).
Choose the pool size with matched workload tests; more connections do not increase
the backend request budget. WebSocket-only backends use two query connections.
Both transports use one separate subscription connection per logical backend. New calls use the query
connection with the fewest unfinished calls, rotating equal-load choices. A query
keeps its connection counted until its complete response is parsed, it fails,
or its caller cancels. Cancellation releases the routing count; it does not
confirm that a late response has finished transferring.

The connections share one backend's request permits, capabilities, required-block
checks, latency estimates, and vote. They do not add backend capacity or votes.
Alloy owns framing, IDs, and reconnects. A terminal failure of any pool member
retires the published generation. HTTP-backed nodes keep their shared HTTP client
pool and a separate WebSocket subscription connection when configured.

Status reports query counts as `ipc_pool_size` and `ws_query_pool_size`, and
subscription counts as `ipc_subscription_connections` and
`ws_subscription_connections`. `ipc_query_inflight` and `ws_query_inflight` are
advisory per-query-connection snapshots. Routing uses atomic counters without
per-request clocks or diagnostic messages; the logical admission budget remains
separate and authoritative.

These pools limit head-of-line blocking across backend connections. A partially
transferred IPC value or WebSocket data message still occupies its own byte
stream. A fully occupied query pool, TCP packet loss, and a slow client can still
delay work. HTTP/1 pipelined responses and data messages on one client WebSocket
must retain their wire order. Use separate client connections for bulk replies
and latency-sensitive calls. Independent HTTP requests use the client's pool;
a JSON-RPC batch remains one HTTP response and waits for its complete result.

Each server has different limits that can be configured. The `soft_limit` is the number of parallel active requests where a server starts to slow down, while the `hard_limit` is where a server starts giving rate limits or other errors.

An optional [block relay](docs/block-relay.md) monitors local and external Beacon
APIs outside the balanced RPC pool. It can run alone against existing Geth, Reth,
and other Engine V4 clients. It starts in observe mode; speed gains need a measured
comparison before enabling injection.

## Performance diagnostics

Set `app.batch_peak_ewma_per_item = true` and restart to rank the balanced
fleet's backends by estimated service time per successful batch item. The proxy
takes one sample per backend packet, dividing the exchange time by the number of
successful results. For example, 12 ms with eight successful results contributes
1.5 ms per item. Repeating that observation eight times at the same completion
time gives the time-based EWMA no extra weight. A successful call sent on its
own contributes its full exchange time. Failed results do not contribute to the
divisor. The proxy tracks batch items separately from single client requests
on every balanced backend. In this mode, `/status` reports
`batch_peak_service_time_per_item_ms`
and `batch_weighted_service_time_per_item_ms` with `batch_latency_queue`.
The default retains the packet-latency score and existing status fields.

Each backend in `/status` reports `requests_by_block`. These cumulative
counters count backend attempts, including retries and individual batch items.
`latest` counts requests pinned to their validation head. `historical` counts
requests whose earliest resolved block precedes that head and archive retries.
`unknown` counts attempts where the block could not be classified. The
`popularity_contest` command displays all three counts.

Each backend in `/status` includes `latency_queues`: peak EWMA first, then the
rolling median. Each snapshot reports its queue ID, capacity in use, total capacity,
and full/closed drop counts. Capacity in use includes reserved channel slots.
Snapshots read Tokio's existing state. Successful sends do not update a separate
queue-depth counter. The rolling-median report queue holds up to 4,096 samples
independently of its 1,000-sample statistical window. Reports remain nonblocking.

The `scheduler` snapshot reads Tokio's existing global, worker, and blocking queue
counters. Per-worker busy time and poll counts are cumulative; compare snapshots
to separate runnable work from backend waits. These snapshots do not enable poll
histograms or add per-request clock reads.
DEBUG diagnostics also trace each low-rate full-block hydration operation, so
background transfers can be compared with sampled query delays.

For a bounded diagnostic run, set
`RUST_LOG=warn,web3_proxy::perf=debug,latency::perf=debug`. General `INFO` logging
keeps these timing diagnostics off. The CLI default also excludes them from its
application debug logs. Sampled events use a bounded queue and a dedicated output
thread. Durations and `observed_unix_us` are captured before enqueueing. The
`diagnostic_queue_wait_us` field separates diagnostic queue time from the measured stage.
`perf_diagnostics` in `/status` shows this queue's capacity and full/closed drops;
it is null before the worker starts. A full queue drops diagnostic records without
waiting on RPC workers. Request stages sample one in
1,024 validations per worker thread. Each latency channel separately samples one in
1,024 reports. Events include validation, selection, backend permit waits, complete
backend requests, latency-report task waits, and channel residence time. Queue IDs
match `/status`. `complete=false` marks a scope that ended before its normal finish,
including cancellation and early errors. No client IDs or payload data enter these
events or their parent span.

Detailed tracing is off by default. Disabled traces do not read a diagnostic clock
or increment sampling counters. Compare tracing off/on with the same release build,
input, concurrency, cache state, and backend state before trusting measurements.
Sampled events still have observer cost. Use traces to locate work, then score each
optimization with detailed tracing off. CPU samples describe CPU work; stage and
channel timings also include asynchronous waits. Neither establishes a bottleneck
without the matched workload comparison.

## Sentry error reporting

Set `app.sentry_url` in the private config or inject `SENTRY_DSN` into the process.
The startup log reports `sentry_enabled` without printing the DSN. `SENTRY_ENV`
defaults to `production`. Keep credentials in the deployment secret store.

Sentry captures ERROR events and INFO/WARN breadcrumbs that pass `RUST_LOG`.
It does not subscribe to tracing spans or send transactions. A zero transaction
sample rate alone does not remove the SDK's span and scope work. The Sentry layer
rejects spans before its callbacks run, including the HTTP request span.
Panic reporting remains enabled. DEBUG performance diagnostics use the separate
sampled output described above and do not become Sentry breadcrumbs.

Sentry uploads use verified HTTPS, reject redirects, and have a two-second total
request timeout. A Sentry-only asynchronous resolver bounds shutdown during DNS
stalls. Ordinary RPC and API clients keep their existing DNS behavior.

## Quick development

1. Copy `.env.example` to `.env` and set local secrets.
2. Copy `./config/example.toml` to `./config/development.toml` and change settings to match your setup. Config values can use `${VARIABLE_NAME}` references from `.env`.
3. Run `cargo` commands:

```
$ cargo run --release -- --help
```
```
   Compiling web3_proxy v0.1.0 (/home/bryan/src/web3_proxy/web3_proxy)
    Finished release [optimized + debuginfo] target(s) in 17.69s
     Running `target/release/web3_proxy --help`
Usage: web3_proxy [--port <port>] [--workers <workers>] [--config <config>]

web3_proxy is a fast load-balancing proxy for web3 (Ethereum or similar) JSON-RPC servers.

Options:
  --port            what port the proxy should listen on
  --workers         number of worker threads
  --config          path to a toml of rpc servers
  --help            display usage information
```

Start the server with the defaults. It listens on `http://localhost:8544` and uses `./config/development.toml`:

```
cargo run --release -- proxyd
```

Quickly run tests:

```
RUST_BACKTRACE=1 RUST_LOG=web3_proxy=trace,info cargo nextest run
```

## Common commands

Compare live HTTP responses from the normal proxy route and every direct backend:

```sh
web3_proxy_cli compare-rpcs --endpoints /path/to/private/endpoints.toml --output /path/to/new-capture
```

The runner uses a fixed common block, strict JSON comparison, `eth_*` and bounded
`trace_*` cases, individual requests, batches, and repeats. Read the
[configuration, coverage, and evidence limits](docs/rpc-comparison.md) before a live run.

Check that the proxy is working:

```
curl -X POST -H "Content-Type: application/json" --data '{"jsonrpc":"2.0","method":"web3_clientVersion","id":1}' 127.0.0.1:8544
```
```
curl -X POST -H "Content-Type: application/json" --data '{"jsonrpc":"2.0","method":"eth_blockNumber","id":1}' 127.0.0.1:8544
```
```
curl -X POST -H "Content-Type: application/json" --data '{"jsonrpc":"2.0","method":"eth_getBlockByNumber", "params": ["latest", false],"id":1}' 127.0.0.1:8544
```
```
curl -X POST -H "Content-Type: application/json" --data '{"jsonrpc":"2.0","method":"eth_getBalance", "params": ["0x0000000000000000000000000000000000000000", "latest"],"id":1}' 127.0.0.1:8544
```

Check that the websocket is working:

```
$ websocat ws://127.0.0.1:8544

{"jsonrpc":"2.0","method":"web3_clientVersion","id":1}

{"jsonrpc": "2.0", "id": 1, "method": "eth_subscribe", "params": ["newHeads"]}

{"jsonrpc": "2.0", "id": 1, "method": "eth_subscribe", "params": ["newPendingTransactions"]}
```

You can copy `config/example.toml` to `config/production-$CHAINNAME.toml` and then run `docker compose -f docker-compose.prod.yml up --build -d` to start proxies for many chains.

### Production JSON and CPU requirements

The production image builds with the existing `faster_release` profile. It uses
one code-generation unit and full link-time optimization. Docker keeps debug
information off and strips the installed binary through that profile's Cargo
environment settings. Runtime worker counts and resource limits stay in the
private deployment configuration.

Application JSON decoding and encoding use `sonic-rs`, including cached block
metadata and full-to-hashes projection. The cache keeps the original full response
and unknown provider fields intact. Alloy's WebSocket API and required dependency internals still
use `serde_json`; wire-format and Alloy integration tests also use it as a checker.

Sonic selects SIMD paths from compiler target features; no general speed Cargo
feature is required. Local builds use the existing native CPU configuration. The
shared production image keeps its `x86-64` CPU target. Compare full-proxy tail
latency before changing this target; a codec speedup alone is not sufficient.
Do not use `target-cpu=native` in a shared CI-built image because CI and deployment
CPUs can differ.

Keep Sonic's `sanitize` and `sort_keys` features disabled for production. The
`avx512` feature also requires AVX-512 CPU instructions, which Lambo and NUC do
not have. Preserve UTF-8 validation; `utf8_lossy` changes invalid-input handling.

For a release comparison of the actual block-cache JSON and request-decoder code:

```sh
cargo run --release --locked -p web3_proxy --example json_codec_bench -- \
  --mode full --items 512 --data-bytes 256 --threads 8 --seconds 2
```

Use `full`, `hashes` or `decode` to select the operation. Block cases include fresh
JSON input, cache validation, cache weighing and response serialization. Compare
separate baseline and candidate builds in balanced repeated trials; these codec
measurements do not establish full-proxy or execution-node capacity.

### Production TCP backlog

The proxy requests the largest positive TCP accept queue backlog that Tokio can pass to `listen(2)`. The operating system selects the effective size and can silently cap the request. Linux uses `net.core.somaxconn` as the cap. See the [Linux `listen(2)` documentation](https://man7.org/linux/man-pages/man2/listen.2.html).

The common Compose service sets `net.core.somaxconn` to 4096, so all services in `docker-compose.prod.yml` inherit that value. Docker applies this network setting inside each container network namespace. It does not change the host value. See the [Docker Compose `sysctls` documentation](https://docs.docker.com/reference/compose-file/services/#sysctls).

Inspect the container and Linux host values:

    docker compose -f docker-compose.prod.yml exec eth sysctl net.core.somaxconn
    sysctl net.core.somaxconn

The startup log shows the backlog that the proxy requests. If `listenfd` supplies a socket, the socket owner controls its backlog instead.

Set `frontend_bind_ip = "127.0.0.1"` in `[app]` to serve HTTP and WebSocket requests on IPv4 loopback. The default TCP bind address is `0.0.0.0`. Restart the proxy to apply this setting. An activated TCP listener must match an explicitly configured bind IP.

Compare 3 RPCs:

```
web3_proxy_cli health_compass https://eth.llamarpc.com https://eth-ski.llamarpc.com https://rpc.ankr.com/eth
```

### Health compass

Health check 3 servers and error if the first one doesn't match the others.

```
web3_proxy_cli health_compass https://eth.llamarpc.com/ https://rpc.ankr.com/eth https://cloudflare-eth.com
```

## Flame Graphs

Flame graphs make a developer's join of finding slow code painless:

    $ cat /proc/sys/kernel/kptr_restrict
    1
    $ echo 0 | sudo tee /proc/sys/kernel/kptr_restrict
    0
    $ cat /proc/sys/kernel/perf_event_paranoid
    4
    $ echo -1 | sudo tee /proc/sys/kernel/perf_event_paranoid
    -1
    $ CARGO_PROFILE_RELEASE_DEBUG=true cargo flamegraph --bin web3_proxy_cli --no-inline -- proxyd

Be sure to use `--no-inline` or perf will be VERY slow

## GDB

Developers can run the proxy under gdb for advanced debugging:

    cargo build --release && RUST_LOG=info,web3_proxy=debug,alloy_transport=error rust-gdb --args target/debug/web3_proxy --listen-port 7503 --rpc-config-path ./config/production-eth.toml

TODO: also enable debug symbols in the release build by modifying the root Cargo.toml

## Load Testing

Test the proxy:

    wrk -t12 -c400 -d1s --latency http://127.0.0.1:8544/health
    wrk -t12 -c400 -d30s --latency http://127.0.0.1:8544/health
    wrk -t12 -c400 -d30s --latency http://127.0.0.1:8544/status
    wrk -s ./wrk/getBlockNumber.lua -t12 -c400 -d30s --latency http://127.0.0.1:8544/
    wrk -s ./wrk/getLatestBlockByNumber.lua -t12 -c400 -d30s --latency http://127.0.0.1:8544/

Before a high-concurrency test, make sure that the load generator can open enough file descriptors:

    ulimit -n 4096

If `wrk` has a soft limit of 256, `-c400` can report about 155 connect errors because `wrk` also needs descriptors for its threads and control files. An error count that stays constant when test duration increases is consistent with this client limit.

Connect errors can also mean that the initial burst filled the server's TCP accept queue. Inspect the operating-system cap and the active queue before you investigate request handling. On macOS, use:

    sysctl kern.ipc.somaxconn
    netstat -Lan -p tcp

A successful run has zero connect, read, write, and timeout errors in both the one-second and 30-second tests.

Test geth (assuming it is on 8545):

    wrk -s ./wrk/getBlockNumber.lua -t12 -c400 -d30s --latency http://127.0.0.1:8545
    wrk -s ./wrk/getLatestBlockByNumber.lua -t12 -c400 -d30s --latency http://127.0.0.1:8545

Test erigon (assuming it is on 8945):

    wrk -s ./wrk/getBlockNumber.lua -t12 -c400 -d30s --latency http://127.0.0.1:8945
    wrk -s ./wrk/getLatestBlockByNumber.lua -t12 -c400 -d30s --latency http://127.0.0.1:8945

Note: Testing with `getLatestBlockByNumber.lua` is not great because the latest block changes and so one run is likely to be very different than another.

Run [ethspam](https://github.com/shazow/ethspam) and [versus](https://github.com/INFURA/versus) for a more realistic load test. This command keeps up to 200 requests in flight and sends 20,000 `eth_call` requests through the proxy. These requests reach a backend:

    ethspam --rpc=http://127.0.0.1:8544/ --method=eth_call:1 | versus --concurrency=200 --stop-after=20000 http://127.0.0.1:8544/

Give `--stop-after` a total request count. The duration form, such as `--stop-after=10s`, has a timer bug in the current `versus` release. It exits with `context deadline exceeded` and does not print the test report.

The `ethspam` `--rpc` endpoint supplies current chain data for generated requests. The final `versus` URL is the load-test target. To keep the initial `eth_getBlockByNumber` request out of the proxy results, give `ethspam` a direct RPC endpoint for the same chain. The `--method` option replaces the default method map, so specify each method that you want with a positive weight. Do not set `--ratelimit` for a throughput test because it can prevent `versus` from keeping all workers busy.

### Repeatable proxy-overhead measurement

Build the controlled-backend server and fixed-arrival-rate client in release mode:

```sh
cargo test --release --locked -p web3_proxy --lib --no-run
cargo build --release --locked -p web3_proxy --example rpc_latency_load
```

Run the reported library test executable with the exact ignored test name:

```sh
W3P_BENCH_WORKERS=4 W3P_BENCH_BYTES=66 W3P_BENCH_READY=/path/outside/repo/ready.json \
  /path/to/test-executable --exact rpcs::batch_tests::latency_bench::serve --ignored --nocapture
```

The ready file contains the loopback port and process ID. The server uses the production HTTP router, three controlled backends with 128/64/32 packet slots, and the production latency estimators. It starts no Ethereum clients and calls no external providers. Stop this benchmark process with SIGINT.

In a separate process, use the reported port:

```sh
target/release/examples/rpc_latency_load --url http://127.0.0.1:PORT/ \
  --rate 10000 --requests 100000 --concurrency 256 --bytes 66
```

Match `--bytes` to `W3P_BENCH_BYTES`. Every reply must have the expected JSON-RPC ID and result. The client reports scheduled-arrival latency, including generator backlog, active HTTP time, errors, and successful requests per second. Set `--rate 0` for a saturation run. Set `--hash-group-size 64` to send groups of calls against successive cold historical hashes. `W3P_BENCH_HEADER_DELAY_MS` controls the synthetic header-fetch delay.

Warm up first. Compare separate baseline and candidate binaries in balanced repeated trials under the same worker count, host load, response size, and client placement. Keep client CPU outside the proxy when measuring deployment capacity. Colocated controlled-backend results measure proxy overhead plus mock/client contention; they do not establish execution-node throughput or public-route latency. Preserve the source and binary checksums with the results outside Git.
