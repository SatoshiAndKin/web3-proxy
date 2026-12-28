# Matched burst replay

Use this harness to compare a control build with one or two candidates against the same production RPC fleet. It runs private HTTP canaries with the recorded client batch widths and accepts an externally captured reply oracle for one pinned block. The primary result is completed logical RPC/s across the full measured interval, including drain.

## Prepare the inputs

- Prepare isolated canaries on Lambo with the same production backends, resources, native batch caps and ingress settings. Give each canary a distinct pod hostname that starts with `pr-burst-`. Use the pod IP or a dedicated loopback port and confirm the running image digest and config hash. Set the deployment identity and corpus files outside this repository. The harness issues HTTP requests to canaries and leaves their lifecycle to the operator.
- Freeze a read-only `eth_call` JSONL corpus with one JSON-RPC object per line and a unique positive integer ID per request. Put the same explicit lowercase block quantity in each call's second parameter. Prepare an oracle JSON object keyed by the lowercase SHA-256 hex digest of each exact corpus line without its newline. Each value is an array of accepted JSON-RPC replies with the matching ID. Obtain them by checking the configured production backends at the pinned block. Include a call only if the backends agree on the result or the revert data. For equivalent reverts, include each observed error object as an accepted reply.
- Supply a JSON array of recorded client batch widths. The client accepts widths 1–256 and up to 1,024 widths. Use the same corpus, oracle and widths for all arms. An array of width one stays a JSON-RPC array.
- Create a local manifest in the following shape. Use private IPv4, IPv6 or loopback addresses, the hostname reported by each canary's `/status`, the full Git revision, and the observed immutable image and config identities. Use actual backend names and add an optional third arm under `arms`.

```json
{
  "block": "0x1234",
  "backends": ["backend-a", "backend-b"],
  "arms": {
    "control": {
      "url": "http://127.0.0.1:18001/",
      "hostname": "pr-burst-control",
      "revision": "<40 lowercase hex characters>",
      "image_digest": "sha256:<64 lowercase hex characters>",
      "config_sha256": "<64 lowercase hex characters>"
    },
    "candidate": {
      "url": "http://127.0.0.1:18002/",
      "hostname": "pr-burst-candidate",
      "revision": "<40 lowercase hex characters>",
      "image_digest": "sha256:<64 lowercase hex characters>",
      "config_sha256": "<64 lowercase hex characters>"
    }
  }
}
```

## Run

Use Go 1.22 or later and Python 3.11 or later. Run the measured comparison on a Linux host with access to the private canary endpoints and local CPU counters. For Lambo, keep the benchmark inputs, binary and results in its private task directory.

```sh
cd scripts/burst-replay
go build -o "$REPLAY_CLIENT" .
python3 compare.py preflight --client "$REPLAY_CLIENT" --manifest "$MANIFEST" \
  --corpus "$CORPUS" --oracle "$ORACLE" --widths "$WIDTHS"
python3 compare.py run --client "$REPLAY_CLIENT" --manifest "$MANIFEST" \
  --corpus "$CORPUS" --oracle "$ORACLE" --widths "$WIDTHS" --output "$NEW_RESULT_DIR"
python3 compare.py summarize "$NEW_RESULT_DIR/record.json"
```

The offline preflight validates the inputs. A run starts with private canary status and response checks and a host CPU headroom sample. Each rotation tests each arm once. The two-arm schedule alternates the order, and the three-arm schedule visits all six orders. Every trial warms up for eight seconds and offers traffic for 30 seconds with 16 in-flight single envelopes and 16 in-flight batch envelopes. The cohort rates are 601 singles and 617 arrays per second. Client queues hold up to 128 pending envelopes each. The report counts calls skipped because a queue was full. A response or oracle mismatch aborts the run. The final probes check both single and batch requests again.

The private results directory must be new. The runner saves raw windows in `record.json` and detailed comparisons in `summary.json`. It records backend identities and activity, host load, per-rotation throughput, and batch p95 and p99. It rejects oracle errors, missing trials, unequal offered workload, changed backend identities, and changes to the observed latency-queue drop counters. Image and config identities are operator-verified manifest inputs. The benchmark reports a canary comparison against production backends. Its HTTP timings exclude the public ingress path.

The Linux measurement host needs CPU PSI in `/proc/pressure/cpu`. Each measured
window records host busy time, the percentage of time at least one task waited
for CPU, and the median and peak runnable task counts sampled every half second.
Runnable counts include tasks currently executing. The report keeps all
rotations and separately counts host-comparable pairs. It flags a pair when
busy time differs by more than 5 percentage points, CPU PSI by more than 3
points, or the median runnable count by more than 12 tasks. A flagged pair
remains visible in the raw results. Earlier records can still be summarized,
with host comparability reported as unavailable.

## Validate locally

```sh
go test ./...
go vet ./...
python3 -m unittest -v
```
