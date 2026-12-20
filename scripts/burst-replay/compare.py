#!/usr/bin/env python3
"""Compare two or three private web3-proxy canaries with a frozen burst workload."""

import argparse
import hashlib
import ipaddress
import itertools
import json
import os
import re
import signal
import statistics
import subprocess
import time
import urllib.request
from pathlib import Path
from urllib.parse import urlsplit

import host_pressure

PROFILES = {"singles": 601, "batches": 617}
STATUS_TIMEOUT_SECONDS = 4
BACKEND_FIELDS = ("web3_clientVersion", "total_requests", "backend_batch_requests",
                  "latency_queues", "batch_latency_queue")


def require(condition, message):
    if not condition:
        raise ValueError(message)


def private_endpoint(value):
    url = urlsplit(value)
    address = ipaddress.ip_address(url.hostname)
    local = (address.is_loopback or address in ipaddress.ip_network("10.0.0.0/8")
             or address in ipaddress.ip_network("172.16.0.0/12")
             or address in ipaddress.ip_network("192.168.0.0/16")
             or address in ipaddress.ip_network("fc00::/7"))
    require(url.scheme == "http" and url.path == "/" and url.port and local and
            not (url.username or url.password or url.query or url.fragment),
            "canary URL must use a private IP, explicit port, and root path")
    return value


def read_manifest(path):
    manifest = json.loads(path.read_text())
    require(re.fullmatch(r"0x[0-9a-f]+", manifest["block"]), "expected a pinned block")
    require(len(manifest["backends"]) >= 2 and
            len(set(manifest["backends"])) == len(manifest["backends"]),
            "list at least two distinct production backend names")
    arms = manifest["arms"]
    require(len(arms) in (2, 3) and "control" in arms, "expected control and one or two candidates")
    require(len({private_endpoint(arm["url"]) for arm in arms.values()}) == len(arms),
            "canary URLs must be distinct")
    require(len({arm["hostname"] for arm in arms.values()}) == len(arms),
            "canary hostnames must be distinct")
    for arm in arms.values():
        require(re.fullmatch(r"[0-9a-f]{40}", arm["revision"]) and
                re.fullmatch(r"sha256:[0-9a-f]{64}", arm["image_digest"]) and
                re.fullmatch(r"[0-9a-f]{64}", arm["config_sha256"]),
                "supply exact commit, image digest and config hash for each canary")
        require(re.fullmatch(r"pr-burst-[a-z0-9-]+", arm["hostname"]),
                "expected a dedicated canary name beginning with pr-burst-")
    require(len({(arm["image_digest"], arm["config_sha256"]) for arm in arms.values()}) == len(arms),
            "use distinct canary image and config combinations")
    return manifest


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def snapshot(arm, backend_names):
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}), NoRedirect())
    with opener.open(arm["url"] + "status", timeout=STATUS_TIMEOUT_SECONDS) as response:
        status = json.load(response)
    require(status["hostname"] == arm["hostname"], "canary hostname changed")
    rpcs = status["balanced_rpcs"]
    rows = {row["name"]: row for row in rpcs["conns"]}
    require(set(rows) == set(backend_names), "backend membership changed")
    synced = {row.split()[0] for row in rpcs["synced_connections"]}
    require(set(rows) == synced and all(row["healthy"] for row in rows.values()),
            "canary backends must be healthy and synced")
    return {"hostname": status["hostname"], "version": status["version"],
            "head": int(status["head_block_num"], 16),
            "backends": {name: {key: row.get(key) for key in BACKEND_FIELDS}
                         for name, row in rows.items()}}


def fingerprint(status):
    return {name: row["web3_clientVersion"] for name, row in status["backends"].items()}


def queue_totals(row):
    queues = row["latency_queues"] or []
    batch_queue = row["batch_latency_queue"]
    if batch_queue:
        queues = [*queues, batch_queue]
    return {str(queue["id"]): queue["dropped_full"] + queue["dropped_closed"]
            for queue in queues}


def counter_deltas(before, after):
    require(before["version"] == after["version"] and
            fingerprint(before) == fingerprint(after), "canary or backend version changed")
    backends = {}
    for name, start in before["backends"].items():
        end = after["backends"][name]
        start_drops = queue_totals(start)
        end_drops = queue_totals(end)
        require(start_drops == end_drops, "backend latency queue changed or dropped samples")
        attempts = end["total_requests"] - start["total_requests"]
        frames = end["backend_batch_requests"] - start["backend_batch_requests"]
        require(attempts >= 0 and frames >= 0, "backend counters reset")
        backends[name] = {"attempts": attempts, "batch_frames": frames}
    return backends


def client_command(args, manifest, group):
    command = [str(args.client), "--corpus", str(args.corpus), "--oracle", str(args.oracle),
               "--block", manifest["block"]]
    if group == "batches":
        command += ["--batch-widths", str(args.widths)]
    return command


def clients(args, manifest, arm, seconds=None, host=None):
    timed = seconds is not None
    start = time.time_ns() + 5_000_000_000
    processes = {}
    expires = time.monotonic() + (seconds + 25 if timed else 65)
    try:
        for group, rate in PROFILES.items():
            command = [*client_command(args, manifest, group), "--url", arm["url"]]
            if timed:
                command += ["--seconds", str(seconds), "--rate", str(rate),
                            "--start-at-unix-ns", str(start)]
            else:
                command += ["--probe", "32" if group == "singles" else "4"]
            processes[group] = subprocess.Popen(
                command, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
                env=dict(os.environ, GOMAXPROCS="4"))
        if host is not None:
            time.sleep(max(0, (start - time.time_ns()) / 1_000_000_000))
            with host_pressure.measure() as measurement:
                result = collect_clients(processes, expires, start)
            host.update(measurement)
            return result
        return collect_clients(processes, expires, start if timed else None)
    finally:
        for process in processes.values():
            if process.poll() is None:
                process.kill()
            process.communicate()


def collect_clients(processes, expires, start):
    result = {}
    for group, process in processes.items():
        output, _ = process.communicate(timeout=max(0.1, expires - time.monotonic()))
        require(process.returncode == 0, f"replay client failed for {group}")
        result[group] = json.loads(output)
        validate_report(result[group])
        if start is not None:
            require(result[group]["started_at_unix_ns"] == start, "client missed the shared start")
    return result


def validate_report(report):
    require(report["errors"] == 0 and report["elapsed_seconds"] > 0 and
            0 < report["completed"] <= report["offered_items"] and
            0 < report["packets_completed"] <= report["offered_packets"] and
            report["completed"] + report["dropped_items"] == report["offered_items"] and
            report["packets_completed"] + report["dropped_packets"] == report["offered_packets"],
            "invalid offer and completion accounting")


def make_orders(arms):
    names = ["control", *sorted(set(arms) - {"control"})]
    if len(names) == 2:
        return [names, names[::-1]] * 3
    orders = list(itertools.permutations(names))
    return [list(orders[index]) for index in (0, 5, 3, 1, 4, 2)]


def save(record, directory):
    temporary = directory / "record.tmp"
    temporary.write_text(json.dumps(record, indent=2) + "\n")
    temporary.replace(directory / "record.json")


def file_hashes(args):
    hashes = {}
    for name in ("client", "manifest", "corpus", "oracle", "widths"):
        with getattr(args, name).open("rb") as file:
            hashes[name] = hashlib.file_digest(file, "sha256").hexdigest()
    return hashes


def run(args, manifest, hashes):
    arms = manifest["arms"]
    orders = make_orders(arms)
    initial = {name: snapshot(arm, manifest["backends"]) for name, arm in arms.items()}
    initial_versions = {name: fingerprint(status) for name, status in initial.items()}
    require(all(value == initial_versions["control"] for value in initial_versions.values()),
            "canary backend client versions differ")
    block = int(manifest["block"], 16)
    require(all(status["head"] >= block for status in initial.values()),
            "canary head is below the pinned block")

    headroom_start = host_pressure.cpu()
    time.sleep(10)
    require(host_pressure.busy(headroom_start, host_pressure.cpu()) <= 85, "load guard needs at least 15% idle host CPU")
    old_umask = os.umask(0o077)
    try:
        args.output.mkdir()
        record = {"state": "running", "block": manifest["block"], "orders": orders,
                  "images": {name: {key: arm[key] for key in ("revision", "image_digest", "config_sha256")}
                             for name, arm in arms.items()},
                  "hashes": hashes, "backend_versions": initial_versions["control"], "trials": []}
        save(record, args.output)
        try:
            for arm in arms.values():
                clients(args, manifest, arm)
            for index, order in enumerate(orders):
                for name in order:
                    arm = arms[name]
                    warmup_start = snapshot(arm, manifest["backends"])
                    require(fingerprint(warmup_start) == initial_versions[name],
                            "backend version changed before warmup")
                    clients(args, manifest, arm, seconds=8)
                    sample_start = snapshot(arm, manifest["backends"])
                    host = {}
                    reports = clients(args, manifest, arm, seconds=30, host=host)
                    sample_end = snapshot(arm, manifest["backends"])
                    deltas = counter_deltas(sample_start, sample_end)
                    counter_deltas(warmup_start, sample_end)
                    record["trials"].append(
                        {"rotation": index, "arm": name, "host_busy_pct": host["busy_pct"], "host": host,
                         "backends": deltas, "reports": reports})
                    print(f"completed rotation {index + 1}: {name}", flush=True)
                    save(record, args.output)
            for name, arm in arms.items():
                clients(args, manifest, arm)
                final = snapshot(arm, manifest["backends"])
                require(fingerprint(final) == initial_versions[name] and
                        final["version"] == initial[name]["version"],
                        "canary or backend version changed")
            require(file_hashes(args) == hashes, "an input changed during replay")
            record["state"] = "complete"
            summary = summarize(record)
            (args.output / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
        except BaseException:
            record["state"] = "incomplete"
            raise
        finally:
            save(record, args.output)
    finally:
        os.umask(old_umask)


def summarize(record):
    require(record["state"] == "complete", "cannot summarize incomplete run")
    orders = record["orders"]
    require(orders == make_orders(record["images"]), "unexpected rotation order")
    expected = [(i, name) for i, order in enumerate(orders) for name in order]
    trials = record["trials"]
    require([(trial["rotation"], trial["arm"]) for trial in trials] == expected,
            "trial order does not match the complete comparison")
    rows = {name: [] for name in orders[0]}
    common_offers = None
    for trial in trials:
        reports = trial["reports"]
        require(set(reports) == set(PROFILES), "expected singles and batch reports")
        for report in reports.values():
            validate_report(report)
        starts = {report["started_at_unix_ns"] for report in reports.values()}
        require(len(starts) == 1, "trial cohorts did not start together")
        offered = {group: (report["offered_packets"], report["offered_items"])
                   for group, report in reports.items()}
        if common_offers is None:
            common_offers = offered
        require(offered == common_offers, "trials did not offer the same workload")
        elapsed = max(report["elapsed_seconds"] for report in reports.values())
        completed = sum(report["completed"] for report in reports.values())
        rows[trial["arm"]].append({
            "seconds": elapsed, "completed": completed, "rpc_s": completed / elapsed,
            "unsent": sum(report["dropped_items"] for report in reports.values()),
            "host_busy_pct": trial["host_busy_pct"], "host": trial.get("host"),
            "batch_p95_ms": reports["batches"]["p95_ms"],
            "batch_p99_ms": reports["batches"]["p99_ms"],
        })
    summary = {}
    for name, arm in rows.items():
        changes = [100 * (trial["rpc_s"] / control["rpc_s"] - 1)
                   for trial, control in zip(arm, rows["control"], strict=True)]
        limits = [host_pressure.pair_limits(control["host"], trial["host"])
                  for trial, control in zip(arm, rows["control"], strict=True)]
        comparable = [change for change, reasons in zip(changes, limits, strict=True) if not reasons]
        summary[name] = {
            "completed_rpc_per_s": sum(trial["completed"] for trial in arm) /
            sum(trial["seconds"] for trial in arm),
            "vs_control_by_rotation_pct": changes,
            "matched_median_pct": statistics.median(changes),
            "host_pair_limits": limits,
            "comparable_rotations": len(comparable),
            "comparable_matched_median_pct": statistics.median(comparable) if comparable else None,
            "rotations_ahead": sum(change > 0 for change in changes),
            "median_batch_p95_ms": statistics.median(trial["batch_p95_ms"] for trial in arm),
            "median_batch_p99_ms": statistics.median(trial["batch_p99_ms"] for trial in arm),
            "offered_logical_calls": sum(value[1] for value in common_offers.values()) * len(arm),
            "unsent_logical_calls": sum(trial["unsent"] for trial in arm),
            "rotations": arm,
        }
    return summary


def stop(_signal, _frame):
    raise KeyboardInterrupt


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    actions = parser.add_subparsers(dest="command", required=True)
    for command in ("preflight", "run"):
        action = actions.add_parser(command)
        for name in ("client", "manifest", "corpus", "oracle", "widths"):
            action.add_argument(f"--{name}", type=Path, required=True)
        if command == "run":
            action.add_argument("--output", type=Path, required=True)
    action = actions.add_parser("summarize")
    action.add_argument("record", type=Path)
    args = parser.parse_args()

    if args.command == "summarize":
        for name, arm in summarize(json.loads(args.record.read_text())).items():
            print(f"{name:20} {arm['completed_rpc_per_s']:10,.1f} RPC/s   "
                  f"{arm['matched_median_pct']:+.2f}% matched median   "
                  f"batch p95/p99 {arm['median_batch_p95_ms']:.1f}/{arm['median_batch_p99_ms']:.1f} ms")
            if name != "control":
                print(f"  host-comparable rotations: {arm['comparable_rotations']}/{len(arm['rotations'])}")
                if arm["comparable_matched_median_pct"] is not None:
                    print(f"  comparable matched median: {arm['comparable_matched_median_pct']:+.2f}%")
        return

    args.client = args.client.resolve()
    manifest = read_manifest(args.manifest)
    for group in PROFILES:
        subprocess.run([*client_command(args, manifest, group), "--validate-inputs"],
                       check=True, timeout=20)
    if args.command == "preflight":
        return
    signal.signal(signal.SIGTERM, stop)
    hashes = file_hashes(args)
    run(args, manifest, hashes)


if __name__ == "__main__":
    main()
