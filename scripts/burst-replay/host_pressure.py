"""Linux host CPU counters and runnable-task samples for a replay window."""

from contextlib import contextmanager
from pathlib import Path
from statistics import median
from threading import Event, Thread
from time import monotonic


def cpu():
    return [int(stat) for stat in Path("/proc/stat").read_text().splitlines()[0].split()[1:9]]


def busy(before, after):
    delta = [later - earlier for earlier, later in zip(before, after, strict=True)]
    if sum(delta) <= 0:
        raise ValueError("host CPU counters did not advance")
    return 100 * (1 - (delta[3] + delta[4]) / sum(delta))


def pressure_total():
    line = Path("/proc/pressure/cpu").read_text().splitlines()[0]
    if not line.startswith("some "):
        raise ValueError("missing Linux CPU PSI some counter")
    return int(line.split(" total=", 1)[1])


def runnable():
    return int(Path("/proc/loadavg").read_text().split()[3].split("/")[0])


@contextmanager
def measure():
    """Populate a report once the offer window and drain have completed."""
    stop = Event()
    counts = [runnable()]
    errors = []
    report = {}

    def sample():
        try:
            while not stop.wait(0.5):
                counts.append(runnable())
        except (OSError, ValueError) as error:
            errors.append(error)

    thread = Thread(target=sample)
    start = monotonic()
    cpu_start = cpu()
    pressure_start = pressure_total()
    thread.start()
    try:
        yield report
    finally:
        stop.set()
        thread.join()
        if errors:
            raise RuntimeError("failed to sample the host runnable count") from errors[0]
        pressure_us = pressure_total() - pressure_start
        if pressure_us < 0:
            raise ValueError("host CPU pressure counter reset")
        report.update(
            busy_pct=busy(cpu_start, cpu()),
            psi_some_pct=pressure_us / ((monotonic() - start) * 10_000),
            runnable_median=median(counts),
            runnable_peak=max(counts),
            runnable_samples=len(counts),
        )


# Set these before looking at the result. PSI and busy are percentage points.
# Runnable tasks include running tasks, so compare counts on the same host.
MAX_PAIR_DELTAS = {"busy_pct": 5, "psi_some_pct": 3, "runnable_median": 12}


def pair_limits(control, candidate):
    if control is None or candidate is None:
        return ["missing host pressure measurements"]
    return [field for field, limit in MAX_PAIR_DELTAS.items()
            if abs(candidate[field] - control[field]) > limit]
