"""Example: visualize how `burst` shapes the rate limiter's message timing.

Fires two batches of queries through the same `Resolver` (so the limiter's
token bucket carries state across both), with a deliberate idle gap between
them, and plots response counts as mirrored waveforms in fixed-width time
bins. The shaded idle gap uses measured timestamps, not an estimated batch
duration. Both panels share time and count scales:

  - `burst=<default ceil(rate)>` (the old default, pre-0.3): the idle gap lets
    the bucket refill, so the second batch arrives as an instant burst before
    settling back into steady pacing.
  - `burst=None` (the current default, strict pacing): no credit accumulates
    from the idle gap, so both batches are paced evenly at `1/rate_limit`
    seconds apart from the moment they start, with no burst at all.

Run: python examples/rate_limit_distribution.py
"""

from __future__ import annotations

import math
import time
from dataclasses import dataclass
from pathlib import Path
from typing import List, Optional

import matplotlib
import numpy as np

matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.axes import Axes
from matplotlib.ticker import FuncFormatter, MaxNLocator

import presolv as p
from tests.conftest import MockDns

RATE = 500.0          # queries/sec
BATCH_1 = 200         # queries fired immediately at t=0
IDLE_GAP = 0.5        # seconds of silence between batch 1 and batch 2
BATCH_2 = 800          # queries fired as fast as possible after the gap
WINDOW = 2.5          # minimum seconds shown; expands to include every response
BIN_WIDTH = 0.02      # seconds per event-count bin


@dataclass
class Measurement:
    arrivals: List[float]
    idle_start: float
    idle_end: float


def run(mock: MockDns, burst: Optional[int]) -> Measurement:
    """Measure response arrivals and the actual pause between batches."""
    with p.Resolver(
        nameservers=[mock.ns], rate_limit=RATE, burst=burst,
        retries=0, concurrency=BATCH_1 + BATCH_2 + 10,
    ) as r:
        t0 = time.perf_counter()
        queries = [p.Query(qname="probe.example.com") for _ in range(BATCH_1)]
        arrivals = [time.perf_counter() - t0 for _ in r.resolve(queries)]

        idle_start = time.perf_counter() - t0
        time.sleep(IDLE_GAP)
        idle_end = time.perf_counter() - t0

        queries = [p.Query(qname="probe.example.com") for _ in range(BATCH_2)]
        arrivals += [time.perf_counter() - t0 for _ in r.resolve(queries)]
    return Measurement(sorted(arrivals), idle_start, idle_end)


def plot(ax: Axes, measurement: Measurement, title: str, window: float) -> None:
    bins = np.linspace(0, window, round(window / BIN_WIDTH) + 1)
    counts, edges = np.histogram(measurement.arrivals, bins=bins)
    ax.stairs(counts, edges, baseline=0, fill=True, color="C0", alpha=0.75)
    ax.stairs(-counts, edges, baseline=0, fill=True, color="C0", alpha=0.75)
    ax.axhline(0, color="C0", linewidth=0.5)
    ax.axvspan(
        measurement.idle_start, measurement.idle_end, color="grey", alpha=0.2,
        label=f"measured idle gap: {measurement.idle_end - measurement.idle_start:.3f}s",
    )
    ax.set_xlim(0, window)
    ax.yaxis.set_major_locator(MaxNLocator(integer=True, symmetric=True))
    ax.yaxis.set_major_formatter(FuncFormatter(lambda value, _: f"{abs(value):g}"))
    ax.set_ylabel(f"events / {BIN_WIDTH * 1000:g} ms\n(mirrored)")
    ax.set_title(title)
    ax.set_xlabel("time (s)")
    ax.grid(axis="y", alpha=0.2)
    ax.legend(loc="upper right", fontsize=8)


def main() -> None:
    mock = MockDns()
    try:
        old_default_burst = max(1, math.ceil(RATE))  # pre-0.3 default
        bursty = run(mock, burst=old_default_burst)
        paced = run(mock, burst=None)  # current default: strict pacing, no burst
    finally:
        mock.close()

    window = math.ceil(
        max(WINDOW, bursty.arrivals[-1], paced.arrivals[-1]) / BIN_WIDTH
    ) * BIN_WIDTH
    fig, (top, bottom) = plt.subplots(2, 1, figsize=(10, 6), sharex=True, sharey=True)
    plot(top, bursty, f"burst={old_default_burst} (old default) \u2014 idle gap refills the bucket", window)
    plot(bottom, paced, "burst=None (current default) \u2014 strict pacing, no burst", window)
    fig.suptitle(f"response-count waveform, rate_limit={RATE:g}/s")
    fig.tight_layout()

    out_path = Path(__file__).with_name("rate_limit_distribution.png")
    fig.savefig(out_path, dpi=150)
    plt.close(fig)
    print(f"saved plot to {out_path}")


if __name__ == "__main__":
    main()
