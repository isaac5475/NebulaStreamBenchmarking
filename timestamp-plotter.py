#!/usr/bin/env python3
"""
Plot timestamps over time from sensor data.

Supports two input formats:

1. CSV format (like BME280 sensor data):
   sensor_id;sensor_type;location;lat;lon;timestamp;pressure;altitude;...;temperature;humidity
   18858;BME280;9558;50.178;8.370;2020-01-01T00:00:00;100195.00;;;-0.81;100.00

2. Log format with millisecond timestamps:
   237,sensor=141 window=[...] avg=4.280,1780849502772,1780849503009
"""

import sys
from collections import defaultdict
from datetime import datetime, timedelta
from typing import List, Dict

import matplotlib.pyplot as plt
import numpy as np


def parse_csv_line(line: str, delimiter: str = ";") -> datetime | None:
    """Parse ISO 8601 timestamp from CSV line (semicolon-delimited)."""
    line = line.strip()
    if not line or line.startswith("#"):
        return None

    parts = line.split(delimiter)
    if len(parts) < 6:
        return None

    try:
        # Expect ISO 8601 format at position 5
        timestamp_str = parts[5]
        return datetime.fromisoformat(timestamp_str)
    except (ValueError, IndexError):
        return None


def parse_log_line(line: str, delimiter: str = ",") -> datetime | None:
    """Parse millisecond timestamp from log line (comma-delimited)."""
    line = line.strip()
    if not line:
        return None

    parts = line.split(delimiter)
    if len(parts) < 6:
        return None

    try:
        # Expect millisecond timestamp at position 5
        timestamp_ms = int(parts[5])
        timestamp_s = timestamp_ms / 1000
        return datetime.fromtimestamp(timestamp_s)
    except (ValueError, IndexError):
        return None


def load(path: str, format_type: str = "auto") -> List[datetime]:
    """Load timestamps from file.

    Args:
        path: Path to input file
        format_type: "csv" (semicolon), "log" (comma), or "auto" (detect)

    Returns:
        List of datetime objects
    """
    timestamps = []

    with open(path) as f:
        for line in f:
            if format_type == "csv" or (format_type == "auto" and ";" in line):
                result = parse_csv_line(line)
            else:
                result = parse_log_line(line)

            if result:
                timestamps.append(result)

    return timestamps


def plot(
        day_to_timestamps: Dict[int, List[datetime]],
        output_path: str | None = None,
        title: str = "Timestamps Over Time"
) -> None:
    """Plot timestamps as a time series.

    Args:
        day_to_timestamps: List of datetime objects
        output_path: Path to save plot (or None to display)
        title: Plot title
    """
    if not day_to_timestamps:
        print("No timestamps to plot")
        return

    plt.figure(figsize=(12, 6))
    cmap = plt.colormaps['plasma']
    colors = cmap(np.linspace(0, 1, len(day_to_timestamps) + 1))

    for day_ind, timestamps in day_to_timestamps.items():
        first_ts = timestamps[0]
        start_day = datetime(year=first_ts.year, month=first_ts.month, day=first_ts.day)
        next_day = start_day + timedelta(days=1)
        differences = [(x - first_ts).total_seconds() for x in timestamps]

        # Plot as time series with index on X-axis
        plt.scatter(
            differences,
            [day_ind for _ in timestamps],
            marker='o',
            linestyle='-',
            linewidth=1,
            color=colors[day_ind],
            label=f"{day_ind}",
        )

    day = (next_day - start_day)
    plt.xlim(0, day.total_seconds())
    plt.ylim(0, max(day_to_timestamps.keys()) + 1)
    day_range = range(0, 24)
    plt.xticks(np.arange(0, day.total_seconds(), step=day.total_seconds() / 24), [f"{x}:00" for x in range(24)], rotation=45)
    plt.xlabel("Daytime", fontsize=12)
    plt.ylabel("Days of the month")
    plt.title(title, fontsize=14)
    plt.grid(True, alpha=0.3)
    plt.tight_layout()

    if output_path:
        plt.savefig(output_path, dpi=150)
        print(f"✓ Saved to {output_path}")
    else:
        plt.show()


def print_stats(timestamps: List[datetime]) -> None:
    """Print statistics about timestamps."""
    if not timestamps:
        return

    print(f"\n📊 Statistics:")
    print(f"  Total points: {len(timestamps)}")
    print(f"  First: {timestamps[0]}")
    print(f"  Last: {timestamps[-1]}")
    print(f"  Duration: {timestamps[-1] - timestamps[0]}")

    # Calculate time between points
    if len(timestamps) > 1:
        intervals = [
            (timestamps[i + 1] - timestamps[i]).total_seconds()
            for i in range(len(timestamps) - 1)
        ]
        avg_interval = sum(intervals) / len(intervals)
        min_interval, max_interval = min(intervals), max(intervals)
        timestamps_non_decreasing = True
        for timestamp in range(0, len(timestamps) - 1):
            if timestamps[timestamp] > timestamps[timestamp + 1]:
                timestamps_non_decreasing = False
        print(f"  Avg interval: {avg_interval:.2f} seconds")
        print(f"  Min interval: {min_interval:.2f} seconds")
        print(f"  Max interval: {max_interval:.2f} seconds")
        print(f"  Timestamps don't decrease: {timestamps_non_decreasing}")


if __name__ == "__main__":
    # Parse command line arguments
    log_file = sys.argv[1] if len(sys.argv) > 1 else "data.csv"
    out_file = sys.argv[2] if len(sys.argv) > 2 else None

    # Detect format from file extension
    file_format = "csv" if log_file.endswith(".csv") else "log"

    print(f"📂 Loading {log_file} ({file_format} format)...")

    timestamp_list = load(log_file, format_type=file_format)

    timestamp_days = defaultdict(list)
    for timestamp in timestamp_list:
        timestamp_days[timestamp.day].append(timestamp)

    if not timestamp_list:
        print("❌ No data parsed — check the file path and format.")
        sys.exit(1)

    print_stats(timestamp_list)
    plot(timestamp_days, out_file)
