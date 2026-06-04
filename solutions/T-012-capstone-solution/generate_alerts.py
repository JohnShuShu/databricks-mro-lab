"""Synthetic engine alert event generator (T-012 capstone reference).

Emits 5,000–20,000 alert events for engines that exist in the main
generator's output. Same dirtiness rules: whitespace, casing,
duplicates, late arrivals, occasional nulls.

Usage:
    python solutions/T-012-capstone-solution/generate_alerts.py \\
        --out data/raw \\
        --n 10000

Run AFTER scripts/generate_data.py — this reads the existing engine
list to get realistic ESN values.
"""

from __future__ import annotations

import argparse
import csv
import random
from datetime import datetime, timedelta
from pathlib import Path

ALERT_TYPES = [
    "EGT_HIGH",      # exhaust gas temperature
    "VIB_HIGH",      # vibration
    "FUEL_FLOW_LOW",
    "OIL_PRESSURE_LOW",
    "N1_OVERSPEED",  # fan speed
    "N2_OVERSPEED",  # core speed
]
SEVERITIES = ["LOW", "MEDIUM", "HIGH"]
PHASES = ["TAKEOFF", "CLIMB", "CRUISE", "DESCENT", "LANDING", "TAXI"]

# Same dirtiness as the main generator
DIRT = {
    "whitespace_in_codes": 0.08,
    "casing_in_codes":     0.05,
    "null_in_required":    0.01,
    "duplicate_rows":      0.03,
    "late_arrival":        0.02,
}


def maybe_dirty(value: str, rng: random.Random) -> str:
    if not value:
        return value
    if rng.random() < DIRT["whitespace_in_codes"]:
        value = " " + value if rng.random() < 0.5 else value + " "
    if rng.random() < DIRT["casing_in_codes"]:
        value = value.lower() if rng.random() < 0.5 else value.swapcase()
    return value


def maybe_null(value, rng):
    if rng.random() < DIRT["null_in_required"]:
        return None
    return value


def ingest_ts(base: datetime, rng) -> str:
    if rng.random() < DIRT["late_arrival"]:
        delta = timedelta(days=rng.randint(2, 5), hours=rng.randint(0, 23))
    else:
        delta = timedelta(hours=rng.randint(0, 6), minutes=rng.randint(0, 59))
    return (base + delta).strftime("%Y-%m-%dT%H:%M:%SZ")


def load_existing_esns(out_dir: Path) -> list[str]:
    """Read the shop_visit CSV to get the set of valid ESN values, so
    alerts reference real engines."""
    src = out_dir / "shop_visit" / "shop_visit.csv"
    if not src.exists():
        raise FileNotFoundError(
            f"{src} not found. Run scripts/generate_data.py first."
        )
    esns = set()
    with src.open() as f:
        reader = csv.DictReader(f)
        for row in reader:
            esn = (row.get("esn") or "").strip()
            if esn:
                esns.add(esn)
    return sorted(esns)


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--out", required=True, help="Output base dir (matches main generator)")
    p.add_argument("--n", type=int, default=10000, help="Number of alert events")
    p.add_argument("--seed", type=int, default=42)
    args = p.parse_args()

    rng = random.Random(args.seed)
    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)

    esns = load_existing_esns(out)
    print(f"Generating {args.n:,} alert events across {len(esns):,} engines")

    today = datetime.utcnow().replace(hour=12, minute=0, second=0, microsecond=0)
    window_start = today - timedelta(days=90)

    rows = []
    for i in range(args.n):
        esn = rng.choice(esns)
        alert_type = rng.choice(ALERT_TYPES)
        severity = rng.choices(SEVERITIES, weights=[6, 3, 1])[0]  # most LOW, few HIGH
        phase = rng.choice(PHASES)
        running_hr = rng.randint(50, 25_000)
        detected = window_start + timedelta(
            seconds=rng.randint(0, int((today - window_start).total_seconds()))
        )
        rows.append([
            f"AL-{i + 1000000:08d}",
            maybe_null(maybe_dirty(esn, rng), rng),
            maybe_dirty(alert_type, rng),
            maybe_dirty(severity, rng),
            detected.strftime("%Y-%m-%dT%H:%M:%SZ"),
            maybe_dirty(phase, rng),
            running_hr,
            ingest_ts(detected, rng),
        ])

    # Sprinkle duplicates
    final = []
    for r in rows:
        final.append(r)
        if rng.random() < DIRT["duplicate_rows"]:
            final.append(r)

    target = out / "engine_alert" / "engine_alert.csv"
    target.parent.mkdir(parents=True, exist_ok=True)
    with target.open("w", newline="") as f:
        w = csv.writer(f)
        w.writerow([
            "alert_id", "esn", "alert_type", "severity", "detected_at",
            "flight_phase", "engine_running_hr", "ingest_ts",
        ])
        w.writerows(final)
    print(f"  wrote {len(final):,} rows  →  {target}")


if __name__ == "__main__":
    main()
