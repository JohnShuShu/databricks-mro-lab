"""Synthetic AeroLift MRO data generator.

Produces CSV files under --out simulating one month of MRO operations:
shop visits, work orders, part movements, hold codes, technicians, and
reference data. The data is deliberately dirty (whitespace, casing,
duplicates, late arrivals, occasional nulls) so the silver-layer
exercises in Module 2 have real problems to solve.

Usage:
    python scripts/generate_data.py --out data/raw
    python scripts/generate_data.py --out data/raw --rows-multiplier 10  # for OOM ticket
"""

from __future__ import annotations

import argparse
import csv
import random
from dataclasses import dataclass
from datetime import datetime, timedelta
from pathlib import Path

import numpy as np
from faker import Faker

# ---------------------------------------------------------------------------
# Tunables
# ---------------------------------------------------------------------------

# These define one month of "base scale" operations. --rows-multiplier
# scales linearly; multiplier=10 is what the Module 5 OOM ticket targets.
BASE_ENGINES = 800            # active engines across all customers
BASE_VISITS_PER_MONTH = 240   # ≈8 inductions/day across 3 shops
DAYS_OF_HISTORY = 35          # we generate 35 days so silver has watermark slack

# Run reference window (anchored so generated data is always "recent")
TODAY = datetime.utcnow().replace(hour=6, minute=0, second=0, microsecond=0)
WINDOW_START = TODAY - timedelta(days=DAYS_OF_HISTORY)

# Reference data (small, hand-curated for realism)
ENGINE_FAMILIES = [
    ("CFM56", ["CFM56-5B", "CFM56-7B"]),
    ("LEAP",  ["LEAP-1A", "LEAP-1B"]),
    ("GE90",  ["GE90-115B"]),
    ("CF34",  ["CF34-8C", "CF34-10E"]),
]

CUSTOMERS = [
    # (code, name, contract_type, base_tat_days)
    ("UAL", "United Airlines",     "CSA",   75),
    ("DAL", "Delta Air Lines",     "CSA",   80),
    ("LUV", "Southwest Airlines",  "T&M",   95),
    ("AAL", "American Airlines",   "CSA",   78),
    ("FFT", "Frontier",            "T&M",  100),
]

SHOPS = [
    # (code, location)
    ("ATL", "Atlanta, GA"),
    ("DFW", "Dallas, TX"),
    ("CAR", "Cardiff, UK"),
]

WORKSCOPES = ["Light", "Medium", "Heavy", "Performance Restoration"]

GATES = [
    "G0_Parking_Lot", "G0_BSI_Workscope", "G1_Disassembly",
    "G1_Cleaning_NDT_Inspection", "G2_Repair_Material",
    "G3_Assembly", "G3_Test", "Ship",
]

HOLD_REASONS = [
    "MATERIAL_SHORTAGE", "ENGINEERING_DISPOSITION", "CUSTOMER_HOLD",
    "QC_REJECTION", "VENDOR_DELAY", "TOOLING_UNAVAILABLE",
]

# Dirtiness rates — what fraction of rows get each problem.
# Realistic for a poorly-governed upstream extract.
DIRT = {
    "whitespace_in_codes": 0.08,   # leading/trailing spaces
    "casing_in_codes":     0.05,   # lowercase or mixed
    "null_in_required":    0.01,   # 1% of required fields nulled
    "duplicate_rows":      0.03,   # 3% rows duplicated (upstream restart)
    "late_arrival":        0.02,   # 2% rows have created_at >2 days ago
}


# ---------------------------------------------------------------------------
# Utilities
# ---------------------------------------------------------------------------

@dataclass
class Engine:
    esn: str            # Engine Serial Number
    family: str
    model: str
    customer_code: str
    induction_date: datetime
    workscope: str
    contract_tat_days: int
    visit_id: str       # FK to shop_visit
    shop_code: str


def _maybe_dirty(value: str, rng: random.Random) -> str:
    """Apply realistic dirtiness to a code/identifier string."""
    if not isinstance(value, str):
        return value
    if rng.random() < DIRT["whitespace_in_codes"]:
        value = " " + value if rng.random() < 0.5 else value + " "
    if rng.random() < DIRT["casing_in_codes"]:
        value = value.lower() if rng.random() < 0.5 else value.swapcase()
    return value


def _maybe_null(value, rng: random.Random):
    if rng.random() < DIRT["null_in_required"]:
        return None
    return value


def _ingest_ts(base: datetime, rng: random.Random) -> str:
    """Most rows ingest within hours of created_at; ~2% are days late."""
    if rng.random() < DIRT["late_arrival"]:
        delta = timedelta(days=rng.randint(2, 5), hours=rng.randint(0, 23))
    else:
        delta = timedelta(hours=rng.randint(0, 6), minutes=rng.randint(0, 59))
    return (base + delta).strftime("%Y-%m-%dT%H:%M:%SZ")


def _write_csv(path: Path, header: list[str], rows: list[list], rng: random.Random):
    """Write rows to CSV, sprinkling in duplicates per DIRT['duplicate_rows']."""
    path.parent.mkdir(parents=True, exist_ok=True)
    final = []
    for r in rows:
        final.append(r)
        if rng.random() < DIRT["duplicate_rows"]:
            final.append(r)  # exact dup — Module 2 dedupes by PK + ingest_ts
    with path.open("w", newline="") as f:
        w = csv.writer(f)
        w.writerow(header)
        w.writerows(final)
    print(f"  wrote {len(final):>7,} rows  →  {path.relative_to(path.parents[2])}")


# ---------------------------------------------------------------------------
# Generators
# ---------------------------------------------------------------------------

def gen_engines(rng: random.Random, n: int) -> list[Engine]:
    """Build the master list of engines + their current shop visit."""
    engines = []
    fake = Faker()
    Faker.seed(rng.randint(0, 1_000_000))
    for i in range(n):
        family, models = rng.choice(ENGINE_FAMILIES)
        model = rng.choice(models)
        cust = rng.choice(CUSTOMERS)
        shop = rng.choice(SHOPS)
        # ESN: 6-digit number, unique
        esn = f"{700000 + i:06d}"
        # Visit window — induction somewhere in the last 35 days
        induction = WINDOW_START + timedelta(
            days=rng.randint(0, DAYS_OF_HISTORY - 1),
            hours=rng.randint(6, 18),
        )
        # Visit ID: ESN + induction-day stamp (simulates upstream concat)
        visit_id = f"{esn}-{induction.strftime('%Y%m%d')}"
        # TAT varies ±15% around contract baseline
        tat = int(cust[3] * rng.uniform(0.85, 1.15))
        engines.append(Engine(
            esn=esn,
            family=family,
            model=model,
            customer_code=cust[0],
            induction_date=induction,
            workscope=rng.choice(WORKSCOPES),
            contract_tat_days=tat,
            visit_id=visit_id,
            shop_code=shop[0],
        ))
    return engines


def write_shop_visit(out: Path, engines: list[Engine], rng: random.Random):
    rows = []
    for e in engines:
        # ~70% of visits are still in progress; rest have shipped
        is_shipped = rng.random() < 0.30
        ship_date = (
            e.induction_date + timedelta(days=int(e.contract_tat_days * rng.uniform(0.85, 1.20)))
            if is_shipped else None
        )
        # Status reflects current process gate
        if is_shipped:
            status = "SHIPPED"
            current_gate = "Ship"
        else:
            status = "WIP"
            current_gate = rng.choice(GATES[:-1])  # any gate except Ship
        rows.append([
            e.visit_id,
            _maybe_null(_maybe_dirty(e.esn, rng), rng),
            _maybe_dirty(e.customer_code, rng),
            _maybe_dirty(e.shop_code, rng),
            e.family,
            e.model,
            e.workscope,
            e.induction_date.strftime("%Y-%m-%d"),
            ship_date.strftime("%Y-%m-%d") if ship_date else "",
            current_gate,
            status,
            e.contract_tat_days,
            _ingest_ts(e.induction_date, rng),
        ])
    _write_csv(
        out / "shop_visit" / "shop_visit.csv",
        ["visit_id", "esn", "customer_code", "shop_code", "engine_family",
         "engine_model", "workscope", "induction_date", "ship_date",
         "current_gate", "status", "contract_tat_days", "ingest_ts"],
        rows, rng,
    )


def write_work_order(out: Path, engines: list[Engine], rng: random.Random):
    """Each visit has 5–25 work orders, one per major task."""
    rows = []
    wo_seq = 1
    for e in engines:
        n_wos = rng.randint(5, 25)
        for _ in range(n_wos):
            gate = rng.choice(GATES[:-1])
            opened = e.induction_date + timedelta(days=rng.randint(0, 30), hours=rng.randint(0, 23))
            is_closed = rng.random() < 0.6
            closed = opened + timedelta(days=rng.randint(1, 8)) if is_closed else None
            labor_hours = round(rng.uniform(0.5, 40.0), 1)
            rows.append([
                f"WO-{wo_seq:08d}",
                e.visit_id,
                _maybe_dirty(e.esn, rng),
                gate,
                opened.strftime("%Y-%m-%dT%H:%M:%SZ"),
                closed.strftime("%Y-%m-%dT%H:%M:%SZ") if closed else "",
                "CLOSED" if is_closed else "OPEN",
                labor_hours,
                _ingest_ts(opened, rng),
            ])
            wo_seq += 1
    _write_csv(
        out / "work_order" / "work_order.csv",
        ["work_order_id", "visit_id", "esn", "gate", "opened_at",
         "closed_at", "status", "labor_hours", "ingest_ts"],
        rows, rng,
    )


def write_part_movement(out: Path, engines: list[Engine], rng: random.Random):
    """Parts inbound (from vendor) and outbound (to engine assembly).
    This is the largest table — drives the OOM ticket."""
    rows = []
    pm_seq = 1
    # 30–80 part movements per visit
    for e in engines:
        n = rng.randint(30, 80)
        for _ in range(n):
            direction = rng.choice(["INBOUND", "OUTBOUND"])
            event_ts = e.induction_date + timedelta(
                days=rng.randint(-3, 30), hours=rng.randint(0, 23)
            )
            part_no = f"P-{rng.randint(100000, 999999)}"
            qty = rng.randint(1, 12)
            unit_cost = round(rng.uniform(15.0, 8500.0), 2)
            rows.append([
                f"PM-{pm_seq:09d}",
                e.visit_id,
                direction,
                _maybe_dirty(part_no, rng),
                qty,
                unit_cost,
                round(qty * unit_cost, 2),
                event_ts.strftime("%Y-%m-%dT%H:%M:%SZ"),
                _maybe_dirty(f"VND-{rng.randint(100, 999)}", rng),
                _ingest_ts(event_ts, rng),
            ])
            pm_seq += 1
    _write_csv(
        out / "part_movement" / "part_movement.csv",
        ["movement_id", "visit_id", "direction", "part_number", "quantity",
         "unit_cost", "total_cost", "event_ts", "vendor_code", "ingest_ts"],
        rows, rng,
    )


def write_hold_code(out: Path, engines: list[Engine], rng: random.Random):
    """Roughly 40% of visits experience at least one hold."""
    rows = []
    h_seq = 1
    for e in engines:
        if rng.random() > 0.40:
            continue
        n_holds = rng.randint(1, 3)
        for _ in range(n_holds):
            applied_at = e.induction_date + timedelta(days=rng.randint(0, 25))
            hold_days = rng.randint(1, 12)
            released_at = applied_at + timedelta(days=hold_days) if rng.random() < 0.7 else None
            rows.append([
                f"HC-{h_seq:07d}",
                e.visit_id,
                rng.choice(HOLD_REASONS),
                applied_at.strftime("%Y-%m-%dT%H:%M:%SZ"),
                released_at.strftime("%Y-%m-%dT%H:%M:%SZ") if released_at else "",
                _ingest_ts(applied_at, rng),
            ])
            h_seq += 1
    _write_csv(
        out / "hold_code" / "hold_code.csv",
        ["hold_id", "visit_id", "reason_code", "applied_at",
         "released_at", "ingest_ts"],
        rows, rng,
    )


def write_technician(out: Path, rng: random.Random):
    """SCD2-friendly: 200 technicians, some have shop transfers / promotions."""
    fake = Faker()
    Faker.seed(rng.randint(0, 1_000_000))
    rows = []
    for i in range(200):
        emp_id = f"EMP-{20000 + i:05d}"
        shop = rng.choice(SHOPS)[0]
        # Some technicians have multiple history rows (transfers)
        n_history = 1 if rng.random() < 0.7 else rng.randint(2, 3)
        start = WINDOW_START - timedelta(days=rng.randint(180, 1500))
        for h in range(n_history):
            valid_to = start + timedelta(days=rng.randint(120, 600)) if h < n_history - 1 else None
            level = rng.choice(["JR", "STD", "SR", "LEAD"])
            rows.append([
                emp_id,
                fake.name(),
                shop if h == 0 else rng.choice(SHOPS)[0],
                level,
                start.strftime("%Y-%m-%d"),
                valid_to.strftime("%Y-%m-%d") if valid_to else "",
                _ingest_ts(start, rng),
            ])
            if valid_to:
                start = valid_to
    _write_csv(
        out / "technician" / "technician.csv",
        ["employee_id", "full_name", "shop_code", "level",
         "valid_from", "valid_to", "ingest_ts"],
        rows, rng,
    )


def write_engine_master(out: Path, rng: random.Random):
    """Engineering reference data — small dimension."""
    rows = []
    for fam, models in ENGINE_FAMILIES:
        for m in models:
            rows.append([
                fam, m,
                rng.choice(["Narrowbody", "Widebody", "Regional"]),
                rng.randint(20000, 110000),  # rated thrust lbf
            ])
    _write_csv(
        out / "engine_master" / "engine_master.csv",
        ["family", "model", "aircraft_class", "rated_thrust_lbf"],
        rows, rng,
    )


def write_contract_tat(out: Path, rng: random.Random):
    rows = []
    for code, name, ctype, base_tat in CUSTOMERS:
        for fam, _ in ENGINE_FAMILIES:
            tat = base_tat + rng.randint(-5, 5)
            rows.append([code, fam, ctype, tat])
    _write_csv(
        out / "contract_tat" / "contract_tat.csv",
        ["customer_code", "engine_family", "contract_type", "contract_tat_days"],
        rows, rng,
    )


def write_customer_dim(out: Path, rng: random.Random):
    """Static customer reference."""
    rows = [[c[0], c[1], c[2]] for c in CUSTOMERS]
    _write_csv(
        out / "customer" / "customer.csv",
        ["customer_code", "customer_name", "contract_type"],
        rows, rng,
    )


def write_shop_dim(out: Path, rng: random.Random):
    rows = [[s[0], s[1]] for s in SHOPS]
    _write_csv(
        out / "shop" / "shop.csv",
        ["shop_code", "location"],
        rows, rng,
    )


# ---------------------------------------------------------------------------
# Entry
# ---------------------------------------------------------------------------

def main():
    p = argparse.ArgumentParser()
    p.add_argument("--out", required=True, help="Output dir for CSV files")
    p.add_argument("--rows-multiplier", type=int, default=1,
                   help="Multiply base row counts. Use 10+ for OOM ticket.")
    p.add_argument("--seed", type=int, default=42, help="RNG seed")
    args = p.parse_args()

    rng = random.Random(args.seed)
    np.random.seed(args.seed)

    n_engines = BASE_ENGINES * args.rows_multiplier
    out = Path(args.out)

    print(f"Generating AeroLift MRO data → {out}")
    print(f"  engines: {n_engines:,}  (multiplier {args.rows_multiplier}x)")
    print(f"  window: {WINDOW_START.date()} → {TODAY.date()}")
    print()

    print("[1/8] engines (master) …")
    engines = gen_engines(rng, n_engines)

    print("[2/8] shop_visit …")
    write_shop_visit(out, engines, rng)

    print("[3/8] work_order …")
    write_work_order(out, engines, rng)

    print("[4/8] part_movement …")
    write_part_movement(out, engines, rng)

    print("[5/8] hold_code …")
    write_hold_code(out, engines, rng)

    print("[6/8] technician (SCD2) …")
    write_technician(out, rng)

    print("[7/8] reference: engine_master, contract_tat, customer, shop …")
    write_engine_master(out, rng)
    write_contract_tat(out, rng)
    write_customer_dim(out, rng)
    write_shop_dim(out, rng)

    print()
    print("Done.")


if __name__ == "__main__":
    main()
