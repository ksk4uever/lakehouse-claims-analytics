"""Synthetic healthcare claims data generator.

Pure-Python (standard library only) so it runs anywhere without Spark, pandas,
or a Databricks cluster. Produces three raw source files that mimic what would
land in a cloud object store (the "bronze" landing zone):

    patients.csv   - member demographics
    providers.csv  - rendering providers
    claims.csv     - institutional claim lines (one row per encounter)

The data is intentionally messy (nulls, mixed casing, a few duplicate claim
ids, out-of-range charges) so the silver layer has real cleaning work to do.

Usage:
    python -m claims_lakehouse.generate_data --out ./data/raw --patients 2000 --seed 42
"""
from __future__ import annotations

import argparse
import csv
import os
import random
from datetime import date, timedelta

# A small, realistic-looking slice of ICD-10 / DRG / specialty reference data.
DIAGNOSES = [
    ("I50.9", "Heart failure, unspecified", "Cardiology", 0.18),
    ("J44.9", "COPD, unspecified", "Pulmonology", 0.14),
    ("E11.65", "Type 2 diabetes w/ hyperglycemia", "Endocrinology", 0.16),
    ("N18.6", "End stage renal disease", "Nephrology", 0.08),
    ("J18.9", "Pneumonia, unspecified organism", "Pulmonology", 0.12),
    ("I21.4", "Non-ST elevation MI", "Cardiology", 0.07),
    ("A41.9", "Sepsis, unspecified organism", "Critical Care", 0.06),
    ("M17.11", "Osteoarthritis of right knee", "Orthopedics", 0.10),
    ("K70.30", "Alcoholic cirrhosis without ascites", "Gastroenterology", 0.04),
    ("F32.9", "Major depressive disorder, single episode", "Psychiatry", 0.05),
]
REGIONS = ["Northeast", "Midwest", "South", "West"]
INSURANCE = ["Commercial", "Medicare", "Medicaid", "Self-Pay"]
GENDERS = ["M", "F", "f", "m", None]  # intentionally inconsistent casing + nulls
CLAIM_STATUS = ["PAID", "PAID", "PAID", "DENIED", "PENDING"]


def _weighted_choice(rng: random.Random, options):
    """options: list of (value, weight) tuples."""
    total = sum(w for _, w in options)
    r = rng.uniform(0, total)
    upto = 0.0
    for value, weight in options:
        upto += weight
        if upto >= r:
            return value
    return options[-1][0]


def _rand_date(rng: random.Random, start: date, end: date) -> date:
    delta_days = (end - start).days
    return start + timedelta(days=rng.randint(0, delta_days))


def generate(out_dir: str, n_patients: int = 2000, seed: int = 42) -> dict:
    rng = random.Random(seed)
    os.makedirs(out_dir, exist_ok=True)

    # ---- providers -------------------------------------------------------
    specialties = sorted({d[2] for d in DIAGNOSES})
    n_providers = max(20, n_patients // 50)
    providers = []
    for i in range(n_providers):
        providers.append(
            {
                "provider_id": f"PRV{i:05d}",
                "provider_name": f"Provider {i:05d}",
                "specialty": rng.choice(specialties),
                "region": rng.choice(REGIONS),
            }
        )

    # ---- patients --------------------------------------------------------
    patients = []
    today = date(2024, 1, 1)
    for i in range(n_patients):
        age = rng.randint(18, 92)
        birth = today - timedelta(days=age * 365 + rng.randint(0, 364))
        patients.append(
            {
                "patient_id": f"PAT{i:06d}",
                "birth_date": birth.isoformat(),
                "gender": rng.choice(GENDERS),
                "region": rng.choice(REGIONS),
                "insurance_type": rng.choice(INSURANCE),
            }
        )

    # ---- claims ----------------------------------------------------------
    # Each patient gets 1-6 encounters across 2023. A subset of encounters are
    # deliberately scheduled within 30 days of a prior discharge to create a
    # realistic readmission signal for the gold layer.
    claims = []
    claim_seq = 0
    win_start = date(2023, 1, 1)
    win_end = date(2023, 12, 1)
    for p in patients:
        n_enc = rng.choices([1, 2, 3, 4, 5, 6], weights=[35, 28, 18, 10, 6, 3])[0]
        prev_discharge = None
        for _ in range(n_enc):
            claim_seq += 1
            dx = _weighted_choice(rng, [(d[0], d[3]) for d in DIAGNOSES])
            dx_row = next(d for d in DIAGNOSES if d[0] == dx)
            specialty = dx_row[2]
            provider = rng.choice([pr for pr in providers if pr["specialty"] == specialty] or providers)

            if prev_discharge and rng.random() < 0.22:
                # readmission: admit 1-29 days after previous discharge
                admit = prev_discharge + timedelta(days=rng.randint(1, 29))
            else:
                admit = _rand_date(rng, win_start, win_end)
            los = rng.choices([1, 2, 3, 4, 5, 7, 10, 14], weights=[20, 22, 18, 12, 10, 9, 5, 4])[0]
            discharge = admit + timedelta(days=los)
            prev_discharge = discharge

            base = rng.uniform(3500, 65000)
            total_charge = round(base, 2)
            allowed = round(base * rng.uniform(0.35, 0.8), 2)
            status = rng.choice(CLAIM_STATUS)
            paid = round(allowed * rng.uniform(0.85, 1.0), 2) if status == "PAID" else 0.0

            # inject a little dirtiness: ~1% negative/garbage charges, rare dup ids
            if rng.random() < 0.01:
                total_charge = -total_charge

            claims.append(
                {
                    "claim_id": f"CLM{claim_seq:08d}",
                    "patient_id": p["patient_id"],
                    "provider_id": provider["provider_id"],
                    "admission_date": admit.isoformat(),
                    "discharge_date": discharge.isoformat(),
                    "diagnosis_code": dx,
                    "diagnosis_desc": dx_row[1],
                    "total_charge": total_charge,
                    "allowed_amount": allowed,
                    "paid_amount": paid,
                    "claim_status": status,
                }
            )

    # duplicate a handful of claim rows to exercise dedup logic in silver
    for dup in rng.sample(claims, k=max(1, len(claims) // 200)):
        claims.append(dict(dup))

    _write_csv(os.path.join(out_dir, "providers.csv"), providers)
    _write_csv(os.path.join(out_dir, "patients.csv"), patients)
    _write_csv(os.path.join(out_dir, "claims.csv"), claims)

    return {"patients": len(patients), "providers": len(providers), "claims": len(claims)}


def _write_csv(path: str, rows: list) -> None:
    if not rows:
        return
    fieldnames = list(rows[0].keys())
    with open(path, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)


def main() -> None:
    ap = argparse.ArgumentParser(description="Generate synthetic healthcare claims data")
    ap.add_argument("--out", default="./data/raw", help="output directory for raw CSVs")
    ap.add_argument("--patients", type=int, default=2000)
    ap.add_argument("--seed", type=int, default=42)
    args = ap.parse_args()
    counts = generate(args.out, args.patients, args.seed)
    print(f"Wrote raw data to {args.out}: {counts}")


if __name__ == "__main__":
    main()
