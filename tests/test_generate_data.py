import csv
import os

from claims_lakehouse.generate_data import generate


def test_generate_is_deterministic(tmp_path):
    a = generate(str(tmp_path / "a"), n_patients=200, seed=7)
    b = generate(str(tmp_path / "b"), n_patients=200, seed=7)
    assert a == b
    assert a["patients"] == 200
    assert a["claims"] > a["patients"]  # every patient has >= 1 encounter


def test_raw_files_written(tmp_path):
    out = str(tmp_path / "raw")
    generate(out, n_patients=100, seed=1)
    for name in ("patients.csv", "providers.csv", "claims.csv"):
        assert os.path.exists(os.path.join(out, name))


def test_claims_have_expected_columns(tmp_path):
    out = str(tmp_path / "raw")
    generate(out, n_patients=100, seed=1)
    with open(os.path.join(out, "claims.csv")) as f:
        header = next(csv.reader(f))
    for col in ("claim_id", "patient_id", "admission_date", "total_charge", "claim_status"):
        assert col in header
