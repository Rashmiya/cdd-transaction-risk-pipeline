from cdd_pipeline.generate_data import generate_transactions, write_csv
from cdd_pipeline.run_pipeline import run


def test_pipeline_runs_end_to_end(tmp_path):
    input_path = tmp_path / "tx.csv"
    output_dir = tmp_path / "out"
    rows = generate_transactions(n_accounts=20, n_normal=300, n_high_value=3, n_bursts=2)
    write_csv(rows, str(input_path))

    stats = run(str(input_path), str(output_dir))

    assert stats["input_rows"] == len(rows)
    assert stats["valid_rows"] + stats["quarantined_rows"] == stats["input_rows"]
    assert stats["quarantined_rows"] == 4  # the four injected bad rows
    assert stats["high_risk_accounts"] >= 1
    assert (output_dir / "account_risk").exists()
