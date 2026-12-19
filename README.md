# CDD Transaction Risk Pipeline

![CI](https://github.com/Rashmiya/cdd-transaction-risk-pipeline/actions/workflows/ci.yml/badge.svg)

A small PySpark pipeline that validates synthetic bank transactions, quarantines bad records, and flags accounts with risky behaviour. It is a learning project inspired by customer due diligence (CDD) transaction monitoring. It uses **synthetic data only**, and the rules and thresholds are illustrative demo values, not real bank rules.

## What it does

1. Reads transaction CSV data with an explicit schema (no schema guessing).
2. Validates each row. Bad rows go to a quarantine table with a reason, so nothing disappears silently.
3. Adds risk features with window functions:
   - high-value transactions (amount >= 10,000)
   - velocity (5 or more transactions per account within 1 hour)
   - structuring (3 or more transactions between 8,000 and 10,000 on one account within 24 hours, a sign of amounts split to stay under the threshold)
4. Summarises risk per account (`risk_score = 3 * high_value_count + 2 * velocity_alert_count + 4 * structuring_alert_count`) and labels it LOW / MEDIUM / HIGH.
5. Writes Parquet outputs: `valid_transactions`, `quarantine`, `account_risk`.

## Architecture

```
generate_data -> CSV -> read (explicit schema) -> validate -> valid / quarantine
                                                     valid -> risk features -> account summary -> Parquet
```

Code is in `src/cdd_pipeline/`: `schema.py`, `generate_data.py`, `validation.py`, `risk_features.py`, `run_pipeline.py`, `spark_session.py`.

## How to run

Locally (needs Java 17 or 21 and Python 3.11+):

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
PYTHONPATH=src python -m cdd_pipeline.run_pipeline --generate --input data/transactions.csv --output output
pytest -q
```

With Docker:

```bash
docker build -t cdd-pipeline .
docker run --rm cdd-pipeline
docker run --rm cdd-pipeline pytest -q
```

## Sample output

```
Pipeline finished: {'input_rows': 5075, 'valid_rows': 5071, 'quarantined_rows': 4, 'high_risk_accounts': 1}

Top accounts by risk score:
+----------+---------+------------+----------------+--------------------+-----------------------+------------------+----------+----------+
|account_id|txn_count|total_amount|high_value_count|velocity_alert_count|structuring_alert_count|max_txns_in_window|risk_score|risk_level|
+----------+---------+------------+----------------+--------------------+-----------------------+------------------+----------+----------+
|ACC0085   |28       |69048.69    |2               |4                   |0                      |8                 |14        |HIGH      |
|ACC0016   |32       |6580.44     |0               |4                   |0                      |8                 |8         |MEDIUM    |
|ACC0007   |27       |5162.59     |0               |4                   |0                      |8                 |8         |MEDIUM    |
|ACC0010   |38       |39708.85    |0               |0                   |2                      |2                 |8         |MEDIUM    |
+----------+---------+------------+----------------+--------------------+-----------------------+------------------+----------+----------+

Quarantine reasons: missing_transaction_id, invalid_amount, invalid_currency, duplicate_transaction_id (1 each)
```

## Design decisions

- **Explicit schema:** type problems show up at read time, not later.
- **Quarantine instead of dropping:** every rejected row keeps a reason, so it can be audited.
- **Seeded data generator:** results are reproducible, so tests can assert exact numbers. Injected patterns (bad rows, bursts, structuring) use known seeds so each rule has data to find.
- **Explainable scoring:** the risk score is a simple weighted sum of rule counts, so every score can be traced back to the rules that produced it.
- **Tests and CI:** 27 pytest tests, run with ruff linting on every push, plus a Docker build and run.
- **Docker:** the same result on any machine.

## Limitations

- Synthetic data and simple rules, not production monitoring.
- Thresholds, windows and weights are demo values. The structuring rule treats all currencies as the same amount.
- Runs on Spark local mode on one machine.
- No orchestration, no model training and no cloud deployment yet.

## Possible next steps (not built yet)

- Airflow DAG to schedule the run
- Run on Databricks
- A small anomaly detection model tracked with MLflow