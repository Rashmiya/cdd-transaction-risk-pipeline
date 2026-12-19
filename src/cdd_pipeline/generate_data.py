"""Generate a synthetic banking transaction dataset.

All data is invented. The generator deliberately injects:
  * a few bursts of rapid transactions (velocity pattern),
  * some high-value transfers,
  * a handful of bad rows (missing id, negative amount, invalid currency, duplicate id),
so that the validation and risk rules have something to find.
"""

import csv
import random
from datetime import datetime, timedelta

COUNTRIES = ["NL", "DE", "BE", "FR", "GB", "ES", "IT"]
CHANNELS = ["online", "mobile", "branch", "atm"]
CURRENCIES = ["EUR", "USD", "GBP"]
TIME_FORMAT = "%Y-%m-%d %H:%M:%S"
FIELDS = [
    "transaction_id",
    "account_id",
    "counterparty_country",
    "amount",
    "currency",
    "timestamp",
    "channel",
]


def _row(txn_id, account, when, amount, rng, currency=None):
    return {
        "transaction_id": txn_id,
        "account_id": account,
        "counterparty_country": rng.choice(COUNTRIES),
        "amount": f"{amount:.2f}",
        "currency": currency or rng.choice(CURRENCIES),
        "timestamp": when.strftime(TIME_FORMAT),
        "channel": rng.choice(CHANNELS),
    }


def generate_transactions(
    n_accounts: int = 200,
    n_normal: int = 5000,
    n_high_value: int = 25,
    n_bursts: int = 5,
    n_structuring: int = 1,
    seed: int = 42,
    start: datetime = datetime(2026, 11, 1),
) -> list[dict]:
    """Return a list of transaction dicts. The same seed always gives the same data."""
    rng = random.Random(seed)
    accounts = [f"ACC{i:04d}" for i in range(n_accounts)]
    rows: list[dict] = []
    counter = 0

    def next_id() -> str:
        nonlocal counter
        counter += 1
        return f"TX{counter:07d}"

    def random_time() -> datetime:
        return start + timedelta(seconds=rng.randint(0, 30 * 24 * 3600))

    # Normal activity: small amounts, spread out over 30 days.
    for _ in range(n_normal):
        amount = min(rng.lognormvariate(4.0, 1.0), 5000)
        rows.append(_row(next_id(), rng.choice(accounts), random_time(), amount, rng))

    # High-value transfers.
    for _ in range(n_high_value):
        amount = rng.uniform(10_000, 60_000)
        rows.append(_row(next_id(), rng.choice(accounts), random_time(), amount, rng))

    # Velocity bursts: 8 transactions within ~20 minutes on one account.
    burst_accounts = rng.sample(accounts, n_bursts)
    for account in burst_accounts:
        burst_start = random_time()
        for _ in range(8):
            when = burst_start + timedelta(seconds=rng.randint(0, 20 * 60))
            rows.append(_row(next_id(), account, when, rng.uniform(50, 900), rng))

    # One account combines a burst with large transfers, so it scores as HIGH risk.
    if burst_accounts:
        for _ in range(2):
            amount = rng.uniform(15_000, 40_000)
            rows.append(_row(next_id(), burst_accounts[0], random_time(), amount, rng))

    # Bad rows, one of each kind, to exercise the quarantine rules.
    rows.append(_row("", rng.choice(accounts), random_time(), 100.0, rng))  # missing id
    rows.append(_row(next_id(), rng.choice(accounts), random_time(), -50.0, rng))  # negative
    rows.append(_row(next_id(), rng.choice(accounts), random_time(), 80.0, rng, "XXX"))  # currency
    duplicate = dict(rows[0])  # same transaction_id as an existing row
    rows.append(duplicate)

    # Structuring: 4 amounts just below the high-value threshold within 12 hours on one account.
    # A separate random generator is used so the data above stays exactly as before.
    srng = random.Random(seed + 1)
    candidates = [a for a in accounts if a not in burst_accounts]
    for account in srng.sample(candidates, min(n_structuring, len(candidates))):
        first = start + timedelta(seconds=srng.randint(0, 29 * 24 * 3600))
        for _ in range(4):
            when = first + timedelta(seconds=srng.randint(0, 12 * 3600))
            rows.append(_row(next_id(), account, when, srng.uniform(8_500, 9_900), srng))
            
    rng.shuffle(rows)
    return rows


def write_csv(rows: list[dict], path: str) -> None:
    with open(path, "w", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=FIELDS)
        writer.writeheader()
        writer.writerows(rows)
