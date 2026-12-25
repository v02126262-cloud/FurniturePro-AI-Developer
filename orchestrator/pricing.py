"""Explicit, source-attributed model pricing and token-based cost reports.

No default prices are bundled. Rates must be entered from a verified provider source
and are matched to exact provider/model IDs and effective timestamps.
"""
from __future__ import annotations

from datetime import datetime, timezone
import argparse
import json
import sys
from decimal import Decimal, InvalidOperation
from pathlib import Path
import sqlite3
from typing import Any
from urllib.parse import urlparse


class PricingError(RuntimeError):
    """Raised when pricing evidence or cost history cannot be processed safely."""


def _aware_utc(value: datetime, field: str) -> str:
    if not isinstance(value, datetime) or value.tzinfo is None:
        raise ValueError(f"{field} must be a timezone-aware datetime.")
    return value.astimezone(timezone.utc).isoformat()


def _rate(value: str | int | Decimal, field: str) -> str:
    if isinstance(value, bool) or isinstance(value, float):
        raise ValueError(f"{field} must be supplied as a decimal string, integer or Decimal.")
    try:
        result = Decimal(value)
    except (InvalidOperation, TypeError, ValueError) as exc:
        raise ValueError(f"{field} must be a valid decimal amount.") from exc
    if not result.is_finite() or result < 0 or result > Decimal("1000000"):
        raise ValueError(f"{field} must be finite and between 0 and 1,000,000.")
    return format(result, "f")


class SQLiteModelPriceBook:
    """Append-only source-attributed rates sharing the provider telemetry database."""

    def __init__(self, db_path: str | Path):
        if not isinstance(db_path, (str, Path)) or not str(db_path).strip():
            raise ValueError("An explicit non-empty pricing database path is required.")
        try:
            self._connection = sqlite3.connect(str(db_path), timeout=10)
            self._connection.row_factory = sqlite3.Row
            self._connection.execute("PRAGMA busy_timeout = 10000")
            self._connection.executescript(
                """
                CREATE TABLE IF NOT EXISTS model_price_records (
                    price_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    provider_id TEXT NOT NULL,
                    model_id TEXT NOT NULL,
                    currency TEXT NOT NULL CHECK (currency = 'USD'),
                    input_usd_per_million TEXT NOT NULL,
                    output_usd_per_million TEXT NOT NULL,
                    effective_from TEXT NOT NULL,
                    verified_at TEXT NOT NULL,
                    source_name TEXT NOT NULL,
                    source_url TEXT NOT NULL,
                    UNIQUE(provider_id, model_id, effective_from)
                );
                CREATE TRIGGER IF NOT EXISTS model_prices_no_update
                BEFORE UPDATE ON model_price_records
                BEGIN SELECT RAISE(ABORT, 'model price records are immutable'); END;
                CREATE TRIGGER IF NOT EXISTS model_prices_no_delete
                BEFORE DELETE ON model_price_records
                BEGIN SELECT RAISE(ABORT, 'model price records are immutable'); END;
                """
            )
        except (sqlite3.Error, OSError) as exc:
            raise PricingError(f"Could not initialize model price book: {type(exc).__name__}") from exc

    def add_price(
        self, *, provider_id: str, model_id: str,
        input_usd_per_million: str | int | Decimal,
        output_usd_per_million: str | int | Decimal,
        effective_from: datetime, verified_at: datetime,
        source_name: str, source_url: str,
    ) -> int:
        for name, value in (("provider_id", provider_id), ("model_id", model_id),
                            ("source_name", source_name)):
            if not isinstance(value, str) or not value.strip() or len(value) > 200:
                raise ValueError(f"{name} must be non-empty text of at most 200 characters.")
        parsed = urlparse(source_url) if isinstance(source_url, str) else None
        if parsed is None or parsed.scheme != "https" or not parsed.netloc or parsed.username or parsed.password:
            raise ValueError("source_url must be a credential-free HTTPS URL.")
        effective = _aware_utc(effective_from, "effective_from")
        verified = _aware_utc(verified_at, "verified_at")
        if verified < effective:
            raise ValueError("verified_at cannot precede effective_from.")
        input_rate = _rate(input_usd_per_million, "input_usd_per_million")
        output_rate = _rate(output_usd_per_million, "output_usd_per_million")
        try:
            with self._connection:
                cursor = self._connection.execute(
                    """INSERT INTO model_price_records
                    (provider_id, model_id, currency, input_usd_per_million,
                     output_usd_per_million, effective_from, verified_at,
                     source_name, source_url)
                    VALUES (?, ?, 'USD', ?, ?, ?, ?, ?, ?)""",
                    (provider_id, model_id, input_rate, output_rate,
                     effective, verified, source_name, source_url),
                )
                return int(cursor.lastrowid)
        except sqlite3.IntegrityError as exc:
            raise PricingError("A price record already exists for this model and effective timestamp.") from exc
        except sqlite3.Error as exc:
            raise PricingError(f"Could not save model price record: {type(exc).__name__}") from exc

    def list_prices(self) -> tuple[dict[str, Any], ...]:
        try:
            rows = self._connection.execute(
                "SELECT * FROM model_price_records ORDER BY provider_id, model_id, effective_from"
            ).fetchall()
            return tuple(dict(row) for row in rows)
        except sqlite3.Error as exc:
            raise PricingError(f"Could not list model prices: {type(exc).__name__}") from exc

    def close(self) -> None:
        self._connection.close()

    def __enter__(self) -> "SQLiteModelPriceBook":
        return self

    def __exit__(self, exc_type, exc, traceback) -> None:
        self.close()


def build_token_cost_report(db_path: str | Path) -> dict[str, Any]:
    """Calculate USD costs only where exact provider token counts and dated rates exist."""
    if not isinstance(db_path, (str, Path)) or not str(db_path).strip():
        raise ValueError("An explicit non-empty usage/pricing database path is required.")
    path = Path(db_path).expanduser().resolve()
    if not path.is_file():
        raise PricingError("Usage/pricing database does not exist.")
    connection = None
    try:
        connection = sqlite3.connect(path.as_uri() + "?mode=ro", uri=True, timeout=10)
        connection.row_factory = sqlite3.Row
        tables = {row["name"] for row in connection.execute(
            "SELECT name FROM sqlite_master WHERE type='table'"
        )}
        if "provider_usage_events" not in tables:
            raise PricingError("Database is missing provider usage telemetry.")
        if "model_price_records" not in tables:
            price_rows = []
        else:
            price_rows = connection.execute(
                "SELECT * FROM model_price_records ORDER BY provider_id, model_id, effective_from"
            ).fetchall()
        usage_rows = connection.execute(
            "SELECT * FROM provider_usage_events ORDER BY event_id"
        ).fetchall()
    except PricingError:
        raise
    except sqlite3.Error as exc:
        raise PricingError(f"Could not read token cost history: {type(exc).__name__}") from exc
    finally:
        if connection is not None:
            connection.close()

    prices: dict[tuple[str, str], list[sqlite3.Row]] = {}
    for row in price_rows:
        prices.setdefault((row["provider_id"], row["model_id"]), []).append(row)

    totals: dict[tuple[str, str], dict[str, Any]] = {}
    unpriced = 0
    priced = 0
    for event in usage_rows:
        identity = (event["provider_id"], event["model_id"])
        aggregate = totals.setdefault(identity, {
            "provider_id": identity[0], "model_id": identity[1],
            "priced_events": 0, "unpriced_events": 0,
            "input_tokens": 0, "output_tokens": 0,
            "cost_usd": Decimal("0"),
        })
        input_tokens, output_tokens = event["input_tokens"], event["output_tokens"]
        candidates = [
            price for price in prices.get(identity, [])
            if price["effective_from"] <= event["occurred_at"]
        ]
        if input_tokens is None or output_tokens is None or not candidates:
            aggregate["unpriced_events"] += 1
            unpriced += 1
            continue
        price = max(candidates, key=lambda row: row["effective_from"])
        input_rate = Decimal(price["input_usd_per_million"])
        output_rate = Decimal(price["output_usd_per_million"])
        cost = (
            Decimal(input_tokens) * input_rate
            + Decimal(output_tokens) * output_rate
        ) / Decimal(1_000_000)
        aggregate["priced_events"] += 1
        aggregate["input_tokens"] += input_tokens
        aggregate["output_tokens"] += output_tokens
        aggregate["cost_usd"] += cost
        priced += 1

    models = []
    total_cost = Decimal("0")
    for identity, item in sorted(totals.items()):
        total_cost += item["cost_usd"]
        models.append({
            **item,
            "cost_usd": format(item["cost_usd"].quantize(Decimal("0.00000001")), "f"),
        })
    return {
        "currency": "USD",
        "event_count": len(usage_rows),
        "priced_events": priced,
        "unpriced_events": unpriced,
        "total_cost_usd": format(total_cost.quantize(Decimal("0.00000001")), "f"),
        "models": models,
        "interpretation": (
            "Costs use only provider-reported token counts and the latest source-attributed "
            "rate effective at each event timestamp. Missing usage or missing dated prices "
            "remain unpriced. Rates are user-entered evidence and are not independently "
            "verified by this calculation. No character-to-token estimates or default prices "
            "are used; taxes, credits, discounts and provider-specific billing adjustments "
            "are outside this report."
        ),
    }



def main(argv: list[str] | None = None) -> int:
    """Print a read-only token cost report as JSON."""
    parser = argparse.ArgumentParser(
        description="Calculate token-based USD costs from verified usage and price records."
    )
    parser.add_argument("--db", required=True, help="Explicit usage/pricing SQLite database.")
    args = parser.parse_args(argv)
    try:
        report = build_token_cost_report(args.db)
    except (ValueError, OSError, PricingError) as exc:
        print(f"token cost report failed: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 2
    print(json.dumps(report, ensure_ascii=False, sort_keys=True, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
