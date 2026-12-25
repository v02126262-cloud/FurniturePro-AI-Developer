"""Record an explicit operator attestation for an ambiguous provider request.

This command does not call a provider, retry work, or prove the attestation.
The actor identity must come from a trusted local operator environment.
"""
from __future__ import annotations

import argparse
import json
import sys

from .provider_usage import ProviderUsageLedgerError, SQLiteProviderUsageLedger


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Append a provider-side reconciliation attestation; never retries requests."
    )
    parser.add_argument("--db", required=True, help="Explicit SQLite telemetry database.")
    parser.add_argument("--attempt-id", required=True)
    parser.add_argument("--actor-id", required=True, help="Trusted local operator identity.")
    parser.add_argument(
        "--resolution", required=True,
        choices=("confirmed_received", "confirmed_not_received", "indeterminate"),
    )
    parser.add_argument(
        "--evidence-ref", required=True,
        help="Short opaque provider-side case/request reference; no URLs or secrets.",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        with SQLiteProviderUsageLedger(args.db) as ledger:
            result = ledger.reconcile_request(
                args.attempt_id, actor_id=args.actor_id,
                resolution=args.resolution, evidence_ref=args.evidence_ref,
            )
    except (ValueError, ProviderUsageLedgerError, OSError) as exc:
        print(f"Provider request reconciliation failed: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 2
    print(json.dumps(result, ensure_ascii=False, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
