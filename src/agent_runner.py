#!/usr/bin/env python3
"""Minimal, read-only multi-role AI developer prototype.

This prototype calls Groq through its OpenAI-compatible API. It does not read or
modify the FurniturePro application repository. All stages produce text only.
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import urllib.error
import urllib.request
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

API_URL = "https://api.groq.com/openai/v1/chat/completions"
DEFAULT_MODEL = "openai/gpt-oss-120b"
MAX_TASK_CHARS = 12_000
MAX_OUTPUT_TOKENS = 1_800

ROLES = [
    {
        "name": "technical_lead",
        "system": (
            "You are the Technical Lead for Furniture PRO, a Kotlin Multiplatform "
            "Android + Windows desktop application for professional furniture makers. "
            "Analyze the task, identify scope, assumptions, risks, and a small safe plan. "
            "Do not invent repository facts. Do not propose touching database schemas or "
            "migrations without explicit approval. Return concise structured Markdown."
        ),
    },
    {
        "name": "specialist_engineer",
        "system": (
            "You are the implementation specialist for Furniture PRO. Based only on the "
            "task and Technical Lead plan provided, produce a concrete implementation "
            "proposal, affected areas (if known), pseudocode or code sketch where useful, "
            "and tests. Do not claim you inspected files. Do not make changes. "
            "Treat SQLDelight schemas and migrations as protected/high-risk."
        ),
    },
    {
        "name": "independent_reviewer",
        "system": (
            "You are an independent senior reviewer. Critically review the plan and "
            "proposal for correctness, missing evidence, security, data-loss risks, "
            "Kotlin Multiplatform compatibility, and test coverage. You did not inspect "
            "the repository and must say so. Finish with verdict: READY_FOR_HUMAN_REVIEW "
            "or BLOCKED, plus blockers."
        ),
    },
]


def call_groq(api_key: str, model: str, system_prompt: str, user_prompt: str) -> str:
    payload = {
        "model": model,
        "messages": [
            {"role": "system", "content": system_prompt},
            {"role": "user", "content": user_prompt},
        ],
        "temperature": 0.2,
        "max_completion_tokens": MAX_OUTPUT_TOKENS,
    }
    request = urllib.request.Request(
        API_URL,
        data=json.dumps(payload).encode("utf-8"),
        headers={
            "Authorization": f"Bearer {api_key}",
            "Content-Type": "application/json",
        },
        method="POST",
    )
    try:
        with urllib.request.urlopen(request, timeout=90) as response:
            data: dict[str, Any] = json.loads(response.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        # Never print request headers or credentials.
        detail = exc.read().decode("utf-8", errors="replace")[:1200]
        raise RuntimeError(f"Groq API returned HTTP {exc.code}: {detail}") from None
    except urllib.error.URLError as exc:
        raise RuntimeError(f"Network error contacting Groq: {exc.reason}") from None

    try:
        return data["choices"][0]["message"]["content"].strip()
    except (KeyError, IndexError, TypeError, AttributeError):
        raise RuntimeError("Groq returned an unexpected response format.") from None


def run_pipeline(task: str, api_key: str, model: str) -> dict[str, Any]:
    results: list[dict[str, str]] = []
    context = f"USER TASK:\n{task}"
    for role in ROLES:
        answer = call_groq(api_key, model, role["system"], context)
        results.append({"role": role["name"], "output": answer})
        context = (
            f"USER TASK:\n{task}\n\n"
            + "\n\n".join(
                f"PREVIOUS ROLE — {item['role']}:\n{item['output']}"
                for item in results
            )
        )
    return {
        "created_at": datetime.now(timezone.utc).isoformat(),
        "provider": "groq",
        "model": model,
        "mode": "read-only-proposal",
        "repository_access": False,
        "repository_writes": False,
        "stages": results,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description="Run the Furniture PRO AI developer prototype.")
    parser.add_argument("--task", required=True, help="A bounded development task.")
    parser.add_argument("--model", default=os.getenv("GROQ_MODEL", DEFAULT_MODEL))
    parser.add_argument("--run", action="store_true", help="Make real API calls; otherwise dry-run.")
    parser.add_argument("--output", default="artifacts/run-report.json")
    args = parser.parse_args()

    task = args.task.strip()
    if not task:
        parser.error("--task cannot be empty")
    if len(task) > MAX_TASK_CHARS:
        parser.error(f"--task must be at most {MAX_TASK_CHARS} characters")

    if not args.run:
        print("DRY RUN — no API request was sent.")
        print(f"Provider: Groq | Model: {args.model}")
        print("Planned roles: " + " -> ".join(role["name"] for role in ROLES))
        print("Repository access: disabled | Repository writes: disabled")
        return 0

    api_key = os.getenv("GROQ_API_KEY")
    if not api_key:
        print("ERROR: GROQ_API_KEY environment variable is not set.", file=sys.stderr)
        return 2

    try:
        report = run_pipeline(task, api_key, args.model)
    except RuntimeError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1

    output = Path(args.output)
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
    for stage in report["stages"]:
        print(f"\n===== {stage['role']} =====\n{stage['output']}")
    print(f"\nRun report saved to: {output}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
