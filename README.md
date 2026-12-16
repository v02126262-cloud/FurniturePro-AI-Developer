# Furniture PRO AI Developer

Private cloud-first multi-agent development assistant for the Furniture PRO application.

## Current prototype

A manually triggered, read-only three-role pipeline using Groq:
1. Technical Lead
2. Specialist Engineer
3. Independent Reviewer

The prototype creates proposals only. It does not access or modify the Furniture PRO
application repository. No automatic commits, branches, or pull requests are created.

The full team design contains six role specifications, but only the three roles above
are currently implemented. See [agents/roles.md](agents/roles.md).

## Setup

Follow [docs/groq-setup.md](docs/groq-setup.md) to add the `GROQ_API_KEY` repository
secret and manually run the GitHub Actions workflow. The manual Groq workflow becomes
available in the Actions tab after its workflow file is present on the default branch
(i.e. after this PR is merged).

## Local dry run and tests

Requires Python 3.12+ and no third-party packages:

```bash
python -m unittest discover -s tests -v
python src/agent_runner.py --task "Review the proposed furniture project dashboard architecture"
```

A real run requires the environment variable `GROQ_API_KEY` and explicit `--run`.

## Safety

See [AGENTS.md](AGENTS.md) for mandatory operating rules. Never commit secrets.
