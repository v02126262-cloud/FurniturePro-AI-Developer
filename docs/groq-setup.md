# Groq setup

## Provider and model

The prototype uses Groq's OpenAI-compatible Chat Completions endpoint. The initial
model is `openai/gpt-oss-120b`. Confirm that the model remains available in the
Groq console before running. The provider's Free plan has organization-level rate
limits; inspect the Limits page in the account rather than assuming a fixed quota.

Official references:
- [Supported models](https://console.groq.com/docs/models)
- [Rate limits](https://console.groq.com/docs/rate-limits)
- [API reference](https://console.groq.com/docs/api-reference)

## Add the API key to GitHub

1. Open the private repository `FurniturePro-AI-Developer`.
2. Open **Settings** → **Secrets and variables** → **Actions**.
3. Choose **New repository secret**.
4. Set the name exactly to `GROQ_API_KEY`.
5. Paste the key into the secret value and save.
6. Never put the key in a file, commit, issue, workflow input, or chat message.

The workflow only receives the secret at runtime. It is manually triggered and
has read-only repository permissions. Do not run it on untrusted pull requests.

## Run the prototype

The `workflow_dispatch` button appears in GitHub Actions only after the workflow
file is present on the repository's default branch. Therefore, this Groq workflow
cannot be manually launched from the Actions UI while its first introduction exists
only in an unmerged pull request. After the pull request is reviewed and merged:

1. Open **Actions** → **Groq AI Developer Run**.
2. Choose **Run workflow**.
3. Enter a small, non-sensitive task. Do not include private customer data.
4. Keep the model as `openai/gpt-oss-120b`.
5. Start the workflow and inspect its log and the `groq-agent-run-report` artifact.

The test-only **Agent Prototype CI** workflow runs offline unit tests and dry-run
validation on pushes to the prototype branch. It does not use the Groq secret or
make paid/API model calls.

The first version runs three sequential roles: Technical Lead, Specialist Engineer,
and Independent Reviewer. They produce a proposal only. They do not read or modify
the Furniture PRO application repository and cannot commit or open pull requests.
The full six-role team is planned, not yet implemented.

## Cost and safety

- Use only the Groq Free plan. Do not upgrade or enable billing.
- The script sends three model requests per real run.
- A dry run is the default when running locally; real API calls require `--run`.
- Never treat model output as verified repository evidence.
- Human review and explicit approval remain mandatory before any application-repository
  access or write operation.
