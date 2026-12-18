# Read-only Gemini runner

First executable v2 pipeline: reads the approved application branch, filters and redacts eligible text files, then runs a seven-role analysis sequence through Gemini.

## Capabilities

- Reads only v02126262-cloud/FurniturePro on feature/database-migrations.
- Resolves and prints the exact commit SHA before analysis.
- Uses an allowlist of text/source extensions and excludes common local, generated, binary, signing and secret-bearing paths.
- Applies basic credential-pattern redaction before sending source excerpts to Gemini.
- Runs Technical Lead, KMP, Android, Windows, Database/SQLDelight, QA/CI and Independent Reviewer roles.
- Does not call GitHub write APIs. It cannot create branches, edit files, commit, open PRs or merge.

## Limitations

This is a guarded analysis prototype, not a fully autonomous developer. The allowlist and redaction are defense-in-depth, not a guarantee that every secret or sensitive business detail can be detected. Review the file-selection policy before using it on sensitive repositories. Source text is sent to Gemini when the pipeline runs. Keep tasks bounded and avoid unrelated code.

The initial implementation caps the source bundle at 24 files, 18,000 characters per file and 90,000 characters total. It skips truncated Git trees rather than silently analyzing an incomplete listing.

## Run in Colab or another Python environment

1. Install dependencies from requirements.txt.
2. Store GITHUB_TOKEN and GEMINI_API_KEY in environment secrets/Colab Secrets. Never put keys in notebook cells, repository files, or chat messages.
3. Use a fine-grained GitHub token restricted to both `v02126262-cloud/FurniturePro` and `v02126262-cloud/FurniturePro-AI-Developer`, with Contents: Read-only and Metadata read access on each.
4. Run:

~~~bash
python furniturepro_ai_developer.py --task "Audit SQLDelight migration safety and database test coverage"
~~~

Default model: `gemini-2.5-flash`. Override with `--model` if the Gemini API account supports another model.

## Safety boundary

The runner is intentionally read-only. No application source is modified. main is never targeted. Database schemas, migrations, persistence contracts and factories are analyzed only. Any future patch-writing feature must be a separate phase with a distinct task branch and explicit approval gates.

## Local safety tests

From the `v2/runner` directory, run `python -m unittest -v`. These tests cover source/database file inclusion, local-secret and generated-file exclusion, basic credential redaction, and the expected seven-role pipeline. They are added to the repository but have not yet been executed in this environment.

## Google Colab notebook

Open [FurniturePro_AI_Developer_v2.ipynb](./FurniturePro_AI_Developer_v2.ipynb) in GitHub and choose **Open in Colab**, or import the notebook into Colab. The notebook downloads this runner from the v2 branch using the read-only GitHub token stored in Colab Secrets, then starts the analysis. It supports Colab Secrets directly; environment variables are also supported.
