# Read-only private repository connection

This workflow verifies access to the private Furniture PRO repository without downloading source files.

## Credential

Create a fine-grained personal access token scoped to only:

- Repository: `v02126262-cloud/FurniturePro`
- Repository permission: **Contents — Read-only**
- No write permissions
- No organization-wide access

Store it only as the Actions secret `FURNITUREPRO_READ_TOKEN` in this public AI Developer repository. Never paste the token into chat, source files, notebook cells, workflow inputs, or logs.

## Execution safeguards

- Manual dispatch only.
- Runs only when dispatched from the AI Developer `main` branch.
- Fixed repository and fixed base branch; no user-controlled repository/path inputs.
- GitHub Actions token permission is `contents: read`.
- Private token is exposed only to the single verification step.
- The script performs GET requests for repository metadata and one branch reference only.
- It does not download source files, call a model, create branches, or write to either repository.
- No automatic fallback to another credential or paid service.

## Run

After the workflow is merged into `main` and the secret is configured, open Actions → Private Repository Read-only Connection Check → Run workflow. Select `main`.

A successful run proves only that the credential can read repository metadata and the approved branch reference. It does not yet authorize source inspection or code changes.
