# Add-data GitHub workflow

When a user confirms an add-data (or assign-entities) submission, config-manager triggers a GitHub
Action in the `digital-land/config` repo that commits the assessed data onto a config branch and
opens/updates a PR.

The trigger lives in `services/github.py` (`trigger_add_data_async_workflow`, called from
`controllers/confirm.py`). The workflow is `.github/workflows/add-data-async-script.yml` in
`digital-land/config`, running `bin/add_data.py`. It fetches the published result from S3,
validates `status` is `COMPLETE` with no error, appends rows to the relevant collection/pipeline
CSVs, then commits and creates/updates a PR against `main`.

## Triggering the workflow

**Endpoint:** `POST {GITHUB_API_BASE_URL}/repos/digital-land/config/dispatches` — sent as a GitHub
App (`GITHUB_APP_ID`, `GITHUB_APP_INSTALLATION_ID`, `GITHUB_APP_PRIVATE_KEY`), with
`X-GitHub-Api-Version: 2022-11-28`.

**Payload:**
```json
{
  "event_type": "add-data-async-script",
  "client_payload": {
    "request_id": "RW37P9DNRYSTK2eEByDGeq",
    "triggered_by": "Ben",
    "branch": "config-manager-update",
    "retire_endpoints": "hash1,hash2",
    "environment": "production"
  }
}
```

`services/github.py::get_user_for_pr()` supplies `triggered_by` for both flows.
It takes the part of the login before the first dot or `@`, preserving case.
Both `Ben.john@example.gov.uk` and `Ben@example.gov.uk` become `Ben`.
It uses `unknown` for a request without a login and `config-manager` outside
a request. The config workflow includes this value in commit messages and PR
text. Manage keeps the full login for internal audit records.

Manage requires a recorded source flow and a matching, successful `COMPLETE` Add Data
request. The assessed branch must be empty or match `CONFIG_REPO_BRANCH`.
Manage checks the eligible endpoints against current retirement data and signs
each preview's changes. Reopen the preview if the selection changes.

## Branch behaviour

`bin/add_data.py` (`resolve_branch`) is branch-agnostic; the `branch` parameter controls branch/PR
creation:

- **No `branch`** — creates `add-data-async/{collection}-{timestamp}` and opens a PR against `main`.
- **`branch` given** — checks out (or creates) it, appends on top, and updates the open PR if there
  is one or opens a new one. This batches multiple submissions into a single PR, whose body
  accumulates one line per submission in the form `add {dataset} {organisation} {triggered_by}`.

Only a `config-manager-update → main` PR is auto-merged (`auto-merge-config-manager.yml`); other
branch names (e.g. `test-config-manager-update`) open a normal PR that is never auto-merged.

## CSV files updated

| File | Source | Condition |
| --- | --- | --- |
| `collection/{collection}/endpoint.csv` | `endpoint-summary.new_endpoint_entry` | `endpoint_url_in_endpoint_csv` is false |
| `collection/{collection}/source.csv` | `source-summary.new_source_entry` | `documentation_url_in_source_csv` is false |
| `pipeline/{collection}/lookup.csv` | `pipeline-summary.new-entities` | array non-empty |
| `pipeline/{collection}/column.csv` | `params.column_mapping` | mapping non-empty |
| `pipeline/{collection}/entity-organisation.csv` | `pipeline-summary.entity-organisation` | `params.authoritative` true or `params.authoritative_organisation` selected, with valid ranges |
| `pipeline/{collection}/old-entity.csv` | `pipeline-summary.old-entity` | array non-empty |

The workflow fails if `request_id` is empty, the request cannot be fetched, its status is not
`COMPLETE`, the response contains an error, the `collection` has no matching `collection/` and
`pipeline/` directories, or there are no changes to commit.

## Stale-assessment guard

Adding data is two steps: **assess** (the async worker reads the shared branch, assigns free entity
numbers, and freezes them into the result) and **confirm** (the user reviews, then the workflow
above commits the frozen numbers). The review page can sit open a long time; if another submission
advances the shared branch in between, the frozen numbers can collide — the same entity number used
twice, surfacing later as a failed PR a developer has to unpick by hand. This guard blocks the
confirm when that has happened.

**Baseline at submission.** `record_branch_baseline` (`controllers/preview.py`, called from both
`_submit_add_data_preview` in `controllers/form.py` and `_submit_assign_entities_request` in
`controllers/flagged_resources.py`) records the branch HEAD SHA the assessment is based on onto
`RequestMeta.branch_sha`. It:

- skips new-branch submissions (no shared state to race);
- baselines against `main` when `config-manager-update` does not exist yet (it is created lazily by
  the first commit), via `get_config_baseline_sha` (`services/github.py`) — matching what the async
  worker reads when the branch is absent;
- reads only the branch HEAD (one API call, no waiting) so submit stays fast;
- **fails open** — any error is logged and skipped rather than blocking the submission.

**Check at confirmation.** Before triggering the commit workflow, `handle_add_data_confirm`
(`controllers/confirm.py`) compares the baseline via `config_branch_changed_for_collection`
(`GET /repos/digital-land/config/compare/{baseline_sha}...{head}`, where `head` is the shared branch
or `main`):

- returns "changed" only if a changed file lives under `pipeline/{collection}/`, so other
  collections do not block each other;
- **fails closed** — treats the branch as changed on a diverged/force-pushed history, a truncated
  (>=300-file) diff, or any API error, so a possibly-stale result is never let through.

The confirmation does **not** block waiting for in-flight workflows: a submission that has
dispatched but not yet committed is caught by the **entity-claim guard** (`services/entity_claims.py`)
— a short-lived DB record of the entity numbers each dispatch claims, scoped to the branch — which
blocks a second submission whose numbers overlap. A `dispatched_at` flag on `RequestMeta` gates the
dispatch so concurrent confirms and browser retries can't double-submit. Note this is not
end-to-end idempotency: a dispatch that raises or reports failure clears the flag
(`_release_dispatch`) so a genuine retry isn't blocked, which means a dispatch GitHub accepted but
whose response we never saw could be re-sent.

If an accepted workflow fails, verify the run stopped without writing config before
rerunning it in GitHub. Manage keeps the dispatch reserved to avoid duplicate writes.

If the branch changed (or the numbers clash), the confirmation is blocked and the user sees
`templates/datamanager/add-data-stale.html` (or `add-data-entity-clash.html`) with a "Re-run
transform" action, routing back to `datamanager.check_results` for the recorded `check_request_id`
(or the flow's start page). An entity clash is not an absolute block: an admin can tick the
override, which releases the conflicting claims and continues.

The guard only runs when submitting onto the shared branch. It **fails closed** when no baseline
was captured — a request predating this feature, or one whose `branch_sha` was never recorded, is
shown the stale page in its `unverified` form rather than passing through. Re-running the transform
captures a baseline and clears it.

### Configuration (`config/config.py`)

| Setting | Default | Purpose |
| --- | --- | --- |
| `CONFIG_REPO_BRANCH` | `config-manager-update` (prod), `test-config-manager-update` (dev) | Shared branch to commit to / check against |
| `ENTITY_CLAIM_TTL_SECONDS` | `600` (10 min) | Short bridge over the dispatch→commit window during which a dispatched submission's entity numbers are held against a concurrent overlap; the GitHub compare check is the durable guard |

> **Note:** there is no CI check for duplicate entity numbers before the auto-merged PR lands, and
> the commit workflow has no concurrency group — both are worth adding as defence-in-depth but are
> out of scope for this guard.

## Related

- [add-data.md](add-data.md) — the Add data user flow that leads to this commit workflow.
- [Assign Entities architecture](assign-entities.md) — how Assign Entities
  selections are sent to async.
- [architecture.md](architecture.md) — the datamanager blueprint structure.
