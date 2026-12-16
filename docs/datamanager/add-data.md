# Add data — user flow

The **Add data** flow (the "Add data" card on the landing page) lets an operator add a new or
updated data endpoint for a dataset + organisation (a provision). The tool runs the endpoint through the async
check/transform pipeline, previews the entities that would be created (the rows that are appended into the lookup.csv), and — on confirmation —
commits the resulting config to the `digital-land/config` repo as a PR request.

All routes are on the `datamanager` blueprint (`/datamanager`, login-required, blocked while the
Add Data [service lock](#service-lock) is held). View functions live in `router.py` and delegate to
the controllers named below.

## Code map

| Area | File | Role |
| --- | --- | --- |
| Routes | `application/blueprints/datamanager/router.py` | Add-data routes, thin view functions, retire-endpoints POST |
| Dashboard / form | `application/blueprints/datamanager/controllers/form.py` | Dashboard GET/POST, CSV import, add-data form, preview submission |
| Check results | `application/blueprints/datamanager/controllers/check.py` | Check-results display and column-mapping resubmit |
| Transform | `application/blueprints/datamanager/controllers/transform.py` | Transformed facts, issue logs, entity-growth view (shared with Assign Entities) |
| Preview / confirm | `application/blueprints/datamanager/controllers/preview.py` | Entities preview, stale-assessment guard, GitHub dispatch |
| Async client | `application/blueprints/datamanager/services/async_api.py` | Submit/fetch async requests and response details |
| GitHub dispatch | `application/blueprints/datamanager/services/github.py` | Triggers the config repo commit workflow |
| Dataset / org lookups | `application/blueprints/datamanager/services/{dataset,organisation}.py` | Dataset/collection ids, organisation names and entity numbers |

## The steps

```
dashboard -> initial form → check-results → add-data form (only if needed) → check-transform → entities-preview → confirm → success
```

### 1. Dashboard (`datamanager.dashboard_get` / `dashboard_add`, `controllers/form.py`)

`GET /` renders `dashboard_add.html`: the operator picks a **dataset** and **source organisation** and
enters the **endpoint URL** (or uses `GET/POST /import`, `handle_dashboard_add_import`, to paste a
CSV). `POST /` validates the form and calls `submit_request` (`services/async_api.py`) to create a
**check** request on the async API, then redirects to the check-results page for that `request_id`.

A dashboard can also be pre-filled from an existing request (`fetch_request`), which supports magic
links that jump straight into the flow.

### 2. Check results (`datamanager.check_results`, `controllers/check.py`)

`GET /check-results/<request_id>` renders `check-results-loading.html` while the async check is
pending (the page polls), then `check-results.html` once complete: converted rows and any issues,
with an inline **column-mapping** UI. From here the operator can:

- **Re-run the check** with corrected column mappings — `POST /check-results/<id>`
  (`handle_check_resubmit`) submits a new check request and redirects back to check-results.
- **Proceed to Add data** with a CSRF-protected POST after a successful review.

### 3. Add-data form (`datamanager.add_data`, `controllers/form.py`)

`GET/POST /add-data/<request_id>` renders `add-data.html` to collect the remaining fields —
`documentation_url`, `licence`, `start_date`, `authoritative`, and whether the endpoint is new.
Both forms offer an optional **Authoritative organisation** when the source is not authoritative.
Its choices use the same dataset provision list as the source organisation, validated on POST.
The authoritative organisation must differ from the source organisation, or be left blank.
The signed session holds these fields in `add_data_fields`. GET only displays the form.
The check-results POST can reuse complete fields for the same check. The server
records up to eight successful check and comparison decisions per stage in the
login session, keyed by request ID. Reloading results clears the previous
decision for that request. Failed or incomplete fetches block staff from
saving changes and confirming. Skipping comparison because of
dataset size still allows staff to continue.

On submit, `_submit_add_data_preview` calls `submit_request` to
create the **preview** request, records the config-branch baseline for the
[stale-assessment guard](github-add.md#stale-assessment-guard) (`record_branch_baseline`), and
redirects to check-transform.

### 4. Check transform (`datamanager.check_transform`, `controllers/transform.py`)

`GET /check-transform/<request_id>` renders `check-transform-loading.html` then
`check-transform.html`: the transformed facts, issue logs, and an entity-growth view, plus a
**retire/unretire** table of the org/dataset's existing endpoints (endpoint URL, entry date,
latest status and latest log entry date — enriched from the `endpoint` table and
`performance/reporting_historic_endpoints`). Each checkbox reflects the desired *retired* state:
ticking an active endpoint retires it, unticking a currently-retired one unretires it; the
endpoint being added is shown disabled and cannot be changed. `POST /check-transform/<id>`
(`check_transform_post`, `router.py`) verifies the submitted list against the assessment
and current retirement data before saving the changes on `RequestMeta`. Preview and
confirmation repeat the eligibility check. The signed preview prevents confirming
changes made in another tab.

> **Scope has grown.** This page started as a home for optional pre-commit *actions* (notably
> selecting endpoints to retire), but has since become a fully-fledged **comparison of the entities
> in the resource against the entities already on the platform**. Those two concerns now share one
> page; it will likely need **tabs** to separate them — one for **actions** (e.g. retire endpoints)
> and one for the **platform provision comparison**.

> `transform.py` is shared with the [Assign Entities](assign-entities.md) flow and
> branches on the calling endpoint; see that doc for the differences.

### 5. Entities preview (`datamanager.entities_preview`, `controllers/preview.py`)

`GET /add-data/<request_id>/entities` renders `entities_preview.html`: a final review of the new
entities, any old→new entity redirects, and the organisation summary. Staff can
open a shared preview link directly. Confirmation requires a successful comparison
or administrator override for that request in their own session.

> **Platform vs lookup — a common confusion.** Check transform (step 4) decides what is "new" by
> comparing the resource against the **platform API** (what is actually live). This preview decides
> what is "new" by comparing only against the **`lookup.csv`** file (what config already knows). So
> an entity can flag as new on check transform (not yet on the platform) but *not* appear as new
> here because it already exists in the lookup — and vice versa. Only a genuinely new lookup entry
> shows here, because this page reflects the rows that would be appended to `lookup.csv`.

### 6. Confirm → commit (`datamanager.add_data_confirm_async`, `controllers/preview.py`)

`POST /add-data/<request_id>/confirm-async` runs `handle_add_data_confirm`, which applies the
[stale-assessment guard](github-add.md#stale-assessment-guard) (waits for any in-flight commit
workflow, then fails closed if the config branch moved for this collection) and, if clear, calls
`trigger_add_data_async_workflow` to dispatch the GitHub Action that commits the config. Success
renders `add-data-success.html`; a stale result renders `add-data-stale.html` with a "Re-run
transform" action.

The commit workflow itself — payload, branch behaviour, and which CSVs it writes — is documented in
[github-add.md](github-add.md).

## Service lock

The Add Data flow is disabled while a `ServiceLock` named `add_data` is held (toggled from the
landing page). The `datamanager` before-request guard redirects to the landing page with a
`add_data_blocked_by` note while the lock is set.

## Gotchas

- **Two async requests per journey.** The dashboard submits a **check** request; the add-data form
  submits a separate **preview** request. They have different `request_id`s, and the URL switches
  from `/check-results/<id>` to `/check-transform/<id>` and `/add-data/<id>/…` accordingly.
- **Skipping the add-data form requires an explicit POST.** Set `use_saved=true` to submit
  directly when `session["add_data_fields"]` contains all required fields for the same
  reviewed check. A GET only displays the form, even when every field is prefilled.
- **Re-running the check makes a new id.** Resubmitting with corrected column mappings
  (`handle_check_resubmit`) creates a *new* check request and redirects to its id; the old id is
  left behind.
- **Source organisation and entity owner are separate.** An authoritative source assigns new
  entities to the source organisation. A non-authoritative source assigns them to the optional
  authoritative organisation; leaving it blank makes no assignment. Source and lookup rows
  continue to use the source organisation. Deploy async and config writer support before the form.
- **`retire_endpoints` / `endpoints_to_unretire` are stored, not applied.** The check-transform POST
  saves the selected hashes on the `RequestMeta` row; the actual end-dating (retire) and end-date
  clearing (unretire) happen later in the commit workflow, not in config-manager.
- **The stale guard can silently no-op.** It only runs when submitting onto the shared branch *and*
  a baseline was captured at submission — see [github-add.md](github-add.md#stale-assessment-guard).

## Related

- [Assign Entities architecture](assign-entities.md) — the sibling flow that shares the transform/preview/commit steps.
- [github-add.md](github-add.md) — the GitHub commit workflow and the stale-assessment guard.
- [architecture.md](architecture.md) — the datamanager blueprint structure.
