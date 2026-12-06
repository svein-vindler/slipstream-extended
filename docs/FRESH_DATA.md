# Fresh data on request

Chat dispatch runs the same bounded Python orchestration as scheduled and local
refresh. See [REFRESH_PIPELINE.md](REFRESH_PIPELINE.md) for its mode routing,
per-stage safety budgets and sanitized timing/provider/storage diagnostics.

`sync_latest_activity` and `sync_latest_night` are explicitly authorized sync
tools. They may contact Garmin and update private R2. Historical read tools
keep their read-only contracts. Use the fresh tools when the user asks to fetch
current data, and show the reported source-check time and missing components.

## Date and readiness contract

The activity tool accepts an exact activity ID and/or `expected_date`, a
Garmin-local workout date. A newly expected workout defaults to today's date
in `HEALTH_TIMEZONE`; without a valid zone, an explicit date is required.
Multiple matching sessions require an exact ID. UTC is never substituted for
an absent Garmin-local activity date.

The night tool accepts `wake_date`: the local calendar date on waking. Its
default is today's date in `HEALTH_TIMEZONE`. During travel, pass the actual
Garmin-local wake-date. This first delivery targets that wake-date; it does not
guess a previous night's date before the user has woken. Requests are limited
to seven days back and at most one day ahead of UTC to accommodate travel.
Existing Garmin wall-clock timestamps and IANA/DST fallback rules are reused.

Both tools read canonical R2 objects before considering dispatch. A successful
source check is valid for five minutes, independently of completeness. Object
upload times, CSV/index times and successful GitHub runs are not source checks.
The returned `freshness` contains scope, source-check time, source age,
completeness, missing components and the canonical package. `data_ready` means
that the requested package is complete and source-fresh on the targeted tools.

## Shared sync status and compatibility

All refresh tools add `sync_status` and `latency`. Read `sync_status` consistently:

| Field | Meaning |
| --- | --- |
| `kind` | `general`, `activity`, `night`, or `unknown` when the report cannot establish scope |
| `job_state`, `job_conclusion` | No job, accepted, queued, running, completed or failed; separate from data availability |
| `job_start_confirmed` | A validated GitHub run is linked (`true`); start remains unconfirmed/rejected (`false`); no job or unavailable status (`null`). A queued run is not proof that its runner has started |
| `source_checked`, `source_checked_at` | Successful scoped Garmin check and receipt time; a successful empty check is still a check |
| `current_job_source_checked`, `current_job_source_checked_at` | Evidence from this run's validated report/diagnostics, without falling back to an older stored receipt; `null` means unverified or source-free |
| `stored_source_checked_at` | Last successful scoped receipt retained with the stored package, including when the current job fails to confirm its source check |
| `complete`, `fresh` | Canonical package completeness and age of its last successful source check; `null` when unverified |
| `data_state` | `ready`, `partial`, `source_pending`, `stale`, `unknown`, `blocked`, or `error` |
| `missing_components` | Exact missing files, analysis, Coach Input, sleep or HRV components |
| `user_action_required`, `next_action` | Select an activity, correct setup/profile, read data, or retry/check later |
| `polling_state` | Continuing, stopped, or complete; stopping polling does not complete a queued/running job |

`ready` requires the requested canonical package to be both complete and fresh.
`source_pending` needs evidence of a successful negative source check, rather
than an inference from workflow success. Data already stored with missing files
or Coach Input are `partial`; missing effective profiles are `blocked`. Invalid
or missing per-run reports are unverified. A failed current source check never
attests that preserved older canonical data are the latest version.

The check time is a receipt time after the relevant source/import work. For
general refresh, `pipeline_diagnostics.source_checks` records scopes separately;
the aggregate check is true only when all reported scopes succeeded. It does
not assert that any particular activity/night is complete. The package's
`freshness.source_checked_at` still identifies its last successful receipt when
the current attempt fails. R2-only Coach Input repair does not claim a new
Garmin check.

Recent sleep/HRV overlap treats `wrong_date` and `invalid_response` as source
errors, even when older canonical data remain available. Those failures have no
new diagnostic check time. A validated dated empty response, or a structurally
valid but unconfirmed sleep window, remains a successful `not_ready` observation
without replacing good history. Undated, unknown or incomplete response shapes
are not evidence of absence. Existing reason names and payload schemas remain
unchanged; readiness/completeness and the last stored successful check remain
separate from the current diagnostic observation.

Actual producer-to-diagnostics-to-MCP tests exercise general and targeted-night
status in JSON and SSE. Wrong-date, invalid-response and source failures retain
false current-check evidence and no new check time, rather than source_pending.
A successful general job can still have legacy data_ready=true while its
sync_status reports a source error; that field remains a job-success contract.
Preserved canonical bytes and stored check time do not become proof of a new
successful source observation. Valid dated pending and unchanged valid data
remain positive controls; the tests use synthetic provider and storage boundaries.

The additive `freshness.source_freshness_reason` distinguishes `within_ttl`,
`ttl_expired`, `no_confirmed_check`, `invalid_check_time` and
`current_check_failed`. The existing five-minute boundary remains inclusive;
one millisecond beyond it is expired. A future-dated receipt cannot establish
freshness. Package completeness, source confirmation and freshness age are
independent: a complete stored package can have a confirmed Garmin check and
an expired freshness window. Its response names the last confirmed stored
check time, rather than saying the check was never confirmed.

Keep the older `source_checked` contract: where current-run evidence is absent,
it can still reflect a successful stored receipt. Use the new current-job fields
to attribute a check to this particular job. `freshness.source_checked_at` and
`stored_source_checked_at` identify the package's scoped receipt; the current-job
time comes from that run's report or diagnostics. A newer run report does not
silently refresh the stored receipt or extend its TTL. No source-check migration
or additional storage reads/writes are introduced by these fields.

Existing fields remain compatible. On `refresh_today` and run-only
`refresh_status`, legacy `data_ready=true` means the workflow succeeded; it can
coexist with `sync_status.data_state=partial` or `unknown`. On targeted request
status, `data_ready` retains its canonical-package meaning. **Clients must use
`sync_status.data_state=ready` for a uniform readiness decision.** `terminal`
describes the job, not the completion of the requested data. Existing
`activity_ready` keeps its activity meaning and is `null` for a night.

A manually dispatched night-only run can be checked with just `run_id`. Its
validated `latest-night` report supplies the wake-date, and the Worker performs
the same canonical sleep/associated-HRV verification as `FreshDataService`.
No registered request ID or new dispatch is needed. The message refers to sleep
and HRV. A missing/invalid night report remains unknown; it does not imply
missing activity files. Activity-only and R2-repair reports also use canonical
verification. Recent targeted runs do not suppress a requested general refresh.

Report reads are bounded to 64 KiB each. Completion adds one direct diagnostics
GET, plus the existing bounded canonical package reads when the report identifies
a target. No bucket inventory is added to status requests.

New pipeline stage diagnostics split R2 GET, HEAD, LIST and full inventory time;
old reports can omit these optional fields. Inventory overlaps LIST and should
not be added to total read time. Diagnostic publication uses the most recent
already initialized write budget, avoiding a new inventory after a read-only
final stage. If no stage initialized one, the diagnostic object may be absent
and pipeline timings remain unknown. Publication overhead is measured once in
the private run log. See [measurement boundaries](REFRESH_PIPELINE.md#latency-breakdown).

An activity package includes canonical local start time, summary, detailed
analysis, running Coach Input and the newest explicitly supplied context for
the same ID. It verifies required files and the Coach Input's source revisions,
effective profile and context. Missing profiles and unavailable endurance
analysis are explicit blocked states. Strength sessions do not need running
Coach Input. Raw FIT/TCX and GPS are not returned.

A night package includes canonical sleep and associated HRV. Sleep must have
positive duration, an ordered timestamp window, actual stages within that window
and a matching local wake-date; a window
marked unconfirmed is incomplete. HRV requires actual detailed readings for
the same date with valid reading timestamps. Garmin can expose a partial night
before finalizing it. Empty or zero-duration source responses preserve existing
canonical sleep while recording a negative source check.

Canonical data can be served even when summaries or monthly indexes lag.
Missing Coach Input or an outdated source/context/profile pointer can be
repaired by an R2-only targeted job without Garmin login or file downloads.
Older installations without the pointer receive this bounded derived repair.

## Coordination and limits

The existing `RefreshCoordinator` persists the scope, correlation UUID, run ID,
state and polling count in an additive SQLite table. Compatible requests share
the same job. Incompatible IDs/dates are never attached to one another. Each
scope type retains a five-minute dispatch cooldown and a 12-job UTC-day budget.
R2-only coach repairs have a separate one-minute lease but consume the same
activity budget. Existing R2 write/storage guards still apply.

The targeted workflow shares `garmin-sync` concurrency with scheduled jobs.
Activity discovery stays within the existing seven-day window and details are
limited to the selected ID. Unchanged complete files use existing source
fingerprints instead of unconditional forced downloads. The night job calls
only `get_sleep_data(wake_date)` and `get_hrv_data(wake_date)`.

Use `refresh_status(request_id=...)` for follow-up. A run ID can also resolve a
known targeted job. There are at most three short automatic polling windows per job.
For modern targeted requests, the coordinator spaces admitted observations by
at least 25 seconds using its existing durable lease table. For a targeted
dispatch with a direct acknowledgement and no verified startup receipt, the
third observation is also held until at least 90 seconds from admission. An
early call during this hold returns the remaining delay without sleeping,
spending a ticket or issuing control reads. An early call limited only by the
25-second lease may wait on the server, at most twice, and rechecks admission
after each wait. Neither delay confirms startup.
Legacy requests and the separate general-refresh contract are unchanged. Stop when
`should_continue_polling=false`, even if `terminal=false`, and report the
retry guidance. Default calls, including `terminal_inspection=false`, do not add
another ordinary window. After all three tickets are spent, a later expressly
requested `refresh_status(request_id=..., terminal_inspection=true)` can use one
additional inspection of that same modern targeted job. Never set this field
automatically or use it to continue polling. The original request ID is required;
a run alias alone, general jobs and legacy records without full modern metadata
cannot use this opportunity. A supplied run ID must match the same operation.
The two-hour observation deadline stops polling; it never authorizes a
duplicate dispatch while the existing job is unconfirmed or still active.

For a newly acknowledged targeted dispatch, a confirmed absent startup receipt
is normal bounded waiting, not a rejected dispatch. While a status ticket and
the observation deadline remain, the result uses `awaiting_startup_receipt`
and `should_continue_polling=true`. Follow the returned `poll_after_seconds`.
For observations at 0 and 25 seconds, the second result advises waiting 65
seconds for the final window. A verified queued or
running job can likewise continue within that same budget. Neither case claims
a current source check or a ready package. Invalid/mismatching receipts, failed
reads, conflicting revisions, unacknowledged POSTs and exhausted tickets still
stop polling with the duplicate guard held; do not start another sync to test
them. The one later explicit inspection is durably spent before its reads,
including unknown, failed or interrupted results. Concurrent callers, aliases,
other actors, new days, expiry and restarts cannot refund it. It keeps the same
per-call read bounds and does not reset polls, reservations, daily debits or
duplicate guards. Only existing fully correlated receipt/run/report evidence
can release a guard normally. Job completion alone establishes neither a
successful source check nor TCX/Coach completeness/freshness; read `sync_status`
and stored data separately. There is no automatic cleanup after exhaustion.

A new explicit `sync_latest_activity` or `sync_latest_night` request separately
checks at most one fully correlated, already verified targeted blocker before
refusing overlap. This bounded lifecycle check can run before two hours and
after ordinary polling has stopped. It reads one bounded startup receipt and
one exact GitHub run; it does not read a final data report or infer readiness.
Confirmed terminal success, failure or cancellation settles the old guard
atomically, then normal readiness, negative cooldown, dispatch cooldown and
daily admission still apply to the requested target. A completed job for
another date/activity never proves this target is complete.

When the job remains queued/running, keep its request ID and follow the returned
retry delay. A later separate explicit sync request can observe its later
completion; this does not spend or refill an ordinary poll window. The existing
25-second operation/actor/run gates apply, with a separate shared ceiling of 12
reconciliation observations per UTC day. Failed/unknown observations consume
that allowance and never release the guard. Exhaustion returns the next UTC-day
delay. Same-scope requests do not wait and issue a second status read in the same
call. Missing or mismatched receipt/source/owner evidence, open claims, conflicts
and unverifiable legacy operations stay protected and retain inspection
guidance. There is no background polling, lock reset or automatic
`terminal_inspection`; that explicit manual reserve remains separate.

The boolean `terminal_inspection=true` expresses the caller's request; it is not
server-verifiable proof that a person approved it. The client must obtain the
later explicit request before setting it. The durable marker and read claim are
recorded together before external reads, so retrying after an unknown result is
not another unused opportunity.

### Recovery and reader compatibility

Stopping polling does not repair a job or permit another import. Preserve the
original request, stored records and spent reservations. If a release using the
durable inspection marker fails, hold rollback to a reader predating that marker
or the `terminal_inspection` claim: its strict schema may reject the state even
after the claim closes. Retaining an old deployment is not proof it can read new
state, and deploying it does not refund the spent inspection.

Use a reviewed forward-compatible recovery or fix when needed. Do not reset,
delete, restore over, expire or migrate the records to make an old reader accept
them. Existing read tools may show stored TCX/Coach availability separately;
neither that availability nor job completion proves a new Garmin source check.
R2-only Coach Input repair rebuilds derived data from stored inputs and remains
subject to the activity budget; it does not bypass this recovery boundary.

When GitHub returns no dispatch receipt, only the request UUID's private R2
receipt may resolve the run ID. The unrelated latest workflow is never used.
An uncertain POST retains its reservation. A definite dispatch rejection (for
example, invalid inputs or access denied) ends that job and retains the cooldown,
so corrected requests can retry without leaving the scope permanently active.
Failure to read run details after an accepted POST still retains correlation.
An empty dispatch response whose private receipt has not arrived yet also
returns `dispatch_unconfirmed`, stops immediate polling and retains the same
reservation. A later `refresh_status(request_id=...)` can bind that receipt
while an ordinary ticket remains; after all three are spent it additionally
requires the later expressly requested `terminal_inspection=true` opportunity
described above. It does not dispatch another
job. Receipt lookup verifies the exact UUID key and scope, and run lookup
verifies the configured workflow before exposing the run. A successful later
lookup cannot establish why the original dispatch confirmation was absent:
an uncertain POST, malformed/empty receipt or failed follow-up lookup are
distinct possibilities. Investigating a concrete original response requires
separate evidence; neither workflow success nor delayed correlation proves
that cause.
Failed or cancelled runs do not
confirm readiness, and partial/failed source retrieval does not advance a
successful source checkpoint. A successful empty source response gives a
two-minute negative-result cooldown; the five-minute dispatch floor can
additionally delay a retry. No broad refresh is a workaround for these limits.

Canonical activity discovery sorts indexed candidates by date before limiting
them to 20. Only a current checkpoint can pin the selected ID; older canonical
sessions outside the recent window do not block a new source check. When no
indexed/current-checkpoint ID exists, at most two year-prefix listings cover the
recent window across New Year, each bounded to 1,000 objects, with 20 candidates
in total. A
truncated listing fails explicitly; supply an exact ID. Per-activity listings
are also bounded. This avoids unbounded history scans in chat requests.

## Additive storage

- `refresh/checks/v1/<scope>.json`: successful source observation, including
  negative results. No advancement after failed/partial source retrieval.
- `refresh/requests/<uuid>.json`: request-to-run receipt for correlation.
- `refresh/reports/<run-id>.json`: per-job report, including partial results.
- `activities/<year>/<id>/coach-input/v1/latest-ready.json`: derived pointer to
  an immutable canonical analysis and its source object ETags.

Existing canonical source keys, historical coach analyses, profiles and the
historical coach backfill plan remain readable. The single-activity coach path
does not list the full activity inventory or replace the backfill plan. No data
migration or deletion is needed to publish this code.

Both bulk and targeted producers now commit the same current-analysis pointer;
canonical upload time does not determine the selected version. Ordinary Coach
Input reads have bounded fallback only when that pointer is absent. Freshness
reads retain source revision, Garmin-local date, profile and context checks and
never use uploaded-time fallback as readiness proof. See
[Coach Input versioning](COACH_INPUT_VERSIONING.md).

## Incremental targeted Coach Input

The single-activity pipeline records an additive `input_signature` on the
ready pointer. It covers the supplied activity metadata, all three canonical
source revisions, the complete historically effective profile, the selected
context key and revision, and the analyzer version. Editing a profile or context
under the same ID still invalidates reuse. A future profile does not invalidate
an analysis for an earlier workout.

When those inputs match and the immutable analysis still exists in the activity
listing, the pipeline returns that ready analysis without downloading FIT JSON,
endurance JSON or TCX, running the analyzer or writing R2. It still lists only
the selected activity prefix and the profile prefix, and reads profiles and the
small ready pointer. Reuse does not constitute a new Garmin source check.

Legacy pointers are rebuilt once to acquire the signature. Missing source files
or profiles remain blocked, a missing analysis is regenerated, and stores with
incomplete revision metadata conservatively rebuild. `run_one(..., force=True)`
bypasses reuse for recovery. Existing immutable versions and the historical
backfill plan are preserved. A repair without Garmin summary metadata retains
known moving time only while the FIT and TCX source hashes are unchanged.

Run `python scripts/benchmark_coach_reuse.py` from the repository root for a
synthetic 1 MiB TCX fixture with no Garmin or external storage calls. The same
fixture run with the pre-change `coach_backfill.py` provides the baseline:

| Targeted call | GET before/after | LIST before/after | PUT before/after | Download bytes before/after |
| --- | --- | --- | --- | --- |
| Initial generation | 4 / 4 | 2 / 2 | 2 / 2 | 1,048,820 / 1,048,820 |
| Unchanged metadata | 5 / 2 | 2 / 2 | 0 / 0 | 1,049,320 / 714 |
| Repeated R2-only repair | 7 / 2 | 2 / 2 | 0 / 0 | 1,050,678 / 714 |

The benchmark also reports local elapsed time. One local run for unchanged
metadata measured 0.876 ms before and 0.465 ms after; these are in-memory Python
timings, not production network latency. This change reduces actual downloads
and analyzer work; it does not parallelize existing calls or reduce LIST counts.
PUTs were already skipped for unchanged targeted analyses. Scheduled source
windows and reconciliation require separate incremental improvements.

The pipeline logs `targeted_coach_input` with only the `analysis_reused` boolean
so a private canary can confirm the reuse branch. It logs no activity IDs or
fitness values. Run one known activity to upgrade a legacy pointer, then repeat
the same targeted request and check that reuse is true and the package is ready.

## Incremental general manual refresh

The older `refresh_today` tool still dispatches the broad refresh workflow, but
its selected new/recent running activities now use the same single-activity
Coach Input pipeline and input signature. It keeps the existing ten-activity
limit, file-fingerprint checks and source observations. Missing profiles or
artifacts remain explicit; failed analysis does not turn a successful
file import into a file failure. Missing Garmin-local dates may be recovered
from matching canonical metadata; the UTC summary date is never a local date.
The shared detail adapter reads Garmin's nested `summaryDTO` source timestamps
before fingerprinting or exporting files. Both manual refresh paths therefore
retain the local date supplied by the single-activity endpoint. Missing local
metadata in a matching stored canonical activity can be repaired from those
source timestamps without downloading FIT/TCX again.

This path no longer invokes the historical coach backfill or modifies its plan.
Its automatic Coach Input follow-up also skips manual refresh completions,
including targeted requests. Scheduled refresh, other source-job completions,
and explicit historical Coach Input jobs retain their reconciliation behavior.
The initial activity inventory used to choose candidates remains unchanged.
The broad health steps and their recent reconciliation windows remain active;
the integration checks recent source data instead of assuming a modified-since
feed. Thus "incremental" means reusing unchanged artifacts and analyses, not
eliminating all Garmin observations.

Summary export, shared by general, scheduled and targeted activity updates,
now skips objects whose single-PUT content checksum, size, type and encoding
match. It uses HEAD requests and retains all write-budget guards for changed,
missing or unrecognized objects. A repeated unchanged export preserves the
manifest's `generated_at`: this records content generation, not source-check
freshness. Each new UTC day still gets its two recovery snapshots. The manifest
is written last, so an interrupted export can resume without rewriting completed
objects. Missing files are repaired even if the manifest claims unchanged data.

`python scripts/benchmark_summary_reuse.py --baseline` reproduces the original
always-write export; omit `--baseline` to measure the new path with synthetic
CSV files and no external services. For an unchanged repeat, the baseline uses
five PUTs and one inventory LIST; the new path uses one manifest GET, five HEADs,
zero PUTs and zero inventory LISTs. Initial generation still writes five objects
and adds metadata checks. A changed CSV writes its current object, today's
snapshot and the manifest; a new day writes two snapshots and the manifest.
These are local operation counts, not production latency or total-cost claims.

The metadata checks follow [R2's S3 compatibility](https://developers.cloudflare.com/r2/api/s3/api/)
and [S3's ETag semantics](https://docs.aws.amazon.com/AmazonS3/latest/API/API_Object.html).
Multipart, missing or unexpected ETags conservatively write through the guards.
Private-canary diagnostics log only summary objects written/unchanged and the
coach reuse boolean; no private fitness values are added to these diagnostics.

## Incremental recent sleep and HRV

General manual and scheduled refresh now use `pipeline.recent_health --days 3`
for an overlapping three-calendar-day sleep/HRV check. The same per-day import
core is used by targeted night requests. Both paths validate Garmin's requested
calendar date and preserve local timestamps; UTC is never substituted for the
wake-date. Sleep requires positive duration, a valid UTC window and a stage
within that window; an explicitly unconfirmed night is incomplete. Empty or
incomplete sleep, empty/invalid HRV readings, malformed responses and
wrong-date responses preserve existing canonical data and successful per-stream
checks. The recent importer never reads or changes sleep/HRV historical plans.
Explicit historical backfill remains available through its existing entrypoints.

Canonical gzip content uses the shared checksum/size/type/encoding comparison,
so identical data skips PUT. Scoped index repair lists only the affected source
months and directly reads those monthly indexes. Existing summaries for days
with the same source key/revision and builder revision are reused; changed or
missing day summaries are rebuilt from their canonical objects. Missing/corrupt
indexes are repaired even when canonical data is unchanged. Unrelated months
are not scanned by the scoped path. Scheduled index maintenance checks recent
calendar months, retaining a separately checkpointed weekly full R2 repair;
general manual refresh does not invoke that final maintenance step. See
`HEALTH_HISTORY.md` for scope, recovery and measurement details.

After canonical storage and index success, each usable date records a small
receipt at `refresh/checks/v1/health/{sleep|hrv}/{YYYY-MM-DD}.json`, including its
actual check time and canonical checksum. Failed or incomplete dates keep their
previous receipt. Checks are independent per datatype/date, rather than a
window-wide success inferred from an otherwise completed job. When both sleep
and HRV for one date succeeded in the same recent batch, the existing night
checkpoint is also updated using the older component check time. The deployed
Worker can consume that checkpoint without a code change or redeployment.
Targeted-night successful negative checks retain their existing bounded retry
semantics; positive per-stream receipts remain separate from those negatives.

Freshness metadata is deliberately written on successful repeats: canonical
reuse is not proof that Garmin was just checked. A three-day unchanged repeat
writes six per-stream receipts plus three complete-night receipts, while
canonical and index PUT counts are zero. All actual writes retain storage,
object-count and per-run write/byte guards. Source observations are still made;
this increment does not assume a complete Garmin modified-since feed, alter the
health-summary window or optimize body-composition data.

`python scripts/benchmark_health_reuse.py --baseline` reproduces the previous
unconditional recent day writes and global index inventories, excluding legacy
plans and other workflow stages. The synthetic three-day repeat has six source
calls in either mode. Baseline: 2 GET, 5 LIST, 6 canonical PUT. Incremental:
2 GET, 6 HEAD, 3 LIST, 0 canonical/index PUT and 9 checkpoint PUT. One LIST in
each mode is the unchanged write-budget bucket inventory. This intentionally
adds freshness metadata requests while avoiding canonical uploads and global
health inventories; it is not a claim of zero total writes or lower latency/cost.

Private canary: run the ordinary broad refresh, repeat it, verify canonical
ETags and index bodies remain stable when source content is unchanged, confirm
receipts advance for usable days, and request a recently checked complete night
to verify no extra dispatch. Inspect missing/partial days separately and confirm
historical plans and prior immutable activity analyses/snapshots are preserved.
Changed-source and failure/recovery cases are covered with synthetic fixtures;
do not edit private fitness data just to manufacture a canary source change.

## Bounded summary windows and daily reconciliation

Ordinary general chat, manual and scheduled refresh now run
`pipeline.refresh_summaries`. The initial run, an expired/missing/invalid successful
reconciliation receipt, a missing local summary, or `--force-reconcile` uses the
previous wide summary windows: activity `days_back=30` (31 inclusive calendar
dates, as in the existing adapter) and 14 health calendar dates. After a successful
wide check, subsequent refreshes for less than 24 hours use activity `days_back=7`
(8 inclusive dates) and 3 health dates. Each stream is planned independently.
The six-hour refresh schedule remains unchanged. No historical plan is read or
modified by this planner; scheduled recent/weekly index reconciliation and
existing historical jobs remain separate. Their six-hour refresh trigger and
historical schedules remain unchanged.

The wide check is performed by the next normal refresh once 24 hours have elapsed,
including manual refresh. Failed or partial checks remain due for another wide
attempt. This retains overlap for delayed uploads and catches older edits within
the previous 30/14 summary windows at least once per successful daily cycle.
It is not a complete Garmin modified-since feed: edits outside those windows,
older detailed sleep/HRV/body objects, and source-side deletion are not guaranteed
to be discovered. Explicit date/year imports and historical repair remain available.
No automatic deletion of old summary rows is introduced.

Separate `refresh/checks/v1/summary/<activities|health>/reconciliation.json`
receipts record successful wide-window retrieval; `recent.json` records the latest
successful summary scope, including a wide check. They are written only after
summary export, recovery snapshots and the manifest succeed. Activity retrieval
must complete with serializable IDs/start times. Health must have no exhausted
source failures, invalid response shapes or out-of-range dates, and at least one
populated summary row for every requested day. Optional metrics can be absent;
these receipts do not assert complete sleep, HRV or individual weighing data and
do not replace those streams' own freshness receipts. Failed scopes retain their
previous positive checks and missing values retain previous CSV values.
Recovered transient rate-limit failures may be checkpointed after final success.

Missing local summaries are restored from a checksum-validated existing R2
manifest before any export. Initial creation is allowed only when no unmanifested
current R2 summary would be overwritten. Local and scheduled execution use the
same adapters/writers/export as general chat refresh; targeted activity/night
paths and explicit historical imports keep their existing entrypoints. The
existing `pipeline.fetch` CLI still defaults to the wider windows.

`summary-window-refresh` diagnostics expose window modes, counts, source errors
and elapsed time without personal values or request parameters. Garmin call
counts record SDK `connectapi` invocations, including activity pagination; login
and internal SDK/HTTP retries are outside that counter. One login/client is shared
by both summary adapters. No permissions or Worker deployment change is required.

Run `python scripts/benchmark_summary_windows.py` for a reproducible synthetic
comparison using the real adapters, SDK activity pagination, writers and R2Store.
Its fixture has two activities/day: previous repeat uses 66 recorded Garmin calls;
recent repeat uses 19 (health SDK calls 61 versus 17). Unchanged summary content
still skips all five summary PUTs. Compared with the previous summary step's
1 GET / 5 HEAD / 0 LIST / 0 PUT, recent repeat adds two receipt GETs, two small
receipt PUTs and one required bucket-budget LIST. Initial/due wide checks retain
wide source volume and write up to four receipts. Synthetic timing is not a
production latency or total-cost claim. Live validation must compare the initial
wide check with recent repeats, preserve old CSV rows/plans/activity history and
verify independent canonical health checks and activity readiness.

## Incremental recent individual weigh-ins

Garmin dayview samples may include both an ISO `calendarDate` and an epoch-valued
`date`. The epoch field is validated as a timestamp, rather than compared as an
ISO calendar declaration. The requested Garmin day and any explicit calendar
dates still have to agree; UTC timestamps never replace the local calendar day.

General manual and scheduled refresh use `pipeline.recent_body --max-days 3`
with the freshly fetched local health summary. Standalone calls without
`--summary` read the current R2 health summary instead. This retains the existing
three most recent measurement dates, rather than assuming daily weigh-ins or a
three-calendar-day window. Dates are selected directly from Garmin's populated
weight summary rows; the runner permits a source-local day one day ahead of its
clock. Missing older dates are handled by the existing explicit backfill jobs.

The importer uses `get_daily_weigh_ins`, whose dayview request includes all
individual measurements. It keeps every actual sample and its original clocks,
ID and optional composition fields. Dayview rows and nested metric lists must
all be usable: positive individual weights, valid timestamps and consistent
declared/local dates. Empty responses, aggregates-only, latest-only wrappers,
malformed/mixed-date rows and incomplete required sample fields preserve the
previous canonical object and successful receipt. Optional composition fields
may be absent on legitimate weight-only measurements. An empty day is not
interpreted as permission to delete existing data.

Canonical keys and schema remain `health/body-composition/v1/YYYY/MM/day.json`.
Normalized samples are sorted deterministically without deduplication, so
provider ordering alone is not a content change and repeated wall clocks during
DST retain both actual samples. A formerly stored different array order can
require one guarded write for a selected day. Full valid nonempty dayviews
replace the selected day's representation when samples are added, corrected
or removed; no other days are rewritten. The shared checksum/size/type/encoding
comparison skips identical canonical PUTs. Existing storage/write guards apply.

Successful receipts use the shared per-stream/date format at
`refresh/checks/v1/health/body_composition/day.json`. Receipt times reflect actual
checks, including unchanged results, and advance only after canonical storage
success. No body index or combined night receipt is created. Ordinary refresh
does not read or modify any historical backfill plan or inventory the body
source prefix. Explicit historical backfill and repair retain their existing
entrypoints and behavior. Sleep/HRV defaults and targeted requests are unchanged.

`python scripts/benchmark_body_reuse.py --baseline` runs the actual prior
body-only backfill routine on synthetic data; omit `--baseline` for the new
routine with a local summary, as in the workflow. An unchanged three-date
repeat retains three source calls. Baseline: 2 GET / 0 HEAD / 3 LIST / 3 canonical
PUT / 1 plan PUT. New path: 0 GET / 3 HEAD / 1 LIST / 0 canonical or plan PUT /
3 small receipt PUT. The one new-path LIST is the unchanged bucket-budget
inventory. Standalone R2-summary fallback adds one GET. Initial imports add
three receipt writes to the three canonical writes. These are synthetic counts,
not production latency or total-cost claims; wider source-window tuning remains
separate work.

Private canary: preserve the body historical plan, selected canonical objects,
sleep/HRV checks and prior activity history before ordinary refresh. Repeat the
same refresh and compare unchanged sample contents, advancing successful body
receipts and preserved historical plan. All measurement times/IDs and optional
fields must remain readable. Provider edit, partial-response and interrupted
write cases use synthetic fixtures instead of editing real fitness data.

## Measurement and private-canary validation

Responses and structured diagnostics expose canonical JSON GETs, canonical
LISTs, summary/profile reads, GitHub requests and elapsed milliseconds. The
summary/profile counters count service calls; their internal storage requests
are not included in canonical GET/LIST totals. Logs contain control state and
correlation UUIDs, never fitness values or Garmin activity IDs.

The synthetic runtime fixture for a complete, fresh night uses three canonical
GETs (checkpoint, sleep, HRV), zero LISTs and zero GitHub requests. Fresh complete
activities also require zero GitHub requests. Previously the latest-activity
tool always dispatched and polled. These fixtures verify request volume, not
production latency or total cost. Real Garmin/GitHub delays remain external.

Before deploying the private canary, review this PR and its passing Python,
Worker, privacy and dry-run checks. Then, under separate deployment approval,
validate a fresh stored package, one missing workout, one partial night,
duplicate requests, travel/DST dates and a source edit. Check source age,
package ID, missing components, bounded requests and warm-worker reads. Observe
a representative run before considering promotion to the independent public
history. Do not enable the data-producing workflow in the public source repo.


### Component failure coverage

Recent body-composition refreshes distinguish a verified empty dayview from
wrong-date, malformed or incomplete measurement data. Only the verified empty
dayview is a successful not-ready check. Invalid measurements keep the previous
good object and successful checkpoint, and contribute a source error to the
existing refresh diagnostics. Missing weight or measurement time is unverified;
a legitimate zero in another measurement field remains zero.

Fatal login, source or transport errors may leave startup evidence and diagnostics
without a complete terminal report. Such a request remains unverified through
the existing correlation guard: it does not establish a new successful source
check or justify another dispatch. Stored data and their prior check time remain
separate evidence. The synthetic source-status contract tests exercise these
cases, combined health/body errors, and a complete general component sequence
through both MCP JSON and SSE; they do not attest live SDK transport, every
optional training source, or production recovery.
