# Managed Connect sessions

Managed access is opt-in. The ordinary static credential path stays available
when managed access is disabled. Never configure two writers for one session.

## Trusted host

The trusted Actions entry point validates the workflow, repository, run and
account. In managed mode it sets `GARMIN_CONNECT_SESSION=managed` for the
legacy provider and requires an explicit `GARMIN_ACCOUNT`. Neither
`GARMINTOKENS` nor `GARMINTOKENS_FILE` may be present in that client scope,
even if empty. A missing owner stops the job. There is no static fallback.

`pipeline.connect_session.execute` claims one job and binds its owner around
one serial CLI call. All calls to `_login` in that scope share a read-only
client for the same account. The client cannot send after exit. Only trusted
code can run inside this process. Keep the key, session, client, account and
provider responses out of logs, artifacts and external job inputs.

Explicit Personal routes for morning HRV and the night battery curve keep
their own key and matching account. Diagnostics and static local bootstrap
cannot borrow this session. Dated archive access requires its own binding.

## Private storage and setup

Use a separate Fernet key kept outside the bucket. The existing private R2
store holds encrypted objects under `private-session/v1/<repository ID>/`.
Protect that prefix from other writers, public reads, deletion and expiration.
The host must serialize jobs. A process-local budget guard cannot coordinate
independent processes.

* `provision` accepts the three SDK session fields once. It checks for absence
  of the setup marker, head and first claim, then creates and reads back the
  marker and head. It never replaces a missing head behind a prior marker.
* If setup ended ambiguously, `confirm` only reads. It requires the same key,
  repository, account, marker and initial session fields, with no job or
  first claim. Neither setup operation contacts Garmin.
* Each new job creates a numbered claim before entry. An existing claim
  blocks reuse of that slot, including after rollback of the head alone.
  Retain all claims. The limit is 8,192 jobs. Restoring or deleting the whole
  history defeats this protection. There is no automatic reset.

## Sharing with a dated collector

Upgrade all readers and the rollback build before using either new operation.
Older builds reject the extended job history. Drain old runs and prevent reruns.
Keep hosted jobs and the archive serialized even with the shared claim check.

The trusted host can call `history_collect.managed_date_phase` inside one
date child. Supply the authenticated account, repository ID, protected key,
original handoff and the controller's SHA-256 of the exact dated intent.
Never pass a session or key on the command line. This opt-in API leaves the
static CLI unchanged. A managed host must exclude static credentials.
Each dated intent, including a separate empty-result check, uses one slot
under a distinct history ID. A replay cannot stand in for a successful read.
Require both the original data receipt and a matching `SESSION.json` with
the same intent digest and data exit. Keep the existing date, identity,
HTTP and reload limits. Budget inventory, claims, renewals, final writes
and readbacks across all children before launching.

## Changing the storage key

Keep all data jobs stopped and set the mode to `migrating`. Retain the
existing key until the change is confirmed. Set a fresh, independently
protected Fernet key in `SLIPSTREAM_CONNECT_NEXT_KEY`. Run setup once on
main with `rotate`. It checks the current ready state and takes the next
numbered slot. This slot counts toward the 8,192 limit and serves as the
new encrypted installation marker. The conditional head write retains the
session and ordered job history. Only the most recent rotation marker is
read after a change. Keep all previous objects.

After confirmed success, install the new key as `SLIPSTREAM_CONNECT_KEY`.
Run `verify-rotation` with the exact rotation run ID as `rotation_run`.
Verify the main revision, first attempt, executed step and successful
exit for both runs. Confirm the same rotation from the archive host and
remove the temporary secret before resuming managed access. Neither
operation calls Garmin. On any ambiguity stop, preserve the evidence and
reconcile read-only. Never retry a change or fall back to a stale key.

## Renewal and failures

Each renewal persists intent before the request, saves the candidate session,
then promotes it only after verifying the account. Every state change requires
a conditional write and an exact readback of the revision and encrypted bytes.
Closing the job records the run ID. A completed run seen again returns
`prior` without invoking the CLI.

All stores and stages in the job share the original write and bucket limits.
Replacements and failed attempts count in full. Admission checks five writes
before claiming and four before each renewal. Product writes leave one attempt,
one object and 2,000,000 bytes for closing. This reserve does not increase
any configured limit.

Session results (`unused`, `unchanged`, `renewed`) are independent of the
product exit code. A stopped owner or uncertain close returns `blocked` when
the product code is available. Other session failures raise a neutral error.
Stop on uncertainty. Check physical termination, the last confirmed state
and the product's own receipt separately. Even a verified session does not
prove that the requested data was stored. Never delete a claim, restore an
older session or resend automatically to resolve a missing result.
