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
their own key and matching account. Provider diagnostics, local bootstrap and
archive authentication cannot borrow this session.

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
