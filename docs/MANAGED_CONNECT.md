# Share a renewed Connect session across hosted jobs

Use only in a trusted private installation. Anyone able to change a workflow
or code executed with secrets may obtain the session. Limit repository access,
protect main and review code and dependency locks before rollout. The read-only
application policy does not restrict what a stolen Garmin session could do.
The storage key and encrypted session must stay outside health products, tool
responses, exports, logs, test data and artifacts.

## Prepare

Keep the legacy provider selected. Bind the intended account using
`GARMIN_ACCOUNT` or the existing `GARMIN_MORNING_ACCOUNT` secret. Both must
match when present. The account string is verified against Garmin during
actual use. An initial storage check cannot verify a Garmin login.

Use a dedicated private bucket or the existing private installation bucket
with the session prefix reserved exclusively for this installation. Restrict
access, prevent lifecycle expiry, and exclude the prefix from exports, bulk
restore and any other writers. Require conditional creation, version-matched
writes and readback. Never restore an older head or remove claim markers.
The mechanism cannot detect an operator reverting the entire bucket.
Do not enable it when the storage or repository is shared with untrusted
writers. The repository ID selects its own namespace.

## One-time transfer

1. Pick a quiet window. Confirm the existing credential belongs exclusively
   to these hosted jobs. Reconcile unfinished requests and verify the exact
   reviewed main revision. Disable old automation paths and never rerun an
   older workflow with this credential.
2. Set the repository variable `SLIPSTREAM_CONNECT_MODE` to `migrating`.
   Wait for a completely idle queue, including older runs, and prevent new
   jobs during the transfer. The transition blocks ordinary Connect access.
3. Create a new dedicated Fernet key with `Fernet.generate_key()` from the
   pinned cryptography dependency. Transfer it directly to the private
   Actions secret `SLIPSTREAM_CONNECT_KEY` through a secure channel.
   Keep it independent from R2 credentials and all other keys. Never pass
   the value as a command argument or print it.
4. Manually run **Set up private Connect storage** on main with action
   **provision** once. Verify the exact commit and successful execution of
   the storage step. Run **confirm** as a separate first attempt. It only
   checks the unused installation against the original session. Neither
   action contacts Garmin. Never repeat a write after a lost response.
   If either result is uncertain, remain in migration and investigate.
5. With both results confirmed, retire access to the old `GARMINTOKENS`
   secret under the installation's change policy. Check the queue again
   and set the variable to `managed`. Keep the new key unchanged. Observe
   successive ordinary jobs and verify their actual products separately.

## Operation and recovery

The three commands cover refresh, activity refresh, three scheduled
backfills, activity backfill and granular pilot. The standalone connection
check has no access to session storage. Use the existing read-only Personal
diagnostic where configured. The local archive needs an independent login.
Managed runs require main and a first Actions attempt. The regular queue,
time limits, individual product gates and write limits still apply.

A new session claim needs space for five writes, including a permanent
marker. Each additional renewal needs three more writes. One final write
and up to 2,000,000 bytes remain reserved for closure. Include inventory
and readbacks in capacity estimates. Plan a separately reviewed replacement
before 8,192 claims, before retiring a key, or if the key is lost. Do not
change a key in place or delete markers to make room.

Check the final Actions conclusion, the session status and the data receipt.
A successful close may report unused, unchanged or renewed. On an uncertain
renewal or interrupted close keep access blocked. Confirm the process has
ended, identify the run and review the last confirmed step without revealing
secrets. A verified identity alone cannot prove a product completed.
Reconcile data independently. Do not replay the old credential, switch to
an older workflow or retry a failed exchange. If reliable reconciliation
is impossible, arrange a separate fresh sign-in and a controlled replacement
under a new storage generation. This release has no automatic reset.
