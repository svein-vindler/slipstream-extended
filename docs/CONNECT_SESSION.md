# Managed Connect sessions

This Python integration is off by default. Existing jobs leave
`GARMIN_CONNECT_SESSION` unset. No workflow or persistent owner is supplied.

The only accepted value is `managed`. It requires the legacy provider (the
default), an explicit `GARMIN_ACCOUNT` and the absence of both `GARMINTOKENS`
and `GARMINTOKENS_FILE`, even if empty. A trusted host must first claim an
exclusive owner and enter `with bind_owner(owner):` from
`pipeline.sources.owner_adapter` around a single serial job. Environment
variables cannot provide an owner. Calls to the usual `_login` within this
scope share one read-only client for the exact account. After exit that
client cannot send requests.

The host provides `account`, `check()` for continued ownership and
`current()` for the confirmed serialized SDK session. It must durably
record `begin()` before each renewal attempt, protect the unconfirmed
`stage(session)` and atomically promote it on `commit()` only after
the account is verified. The adapter reads the saved version back.
A rejected or uncertain exchange calls `stop()` and blocks further
sends. The host must reconcile unfinished attempts before another job,
own the lease through physical completion and suppress sensitive logging.
Never expose the owner, client or serialized values to an external job.

Explicit Personal routes for morning HRV and the night battery curve keep
their own key and matching account. Provider diagnostics, setup, local
bootstrap and archive authentication cannot borrow this session.
