# Explicit morning source plan

## Scheduled refresh

In `refresh.yml`, an absent or empty repository variable
`GARMIN_MORNING_HRV_PROVIDER` preserves the single connection and leaves
`GARMIN_MORNING_SOURCES` unset. With the legacy default, the exact value
`personal` selects the fixed map `{"hrv_readings":"personal"}` on weekday
and weekend mornings. Only the refresh execution step gets the additional
Personal key. It uses the existing `GARMIN_ACCOUNT` secret first. For an explicitly selected
morning or [night curve](NIGHT_SIGNALS.md#selecting-a-single-body-battery-curve)
override, if that secret is absent, `GARMIN_MORNING_ACCOUNT` supplies the
binding for both connections. Ordinary manual and overnight runs ignore the variable.
An invalid morning selection, a different default or conflicting inputs
stop the run. Missing credentials or an invalid account binding stop it
before storage or login. Each adapter checks the actual account at login
before supplying data. A failed connection has no automatic fallback.
See [installation](INSTALL.md) for setup and removal.

## Custom scheduled environments

The scheduled morning entry in `pipeline.refresh --workflow` accepts one
nonempty JSON object in the job environment. With a legacy default, this
example selects Personal for HRV and pulse while keeping sleep on legacy.

```json
{"hrv_readings":"personal","heart_rate_readings":"personal"}
```

With a Personal default, `{"sleep_stages":"legacy"}` selects legacy for sleep.
Omitted products inherit the installation default from `GARMIN_PROVIDER` or
`GARMIN_PROVIDER_FILE`. The implicit default is legacy. Explicit choices must
be supported. Inherited Personal sleep remains unsupported.

The two morning schedules use the same validation before storage or login.
Manual dispatch with this setting is rejected. The separate overnight schedule
ignores the setting. Other jobs, historical work and local refresh have no
per-product routing. Blank text, an empty object, duplicate or unknown keys,
other products, unknown providers, and maps over 4096 characters are rejected.

`configured_morning_plan(env)` in `pipeline.morning_source_plan` returns
`None` when the setting is absent. Otherwise it requires a common verified
account binding in `GARMIN_ACCOUNT` or the installation metadata. Each selected
connection needs exactly one credential source in its existing environment
variable or the corresponding `_FILE`. Use `GARMINTOKENS` for legacy and
`GARMIN_PERSONAL_API_KEY` for Personal. Keep credentials out of the map.
The job fixes the plan once and opens credential files lazily at login.
Removing the setting restores the original behavior on the next invocation.

The refresh diagnostics include the selected routes, login attempts, logical
calls and sanitized failures under `source_plan`. Legacy connectapi counters
exclude Personal. Previously verified checks can satisfy a resumed morning
even when the plan changes. Routes describe which connection would perform a
new read. A reused pulse day prevents the job from claiming a new check of the
entire pulse scope. This feature does not reprocess history or verify a switch.

## Direct Python use

`run_morning(..., source_plan=plan)` accepts an explicit plan for one morning.

Build the immutable plan before collection with `morning_plan(default, overrides,
alternate=...)` from `pipeline.morning_source_plan`. Both selections are existing
`ProviderSelection` objects. Construction validates configuration without opening
credential files. Every opt-in selection requires an explicit account binding.
Two connections must have the same binding. No account or credential appears in
the plan representation or returned routing report.

```python
from pipeline.morning_source_plan import morning_plan
from pipeline.night_followup import run_morning
from pipeline.sources.garmin import _login

plan = morning_plan(
    legacy_selection,
    {"hrv_readings": "personal", "heart_rate_readings": "personal"},
    alternate=personal_selection,
)
report = run_morning(store=store, login=_login, now=now, source_plan=plan)
```

The ordinary scheduled-invocation and aware-clock checks still apply. A custom
login callback must accept `chosen=selection` and return the corresponding
existing adapter. The legacy login installs its read-only guard and verifies the
actual account. Personal explicitly verifies its account before fitness access.
The routing layer checks the returned provider and verified account as well.
An unavailable or mismatched connection cannot supply a product or advance that
product's successful check. Each selected connection is opened at most once per
invocation. A later invocation may try it again.
The group applies the existing night and pulse normalizers before returning each
response. Invalid or wrong-date data stops further calls on that connection,
including later pulse calendars. A documented pending shape does not stop it or
an independently verified sister connection.

| Default | Explicit override | Sleep stages | HRV | Daily pulse |
| --- | --- | --- | --- | --- |
| legacy | HRV personal | legacy | personal | legacy |
| personal | sleep stages legacy | legacy | personal | personal |
| personal | none | unsupported | personal | personal |

`heart_rate_readings` can be overridden independently to either configured
provider. Personal sleep stages remain unsupported. An explicit unsupported
choice, unknown product/provider, unavailable connection or mismatched binding
is rejected before collection. There is no automatic alternate connection.
Sleep-pulse augmentation may reuse the selected sleep response only when sleep
and pulse select the same provider. It cannot silently supplement Personal pulse
from legacy sleep. Reusing a previously verified night does not refetch sleep
just to supplement pulse.

Sleep and HRV retain the existing wake-date, clock provenance, normalization,
canonical schemas, indexes and conditional publication. A short HRV response
still preserves prior observations. Daily pulse calendars come from the existing
native night reader and can span adjacent dates at local midnight or travel.
Both connections use the same `R2Store` and its run inventory/write allowances.
One shared ceiling allows nine logical fitness calls: two current-night products
and up to seven pulse source calendars. Authentication attempts are counted
separately, at most one per selected connection. This is not a physical HTTP or
Garmin quota claim. Existing adapter request/byte limits and transport guards
remain in force. Legacy physical retries are not newly measured here.

The opt-in interface returns `partial` with sanitized connection failures when
one product cannot be collected, allowing independently verified HRV to survive
an expired legacy session. It does not turn a failed product into empty data.
Old canonical bytes and successful checks remain valid history, without claiming
a new check. A night check still requires successful sleep and HRV records, and
fresh references separately require verified pulse. A stored sleep/HRV pair alone
does not prove complete pulse or reference coverage. Storage, budget, unknown
write and publication errors still propagate. Standard callers retain their
existing source-failure behavior.

`tests/test_morning_hrv_workflow.py` runs the selector from `refresh.yml` with
synthetic runner files and passes the resulting map to the scheduled entry.
The scheduled entry is covered by `tests/test_morning_provider_config.py`,
including both default directions, partial results, a resumed job and rejected
settings. `tests/test_morning_source_plan.py` uses actual `run_morning` and `recent_health`,
the real guarded legacy SDK and Personal adapter over synthetic HTTP, and
`HealthClient`/`R2Store`. It checks both useful default directions, explicit pulse,
account mismatches, auth/service/rate failures, malformed/wrong-date data,
preservation and resume, no cross-provider pulse supplementation, shared logical
budget and storage-failure propagation. All fitness and storage data are
synthetic. Live scheduling, credentials and provider availability are unverified.
