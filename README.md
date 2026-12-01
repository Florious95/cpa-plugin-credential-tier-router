# Credential Tiers

Credential Tiers is a native [CLIProxyAPI](https://github.com/router-for-me/CLIProxyAPI) plugin that manages Codex and Antigravity credentials through four clear tiers: Primary, Regular, Backup, and Paused.

The embedded Management Center page uses named policies instead of numeric scores and provides quota refresh, filtering, previews, manual overrides, and an audit history. It reuses the Management Center's saved sign-in state and never asks for or persists a second copy of the management key.

## Features

- Four policies: quota bands, balanced rotation, reset-soon first, and manual primary/backup.
- With pool management disabled, quota bands map `>=50%` to Primary, `20–49%` to Regular, `1–19%` to Backup, and `0%` to Paused.
- An Antigravity credential at 0% (or newly paused) records a durable rest deadline, defaulting to 16 hours; early upstream quota recovery does not release it.
- A failed quota probe keeps the last known result until the configured consecutive-failure threshold is reached, while preserving an active rest deadline.
- `active_pool_size` (default 4) manages persistent Primary workers per provider. Incumbents keep their seats even at 1% quota or during transient probe failures; strategies rank only reserves filling actual vacancies. Zero disables pool management.
- Managed rest uses priority `-1` plus an initial `disabled=true` to break CPA affinity. The following inspection consumes an owned enable permission while retaining priority `-1` until the deadline. Terminal TOS disables are never released by this flow.
- The usage plugin observes Antigravity failures passively. It has no network-switching responsibility and never launches external commands.
- **v0.4.11:** Antigravity HTTP 403 uses a separate default-on trigger for the same persistent pool lock and manual restore. With the trigger off, non-TOS 403s keep their timed rest. Structured TOS violations are never auto-enabled, even by pool restore.
- **v0.4.10:** an Antigravity HTTP 429 with structured Google `ErrorInfo.reason=QUOTA_EXHAUSTED` places only that credential in a 16-hour managed rest. Other 429s retain the manual full-pool lock when `pool_lock_429_enabled` is true. Codex is unaffected.
- Credential updates preserve the complete auth document and change only managed scheduling fields.
- Nested backup files are excluded from scheduling and writeback.
- Credentials within the same tier remain available to CPA's normal round-robin selection.

## Installation

Install **Credential Tiers** from CLIProxyAPI's Plugin Store, or download the archive for your platform from the [latest release](https://github.com/Florious95/cpa-plugin-credential-tier-router/releases/latest).

Release archives use this format:

```text
credential-tier-router_<version>_<goos>_<goarch>.zip
```

Extract the dynamic library at the archive root into CPA's matching plugin directory, for example:

```text
plugins/linux/amd64/credential-tier-router.so
```

Enable the plugin in `config.yaml`:

```yaml
plugins:
  enabled: true
  configs:
    credential-tier-router:
      enabled: true
      auto_apply: false
      pool_lock_429_enabled: true # unclassified 429
      pool_lock_403_enabled: true # any failed AG HTTP 403
      strategy: quota_bands
      active_pool_size: 4 # per-provider admission target; zero disables pool management
      interval_minutes: 15
      provider_scope: codex|antigravity
      antigravity_group: gemini
      failure_threshold: 3
      rest_duration_hours: 16
      geo400_rest_hours: 2
```

`active_pool_size` sets the Primary admission target independently for each configured provider. `rest_duration_hours` controls the Antigravity post-exhaustion hold. The single-account fallback for non-TOS HTTP 403 (with 403 pooling off) and HTTP 400 containing both `FAILED_PRECONDITION` and `User location is not supported for the API use.` (case-insensitive) uses `geo400_rest_hours` (default 2 hours).

The first configuration card contains the original policies and base settings. The second, independent **在岗与休眠** card contains the worker target, exhaustion-rest duration, and Geo-400 rest duration.

### Antigravity 403/429: quota rest and manual pool lock

An HTTP 429 with an exact `type.googleapis.com/google.rpc.ErrorInfo` and `reason: QUOTA_EXHAUSTED` uses a fixed 16-hour managed rest for that credential. It is initially hard-disabled with a persisted `needs_unpause` flag. Periodic inspection consumes that one-shot permission on disk before clearing the hard-disable, retaining priority `-1` until the deadline. Manual pool restore is fenced by the durable routing lock: each successful enable keeps its file-side UUID but marks it as already released. The final unlock consumes those permissions, then removes the matching file-side markers. An interrupted cleanup leaves no usable authority. A hard pause starts with a durable pending UUIDv4 intent that grants no enable permission. Once the host write succeeds, the credential's `cpa_pause_id` becomes the active ledger `pause_id`. After a crash or uncertain host acknowledgement, the plugin adopts an exact matching pending UUID on a disabled, paused credential, with the original rest deadline. It never adopts an arbitrary historical UUID. If the ledger write fails, the plugin restores the prior credential document only if it still matches the just-written projection; a rollback failure or intervening edit is reported without granting new enable permission. Planning, extending and clearing an existing managed-rest hard-disable require both IDs to match. Missing IDs and stale historical copies do not grant enablement, even if the rest deadline was reused. If the credential write fails after consumption, that rest does not grant another enable attempt. Manual pool restore never hard-disables an already restored credential again as compensation for another credential's failure. Later manual disables are not reversed; legacy rests without the flag never grant enable permission. A late structured quota event can still record a rest for a credential that the full-pool latch disabled, provided the lock snapshot records it as previously enabled or it already has a pending owned unpause. A quota 429 extends shorter existing rests to at least 16 hours from the event; a longer existing rest is never shortened. The pool-lock toggle does not disable this per-credential rest.

With `pool_lock_429_enabled: true` (the default), other failed Antigravity HTTP 429 records, including malformed or unclassified bodies, trigger the full-pool lock. The persistent flag has **no expiration**: inspections, per-credential rests, quota200, Apply and plugin reload cannot unlock it. Automatic AG quota probes are skipped while locked; Codex retains its normal policy. Newly discovered AG credentials are paused and require separate enablement after release.

The **429 全池熔断保护** toggle saves immediately. Set `pool_lock_429_enabled: false` temporarily while debugging a new client's text rules: subsequent unclassified 429 events skip the pool lock and do not change auth files; structured quota rests still apply. Switch it back on for production. Missing options in old configs/state default to true; explicit false survives restart. Turning protection off **does not unlock an existing latch**, nor change native 429 stop/cooldown or the separate 403 switch. Protection-only saves do not rebalance workers or reset the inspection timer.

The **403 全池熔断保护** toggle independently controls future 403 trips. When on, any failed AG HTTP 403 uses the same persistent lock without creating a timed rest or filling a vacancy. The API keeps the existing `pool_locked_429` and snapshot keys for compatibility; `pool_lock_reason` records the first trigger (`403` or `429`). Both causes share `/pool/restore`. A later trigger cannot replace the original snapshot or let a concurrent restore unlock the pool. Turning either switch off never unlocks it.

The dashboard shows a persistent warning and a confirmed manual-release action. The authenticated endpoint is:

```text
POST /v0/management/plugins/credential-tier-router/pool/restore
```

Manual restore uses the existing quota observations and scheduling policy, without making a model or quota request. It restores pre-lock eligible AG accounts to normal worker/reserve priorities; original external disables and still-active ordinary rests are preserved. It reads current auth documents rather than restoring old tokens/proxies. Partial failure or process exit retains the routing gate and completed writes; maintenance does not reapply the blanket disable while restore is in progress. Retry resumes from the existing files; missing or unreadable snapshot entries keep the gate locked. A genuinely new lock-triggering 403 or 429 still wins and can reapply the protection projection. Calling GET, saving settings or toggling a native account flag never clears the latch.

**Native cooldown side effect:** CPA8.0.70 `conductor_lifecycle.go` calls `clearCooldownStateForAuth` for disabled auths. This plugin does not call a cooldown-reset API, but the required hard disable can itself clear native runtime cooldowns. Strict cooldown preservation requires host changes; it is not an implementation guarantee.

**Safety boundary:** keep CPA's native AG429 `stop-and-cooldown` rule. Usage delivery is asynchronous: the scheduler refusal protects later selections but cannot retract already-inflight requests. The host supports only individual full-document auth saves, not batch transactions or field CAS; the guarantee is a durable logical latch plus replayable per-file projection, not filesystem atomicity or immunity to concurrent core token writes. Do not unload/fuse/downgrade the protection plugin while locked; the scheduler slot must not conflict with another scheduler plugin. Mixed-provider routes containing AG fail closed while locked. OAuth maintenance/admin API-call traffic is outside this model-selection gate.

### Managed rest lifecycle

1. A matching regional 400 or a non-TOS AG 403 with 403 pool protection off immediately writes `priority:-1` and `disabled:true` together and records a durable `geo400_rest_hours` deadline (default 2 hours). Reserve admission does not undo this hard-disable in the same event.
2. The next inspection (default 15 minutes) writes `disabled:false`, retaining `priority:-1`. This recovery runs before slow quota probes, and also runs when ordinary Auto Apply is off; in that case only existing managed-rest credentials are touched, without reserve admission.
3. During rest the page displays **强制休眠至…** with remaining time, even if the quota probe is unknown or retrying. Neither early quota recovery nor repeated errors extends/releases the existing rest.
4. At or after the deadline, priority alone returns to a usable tier (normally Backup 200, or Primary 400 if an enabled pool has a vacancy). Failed writeback keeps durable recovery ownership for the next attempt or restart. Genuine external disables without managed-rest ownership are never cleared.

Structured `TOS_VIOLATION` events and native TOS file markers persist a terminal prohibition. It overrides the pre-lock snapshot and any old rest intent/UUID. Ordinary polling and `/pool/restore` never auto-enable that credential or grant a new managed-rest enable permission. TOS observations preserve an already terminal native credential file byte-for-byte. If the file lacks terminal TOS protection, they write the native marker and revoke the file-side UUID even if saving the plugin ledger fails. A successful quota check is not proof that a TOS suspension is resolved.

Old network-control configuration fields are ignored on load and disappear on the next state save. There are no network commands, return timers, network management routes, or network controls.

Start with `auto_apply: false`, open **Credential Tiers** in Management Center, refresh quota, and review the preview before enabling automatic writeback. The regional400/403 usage listener is passive and does not depend on the quota probe timer.

## Persistent Primary workers (v0.4.5)

The state file (`credential-tier-router/state.json`, overridable with `CREDENTIAL_TIER_ROUTER_STATE_PATH`) stores each provider's ordered `active_pool.members` and membership `generation`. Membership, not the latest quota ranking or a temporary auth-file priority, is authoritative:

```text
next members = current members - terminal departures + vacancy admissions
vacancies = max(0, active_pool_size - surviving members)
```

- **Keep:** a worker with positive quota, unknown quota, no snapshot, or transient probe failures below `failure_threshold` retains priority 400. Idle 100% reserves never replace it. Unprobed/retrying reserves cannot acquire a seat.
- **Leave:** explicit quota `<=0`, an unexpired rest, external disable/manual pause, host unavailability/deletion, or consecutive probe failures reaching `failure_threshold` release the seat. The failure threshold is a configured circuit-breaker policy, not proof of upstream account death; even a widespread probe outage reaching it releases affected workers.
- **Replace:** only the resulting vacancies are filled. Recovered former workers wait in Backup (200) rather than reclaiming occupied seats. Regional400/403 retirement and cache-based replacement do not wait for an in-flight quota probe.
- **Resize:** increasing the target fills additional vacancies; reducing it to a positive number never evicts surviving workers. For example, 4→2 retains all four until departures drain the excess. The target is therefore not a hard cap during shrink or migration. Setting it to **0 explicitly opts out**: policies directly assign tiers and the sticky-worker guarantee is disabled.
- **Migrate/restart:** only a missing provider entry bootstraps from existing priority-400 workers, including unprobed ones. An initialized empty pool stays initialized. A preserved state file survives restarts/hot reloads; existing membership repairs drifted auth priorities. Removing the state file discards this identity. No attempt is made to reconstruct past workers from cumulative call counts.
- **Commit/recover:** desired membership and quota/rest state are saved before auth writes. Departures are written before admissions; a failed write stops promotion. The next apply/reload replays the durable intent. A failed state save prevents promotion; unreadable/invalid state fails closed instead of overwriting it as a fresh installation. Successful complete inventory is required before treating an absent auth as deleted.
- **Preview:** quota observations are refreshed; it does not apply tiers or membership changes. A native TOS observation may still persist a terminal disable. Automatic replay requires `auto_apply: true`; explicit Apply is available otherwise. Passive regional400/403 safety retirement remains independent of Auto Apply.

This prevents plugin-induced worker churn; it does not pin individual conversations inside CPA or guarantee an upstream provider's Prompt Cache lifetime. CPA still selects among the surviving Primary workers.

## Policies

With pool management enabled these policies order **vacancy candidates only**, except explicit pause remains a terminal exit. Manual Primary/Backup settings do not preempt existing workers. With `active_pool_size: 0`, they directly control tiers as below.

| Policy | Behavior |
| --- | --- |
| Quota bands | Assign tiers from remaining quota. |
| Balanced rotation | Keep healthy credentials in one tier and let CPA rotate them. |
| Reset-soon first | Prefer credentials that reset within 24 hours and still have quota. |
| Manual primary/backup | Apply a fixed named tier to each credential. |

The plugin currently manages `codex` and `antigravity` auth files. For Antigravity, the UI can evaluate either the Gemini quota group or the Claude/GPT quota group.

## Build

Go 1.24 and a C compiler are required because CPA's native plugin ABI uses cgo.

```bash
make test
make vet
go test -race ./...
make package VERSION=0.4.11
```

The package target writes a platform zip and checksum into `dist/`.

## Security

- Management API requests require CPA's management key.
- The embedded page reads the Management Center's same-origin saved sign-in state and keeps the decoded key only in JavaScript memory.
- If the Management Center sign-in was not saved, the page asks the user to sign in there with **Remember password** enabled; it never displays a separate key field.
- Auth tokens are read through CPA host APIs and are not returned to the browser.
- The plugin rejects nested or unsafe auth filenames before writeback.
- State files are written with owner-only permissions.

Please report vulnerabilities privately through GitHub's security advisory feature rather than a public issue.

## License

MIT
