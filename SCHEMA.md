# `cais` State Files and `slots.json` Schema

This document describes the on-disk reservation ledger format (`<state_dir>/slots.json`), its shared-lock relationship with `cai-o`'s observation cache (`<state_dir>/observe-cache.json`), the holder-liveness and reaping rules, and the settlement atomicity contract implemented by `cai-s` (`src/lib.rs`).

One exclusive OS file lock on `<state_dir>/state.lock` guards both `observe-cache.json` and `slots.json`, preventing double-spend across threads and OS processes.

## Files and state directory

All state files live under `<state_dir>`:

| File | Owner | Role |
|---|---|---|
| `slots.json` | `cai-s` | Active slot reservations (`LedgerFile`, `Ledger::data_path` in `src/lib.rs`). Written atomically via `.slots.json.tmp.<pid>.<unix_secs>.<seq>` (Unix mode `0o600`, `sync_all()`, then `rename`). |
| `observe-cache.json` | `cai-o` | Cached pool observations and active offer exhaustions (`CACHE_SCHEMA_VERSION = 2` in `cai-o`). `cai-s` reads it under `state.lock` for admission and read-only snapshots, sets `cache.schema_version = cai_o::CACHE_SCHEMA_VERSION` on every cache write, and persists it via `StateLock::save_cache`. |
| `state.lock` | `cai-o` (shared) | Single exclusive OS file lock (`cai_o::StateLock`, `STATE_LOCK_FILE = "state.lock"`) guarding both `observe-cache.json` and `slots.json`. |
| `locks/settle-<fnv1a64_hex(pool)>.lock` | `cai-o` (shared) | Per-pool settlement locks acquired by `cai_o::observe_with_hooks` (invoked by `settle_refresh`) in canonical sorted pool order strictly before `state.lock`. Serializes concurrent live settlements on the same pool while leaving `state.lock` free during observer I/O. |

### State directory resolution

`default_state_dir` (`src/lib.rs`) resolves `<state_dir>` in order:

1. `--state-dir <PATH>` (`override_dir`).
2. `$XDG_STATE_HOME/cai` (when `XDG_STATE_HOME` is set and non-empty after trimming).
3. `$HOME/.local/state/cai` (when `HOME` is set and non-empty after trimming).
4. `.cai-state` (relative fallback when neither environment variable is set and non-empty).

Read-only queries (`snapshot_readonly`, `pool_reservation_state`, `active_reserved`, `preview_take`) acquire the lock via `StateLock::acquire_if_dir_exists` and never create `<state_dir>` or mutate disk.

## `slots.json` top-level object

Written by `LedgerFile` (`src/lib.rs`):

| Field | Type | Default | Description |
|---|---|---|---|
| `next_seq` | integer (`u64`) | `0` (`#[serde(default)]`) | Monotonic counter incremented with `saturating_add(1)` on every granted reservation and embedded in generated reservation IDs. |
| `reservations` | array of `Reservation` | `[]` (`#[serde(default)]`) | Active reservations. |

A missing or whitespace-empty `slots.json` loads as `{"next_seq": 0, "reservations": []}`. Malformed JSON returns an error.

## `Reservation`

Every element of `reservations` matches `pub struct Reservation` (`src/lib.rs`):

| Field | Type | Omission rule | Description |
|---|---|---|---|
| `id` | string | Always present | Generated as `s-<granted_at>-<next_seq>-<32_hex_chars>` (16 random bytes from `/dev/urandom`). |
| `pool` | string | Always present | Declared quota pool identifier. |
| `units` | number (`f64`) | Always present | Positive finite units reserved on `pool`. |
| `holder` | string | Always present | Caller-supplied non-empty holder label (informational and used by `release_by_holder`; never used for lane uniqueness). |
| `pid` | integer (`u32`) | Always present | OS PID of the owning process (must be `> 0` and alive at grant time; CLI `cais slot take` defaults to the parent PID via `HolderProcess::parent`). |
| `proc_start_time` | integer (`u64`) | Always present | OS process start time from field 22 of `/proc/<pid>/stat`, paired with `pid` to defeat PID reuse. |
| `harness_pgid` | integer (`u32`) | Omitted when `None` (`skip_serializing_if = "Option::is_none"`) | Optional process group ID (`1 < pgid <= i32::MAX`) attached via `attach_harness_pgid`. |
| `acquired_at` | integer (`u64`) | Always present | Unix epoch seconds at grant time (`granted_at`, read under `state.lock`). |
| `offer_key` | string | Omitted when empty (`skip_serializing_if = "String::is_empty"`) | Declared offer key (`account/model/access`) whose parallel lane this reservation holds; empty for pool-only takes (`TakeRequest::pool_only`). |
| `lane_index` | integer (`u32`) | Omitted when `None` (`skip_serializing_if = "Option::is_none"`) | 0-based lane index within the offer's declared lane count (lowest unused index among live reservations for `offer_key`; `None` when `lanes == 0`). |
| `order_id` | string | Omitted when empty (`skip_serializing_if = "String::is_empty"`) | Order identifier this attempt belongs to; part of reservation/lane identity. |
| `attempt` | integer (`u32`) | Omitted when `None` (`skip_serializing_if = "Option::is_none"`) | Attempt number within the order (`Some(req.attempt)` when `req.attempt > 0`, `None` when `0`); part of reservation/lane identity. |

### Identity rules

- **Per-reservation identity:** `id` identifies a single reservation for `release_by_id`, `attach_harness_pgid`, and `settle_*`.
- **Offer lane identity:** `LaneIdentity` is `(order_id, attempt, pid, proc_start_time)`. Used by `is_offer_lanes_busy`, `offer_lane_count`, `LedgerSnapshot::offer_lane_count`, `LedgerSnapshot::is_offer_busy`, `take_many`, and `preview_take`. A multi-pool `take_many` attempt shares one lane identity across its pools and counts as a single lane; `holder` is never used to deduplicate lanes.
- **`(pool, holder)` matching:** Used only by `release_by_holder`, which reaps dead matching reservations and refuses with an error if any matching reservation is still alive.

## Liveness and reaping

- **`is_process_alive`:** Parses `/proc/<pid>/stat` (anchored on the last `')'`, reading state field 3 and `starttime` field 22). Alive iff `pid != 0`, state is not `'Z'`, `'X'`, or `'x'`, and `start_time == proc_start_time`. Missing process (`NotFound` / `ESRCH`) returns `false`; permission or other I/O errors fail closed (`true`) so another user's live process is never wrongly reaped.
- **`is_pgid_alive`:** On Unix, calls `kill(-pgid, 0)` when `1 < pgid <= i32::MAX`; returns `true` on `0` or any error other than `ESRCH` (fails closed on `EPERM`). Returns `false` for `pgid <= 1`, `pgid > i32::MAX`, or on non-Unix platforms.
- **`is_reservation_alive`:** Returns `is_process_alive(res.process()) || res.harness_pgid.is_some_and(is_pgid_alive)`.
- **No time-based expiry:** Reservations never expire by wall-clock time while either the holder process or any process in `harness_pgid` lives (`acquired_at` is metadata, not a TTL).
- **Dead-holder reaping:** Mutating ledger calls (`take`, `take_with_clock`, `take_many`, `take_many_with_clock`, `observe_all`, `settle_refresh`, `publish_observations`, `settle_observations`, `settle_unknown`, `release_by_id`, `release_by_holder`, `list`) reap dead reservations under `state.lock`. Because a dead reservation was never settled, reaping marks every affected pool unknown in `observe-cache.json` (`status = error`, `error.kind = observer_refresh_failed`, incremented per-pool `seq`, `schema_version = 2`), writes `observe-cache.json` atomically, and only then removes the dead reservations and writes `slots.json`. If writing `observe-cache.json` fails, `slots.json` is left untouched and the error propagates.
- **Read-only queries:** Never reap dead holders. `PoolReservationState::has_dead_holder` surfaces unsettled dead holders, and `preview_take` refuses metered takes on pools with dead holders with `SlotError::UnknownCapacity`.

## Admission and settlement atomicity

### Admission

`take`, `take_with_clock`, `take_many`, and `take_many_with_clock` execute wholly under `state.lock`:

1. Reap dead holders (marking affected pools unknown in `observe-cache.json` first).
2. Check offer lane capacity via `is_offer_lanes_busy`.
3. Read the newest balance directly from `observe-cache.json` (never from a pre-lock parameter). Metered pools fail closed if missing, non-`ok`, older than `max_age_secs`, or lacking `binding_left`; `unmetered` pools use declared `capacity`.
4. Check `available > 0.0` and `available - reserved - units >= protected_reserve - 1e-9` (counting active reservations plus same-batch pending units).
5. Check active `exhausted_offers` and any declared meter floors (`left > min_percent`).
6. Append all reservations and persist `slots.json` atomically (all-or-nothing across `take_many`).

### Settlement atomicity invariant

Every settlement (including explicit release and dead-holder reaping) executes under `state.lock` in strict order:

1. Publish refreshed observations OR mark consumed/released/reaped pool(s) unknown in `observe-cache.json` (incrementing per-pool `seq` and setting `schema_version = 2`), and durably replace `observe-cache.json`.
2. Only after `observe-cache.json` succeeds on disk, remove the reservation(s) from `slots.json` and replace `slots.json` atomically.
3. If step 1 fails, `slots.json` is untouched — the reservation stays active and the error is returned.

### Library caller lifecycle

`cai-s` does not provide a `Drop`-based guard struct. Library callers hold the returned `Reservation` IDs (calling `attach_harness_pgid` if spawning a harness process group) and settle on every normal or error exit path via `settle_refresh`, `settle_observations`, `settle_unknown`, or `release_by_id`. On an abrupt crash without settlement, the reservation remains active until both holder process and `harness_pgid` exit, after which the next mutating ledger call reaps it and marks its pool(s) unknown.

### Public `Ledger` surface

| Method | Role |
|---|---|
| `take`, `take_with_clock`, `take_many`, `take_many_with_clock` | Atomic admission under `state.lock` (single-pool or all-or-nothing multi-pool). |
| `attach_harness_pgid` | Record a spawned harness process group (`1 < pgid <= i32::MAX`) on reservation IDs under `state.lock`. |
| `observe_all` | Observe targets via `cai_o::observe_with_hooks`, reaping dead holders first. |
| `settle_refresh` | Run live observers outside `state.lock` while reservations stay active, serialized per consumed pool by `locks/settle-*.lock`; retry up to 4 times on concurrent `seq` conflict before falling back to `mark_unknown`; write `observe-cache.json`; release `reservation_ids` only if the cache write succeeded. |
| `mark_offer_exhausted` | Mark an `offer_key` exhausted in `observe-cache.json` under `state.lock`, pruning expired exhaustions. |
| `publish_observations` | Reap dead holders and publish caller-supplied observations to `observe-cache.json` under `state.lock`. |
| `settle_observations` | Reap dead holders, publish caller-supplied observations (marking missing `consumed_pools` unknown), write `observe-cache.json`, then release `reservation_ids`. |
| `settle_unknown` | Reap dead holders, mark `consumed_pools` unknown in `observe-cache.json`, write it, then release `reservation_ids`. |
| `preview_take` | Read-only dry-run check of whether a take would succeed (never creates `<state_dir>`, never reaps, never mutates disk). |
| `snapshot_readonly` | Read-only snapshot of `reservations` and `exhausted_offers` under one `state.lock` acquisition (never creates `<state_dir>` or mutates disk). |
| `pool_reservation_state` | Read-only `PoolReservationState` for one pool (delegates to `snapshot_readonly`). |
| `active_reserved` | Read-only sum of live reserved units for one pool (delegates to `pool_reservation_state`). |
| `release_by_id` | Explicit settlement releasing one reservation by `id`: marks the released pool (plus any reaped dead-holder pools) unknown in `observe-cache.json` first, then updates `slots.json`. |
| `release_by_holder` | Reaps dead reservations for `(pool, holder)` (marking their pools unknown first) and returns an error if any matching reservation is still alive. |
| `list` | Reaps dead holders (marking their pools unknown first) and returns remaining live reservations, optionally filtered by `pool`. |

## Versioning and compatibility

- `slots.json` has **no `schema_version` field** today (verified in `LedgerFile`, `load_file`, and `save_file_atomic` in `src/lib.rs`). Neither `LedgerFile` nor `Reservation` uses `#[serde(deny_unknown_fields)]`.
- Any breaking format change (renaming or removing fields, or changing field types) requires introducing a version field first.
- Compatibility with any external readers outside `cai-s` that parse `slots.json` directly is **not verified** here (only `cai-s` and its pinned `cai-o` dependency were inspected).
- `observe-cache.json` carries `schema_version` owned by `cai-o` (currently `CACHE_SCHEMA_VERSION = 2`). On load, versions `< 2` are discarded and never migrated; versions `> 2` or missing `schema_version` fail closed. `cai-s` sets `schema_version = CACHE_SCHEMA_VERSION` on every cache write.
