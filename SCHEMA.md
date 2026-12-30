# `cais` State Files and `slots.json` Schema

This document describes the on-disk reservation ledger format (`<state_dir>/slots.json`), its shared-lock relationship with `caio`'s observation cache (`<state_dir>/observe-cache.json`), and when a slot ends, as implemented by `cais` (`src/lib.rs`).

One exclusive OS file lock on `<state_dir>/state.lock` guards both `observe-cache.json` and `slots.json`, preventing double-spend across threads and OS processes.

## Files and state directory

All state files live under `<state_dir>`:

| File | Owner | Role |
|---|---|---|
| `slots.json` | `cais` | Slots, and what ended since the last reading of its pool (`LedgerFile`, `Ledger::data_path` in `src/lib.rs`). Written atomically via `.slots.json.tmp.<pid>.<unix_secs>.<seq>` (Unix mode `0o600`, `sync_all()`, then `rename`). |
| `observe-cache.json` | `caio` | Cached pool observations and active offer exhaustions (`CACHE_SCHEMA_VERSION = 2` in `caio`). `cais` reads it under `state.lock` for admission and read-only snapshots, sets `cache.schema_version = caio::CACHE_SCHEMA_VERSION` on every cache write, and persists it via `StateLock::save_cache`. |
| `state.lock` | `caio` (shared) | Single exclusive OS file lock (`caio::StateLock`, `STATE_LOCK_FILE = "state.lock"`) guarding both `observe-cache.json` and `slots.json`. |

### State directory resolution

`default_state_dir` (`src/lib.rs`) resolves `<state_dir>` in order:

1. `--state-dir <PATH>` (`override_dir`).
2. `$XDG_STATE_HOME/cai` (when `XDG_STATE_HOME` is set and non-empty after trimming).
3. `$HOME/.local/state/cai` (when `HOME` is set and non-empty after trimming).
4. `.cai-state` (relative fallback when neither environment variable is set and non-empty).

Read-only queries (`snapshot_readonly`, `pool_reservation_state`, `active_reserved`) acquire the lock via `StateLock::acquire_if_dir_exists` and never create `<state_dir>` or mutate disk.

## `slots.json` top-level object

Written by `LedgerFile` (`src/lib.rs`):

| Field | Type | Default | Description |
|---|---|---|---|
| `next_seq` | integer (`u64`) | `0` (`#[serde(default)]`) | Monotonic counter incremented with `saturating_add(1)` on every granted reservation and embedded in generated reservation IDs. |
| `reservations` | array of `Reservation` | `[]` (`#[serde(default)]`) | Slots that are held, and those that ended since the last reading of their pool. |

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
| `lane_index` | integer (`u32`) | Omitted when `None` (`skip_serializing_if = "Option::is_none"`) | 0-based lane index within the offer's declared lane count (lowest unused index among the slots held on `offer_key`; `None` when `lanes == 0`). |
| `order_id` | string | Omitted when empty (`skip_serializing_if = "String::is_empty"`) | Order identifier this attempt belongs to; part of reservation/lane identity. |
| `attempt` | integer (`u32`) | Omitted when `None` (`skip_serializing_if = "Option::is_none"`) | Attempt number within the order (`Some(req.attempt)` when `req.attempt > 0`, `None` when `0`); part of reservation/lane identity. |
| `unmetered` | boolean | Omitted when `false` | The pool was declared without a limit: nothing of the slot stays once it ended. |
| `ended_at` | integer (`u64`) | Omitted while the slot is held | Unix epoch seconds when what it was taken for ended, or when somebody first saw that its holder is gone. |

### Identity rules

- **Per-reservation identity:** `id` identifies a single reservation for `end`, `give_back`, `release_by_id` and `attach_harness_pgid`.
- **Offer lane identity:** `LaneIdentity` is `(order_id, attempt, pid, proc_start_time, lane_index)`. A multi-pool `take_many` attempt shares one lane identity across its pools and counts as a single lane; `holder` is never used to deduplicate lanes.
- **`(pool, holder)` matching:** Used only by `release_by_holder`, which refuses with an error if any matching slot is still held by a live process.

## What is left of a pool

Its last reading, less the `units` of every reservation of that pool in `slots.json`:

- **Held:** `ended_at` is absent. The slot also holds a lane of its offer.
- **Ended:** `ended_at` is there. It holds no lane and is not listed, but its units stay off the pool, because the last reading may not know what it drew. It is forgotten as soon as the pool has a reading with `observed_epoch > ended_at` (a reading is dated when the plan was asked; the same second counts as before), or at once where the pool is `unmetered`.

A reading in `observe-cache.json` serves for the `max_age_secs` its reader accepts, or until what ended since might have used up a tenth of what was free beyond the reserve, or until one of its windows began anew; then `observe_all` asks the plan. A look that failed serves for a minute.

## When a slot ends

- **Its holder says so:** `end`. With `limit_reached` the provider said that nothing is left: the reading of the pool becomes void in `observe-cache.json` (`status = error`, `error.kind = observer_refresh_failed`, incremented per-pool `seq`) and only then `slots.json` is written. If the first write fails, `slots.json` is untouched, the slot stays held and the error is returned.
- **Nobody holds it any more:** neither the holder process nor any process in `harness_pgid` lives. The first call that loads the ledger to write (`take`, `take_many`, `observe_all`, `release_by_holder`, `list`) keeps the time it noticed as `ended_at`; read-only queries reckon with it and write nothing.
- **It never began:** `give_back` removes it, and nothing of it stays.
- **Never by time:** `acquired_at` is metadata.

Whether a process lives:

- **`is_process_alive`:** Parses `/proc/<pid>/stat` (anchored on the last `')'`, reading state field 3 and `starttime` field 22). Alive iff `pid != 0`, state is not `'Z'`, `'X'`, or `'x'`, and `start_time == proc_start_time`. Missing process (`NotFound` / `ESRCH`) returns `false`; permission or other I/O errors fail closed (`true`) so another user's live process never loses its slot.
- **`is_pgid_alive`:** Delegates to `caih::group_runs(pgid)`. Ended processes that have not been collected do not count as running; when liveness cannot be determined, it fails closed (`true`).
- **`is_reservation_alive`:** Returns `is_process_alive(res.process()) || res.harness_pgid.is_some_and(is_pgid_alive)`.

## Admission

`take`, `take_with_clock`, `take_many`, and `take_many_with_clock` execute wholly under `state.lock`:

1. Bring the ledger up to now, as above.
2. Check that a lane of the offer is free.
3. Read the newest balance directly from `observe-cache.json` (never from a pre-lock parameter). Metered pools fail closed if missing, non-`ok`, older than `max_age_secs`, or lacking `binding_left`; `unmetered` pools use declared `capacity`.
4. Check `available > 0.0` and `available - reserved - units >= protected_reserve - 1e-9` (`reserved` is what is held and what ended since, plus same-batch pending units).
5. Check active `exhausted_offers` and any declared meter floors (`left > min_percent`).
6. Append all reservations and persist `slots.json` atomically (all-or-nothing across `take_many`).

### Library caller lifecycle

`cais` does not provide a `Drop`-based guard struct. Library callers hold the returned `Reservation` IDs (calling `attach_harness_pgid` if spawning a harness process group) and call `end` on every normal or error exit path, or `give_back` where nothing began.

### Public `Ledger` surface

| Method | Role |
|---|---|
| `take`, `take_with_clock`, `take_many`, `take_many_with_clock` | Atomic admission under `state.lock` (single-pool or all-or-nothing multi-pool). |
| `attach_harness_pgid` | Record a spawned harness process group (`1 < pgid <= i32::MAX`) on reservation IDs under `state.lock`. |
| `end` | What the slots were taken for has ended; `limit_reached` makes the readings of their pools void first. |
| `give_back` | What the slots were taken for never began. |
| `observe_all` | Observe targets via `caio::observe`, asking only plans whose last reading no longer tells what is left. |
| `mark_offer_exhausted` | Mark an `offer_key` exhausted in `observe-cache.json` under `state.lock`, pruning expired exhaustions. |
| `publish_observations` | Publish caller-supplied observations to `observe-cache.json` under `state.lock`. |
| `snapshot_readonly` | Read-only snapshot of `reservations` and `exhausted_offers` under one `state.lock` acquisition (never creates `<state_dir>` or mutates disk). |
| `pool_reservation_state`, `active_reserved` | Read-only: the units off one pool, and its lanes in use. |
| `release_by_id` | `end` for one slot by its `id`; `false` if no such slot is held. |
| `release_by_holder` | The slots of `(pool, holder)` whose holder is gone; an error if one of them is still alive. |
| `list` | The slots that are held, optionally filtered by `pool`. |

## Versioning and compatibility

- `slots.json` has **no `schema_version` field** today (verified in `LedgerFile`, `load_file`, and `save_file_atomic` in `src/lib.rs`). Neither `LedgerFile` nor `Reservation` uses `#[serde(deny_unknown_fields)]`.
- Any breaking format change (renaming or removing fields, or changing field types) requires introducing a version field first.
- Compatibility with any external readers outside `cais` that parse `slots.json` directly is **not verified** here (only `cais` and its pinned `caio` dependency were inspected).
- `observe-cache.json` carries `schema_version` owned by `caio` (currently `CACHE_SCHEMA_VERSION = 2`). On load, versions `< 2` are discarded and never migrated; versions `> 2` or missing `schema_version` fail closed. `cais` sets `schema_version = CACHE_SCHEMA_VERSION` on every cache write.
