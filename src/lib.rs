//! `cais`: atomic reservation ledger and observation settlement under one shared state lock.
//!
//! Guarantees no double-spend across threads or OS processes via ONE exclusive OS file lock on
//! `<state_dir>/state.lock` guarding BOTH `observe-cache.json` and `slots.json`:
//! - `take` / `take_many` do everything under `state.lock`: reap dead holders, read the newest
//!   balance directly from `observe-cache.json` (never from a pre-lock parameter), check its age,
//!   subtract active reservations, check the declared reserve, and grant.
//! - Reservations never expire by time while their holder process or recorded harness process
//!   group lives; each records the holder's `pid`, OS process `proc_start_time`, and optional
//!   `harness_pgid`, and is reaped only when neither the holder nor any process of that group
//!   lives, or released explicitly.
//! - Settlement (including explicit release) is one step under `state.lock`: publish the refreshed
//!   balance OR mark the consumed/released pool(s) unknown, and ONLY THEN release the
//!   reservation(s). If neither can be written, the reservation stays and an error is returned.
//!   Reaping an unsettled dead holder marks its pools unknown until the next successful observation.

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::fs::{self, File};
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, bail};
use caio::{
    CacheFile, ObservationSnapshot, ObservationStatus, PoolObservation, PoolTarget, StateLock,
    binding_left, cached_pool_from_observation,
};
use serde::{Deserialize, Serialize};

const EPS: f64 = 1e-9;

static TMP_SEQ: AtomicU64 = AtomicU64::new(0);

/// Resolve the default state directory (`--state-dir` -> `$XDG_STATE_HOME/cai` ->
/// `$HOME/.local/state/cai`).
pub fn default_state_dir(override_dir: Option<&Path>) -> PathBuf {
    if let Some(p) = override_dir {
        return p.to_path_buf();
    }
    if let Ok(xdg) = std::env::var("XDG_STATE_HOME")
        && !xdg.trim().is_empty()
    {
        return PathBuf::from(xdg).join("cai");
    }
    if let Ok(home) = std::env::var("HOME")
        && !home.trim().is_empty()
    {
        return PathBuf::from(home).join(".local/state/cai");
    }
    PathBuf::from(".cai-state")
}

/// Current Unix epoch seconds.
pub fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

/// Identity of the OS process owning a reservation (immune to PID reuse via `start_time`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct HolderProcess {
    pub pid: u32,
    pub start_time: u64,
}

#[derive(Debug, Clone, Copy)]
struct ProcStat {
    state: char,
    ppid: u32,
    start_time: u64,
}

fn parse_proc_stat(raw: &str) -> Option<ProcStat> {
    // Field 2 `(comm)` can contain spaces and parentheses; anchor on the LAST `')'`.
    let rparen = raw.rfind(')')?;
    let after = raw.get(rparen + 2..)?;
    let mut fields = after.split_ascii_whitespace();
    let state = fields.next()?.chars().next()?;
    let ppid: u32 = fields.next()?.parse().ok()?;
    // Field 22 (starttime) is 17 fields after field 4 (ppid).
    let start_time: u64 = fields.nth(17)?.parse().ok()?;
    Some(ProcStat {
        state,
        ppid,
        start_time,
    })
}

fn read_proc_stat(pid: u32) -> io::Result<ProcStat> {
    // The process name in it may be cut inside a letter, so it need not be valid UTF-8.
    let raw = fs::read(format!("/proc/{pid}/stat"))?;
    let text = String::from_utf8_lossy(&raw);
    parse_proc_stat(&text).ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("unparsable /proc/{pid}/stat"),
        )
    })
}

fn is_live_state(state: char) -> bool {
    !matches!(state, 'Z' | 'X' | 'x')
}

impl HolderProcess {
    /// Identity of the current process (`std::process::id()`).
    pub fn current() -> Result<Self> {
        Self::for_pid(std::process::id())
    }

    /// Identity of a specific live OS PID. Errors if the process does not exist or is a zombie.
    pub fn for_pid(pid: u32) -> Result<Self> {
        if pid == 0 {
            bail!("invalid holder pid 0");
        }
        let stat = read_proc_stat(pid)
            .with_context(|| format!("holder pid {pid} is not alive or unreadable"))?;
        if !is_live_state(stat.state) {
            bail!("holder pid {pid} is not alive (state={})", stat.state);
        }
        Ok(Self {
            pid,
            start_time: stat.start_time,
        })
    }

    /// Identity of the parent OS process (default holder for CLI `cai slot take`).
    pub fn parent() -> Result<Self> {
        let my_stat =
            read_proc_stat(std::process::id()).context("cannot inspect /proc/self/stat")?;
        Self::for_pid(my_stat.ppid)
    }
}

/// Returns `true` iff `proc` is still the same live OS process (not gone, not zombie, and matching
/// `start_time`). Fails closed (`true`) on permission errors so another user's live process is
/// never wrongly reaped.
pub fn is_process_alive(proc: HolderProcess) -> bool {
    if proc.pid == 0 {
        return false;
    }
    match read_proc_stat(proc.pid) {
        Ok(stat) => is_live_state(stat.state) && stat.start_time == proc.start_time,
        Err(err) if err.kind() == io::ErrorKind::NotFound || err.raw_os_error() == Some(3) => false,
        Err(_) => true,
    }
}

/// Returns `true` iff a process of process group `pgid` still runs, by the check of the
/// harness crate that starts such groups ([`caih::group_runs`]): ended processes that nobody
/// collected do not count, and where it cannot tell the group runs.
pub fn is_pgid_alive(pgid: u32) -> bool {
    caih::group_runs(pgid)
}

/// Returns `true` iff either the holder process OR any process in the recorded harness process
/// group is still alive.
pub fn is_reservation_alive(res: &Reservation) -> bool {
    if is_process_alive(res.process()) {
        return true;
    }
    res.harness_pgid.is_some_and(is_pgid_alive)
}

/// One active reservation stored in `slots.json`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Reservation {
    pub id: String,
    pub pool: String,
    pub units: f64,
    pub holder: String,
    pub pid: u32,
    pub proc_start_time: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub harness_pgid: Option<u32>,
    pub acquired_at: u64,
    /// Declared offer key (`account/model/access`) whose parallel lane this reservation holds.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub offer_key: String,
    /// 0-based lane index within the offer's declared lane count.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lane_index: Option<u32>,
    /// Order this attempt belongs to (stored with the reservation; part of its identity).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub order_id: String,
    /// Attempt number within the order (part of the reservation's identity).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attempt: Option<u32>,
}

impl Reservation {
    pub fn process(&self) -> HolderProcess {
        HolderProcess {
            pid: self.pid,
            start_time: self.proc_start_time,
        }
    }
}

/// Minimum remaining percent required on a specific meter for a reservation to be granted.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct PoolFloor {
    pub meter: caio::MeterKind,
    pub min_percent: f64,
}

/// Parameters for taking (or previewing) a slot reservation.
///
/// The pool's balance and observation time are NEVER passed by the caller: `take` always reads
/// the newest cached observation from `observe-cache.json` under `state.lock`.
#[derive(Debug, Clone)]
pub struct TakeRequest {
    pub pool: String,
    pub units: f64,
    pub holder: String,
    /// Declared full capacity from `a/` (used ONLY when `unmetered` is true).
    pub capacity: f64,
    /// Declared protected reserve from `a/` that reservations must never dip below.
    pub protected_reserve: f64,
    /// Declared maximum allowed observation age in seconds from `a/` (for metered pools).
    pub max_age_secs: u64,
    /// True ONLY when declared `unmetered = true` in `a/`.
    pub unmetered: bool,
    /// OS process identity owning this reservation.
    pub process: HolderProcess,
    /// Declared offer key whose lanes this reservation counts against; empty keeps legacy
    /// pool-only admission (no lane limit).
    pub offer_key: String,
    /// Declared number of parallel lanes for `offer_key`; `0` means no lane limit.
    pub lanes: u32,
    /// Order id this attempt belongs to; recorded on the reservation for traceability.
    pub order_id: String,
    /// Attempt number within the order; recorded on the reservation (part of its identity).
    pub attempt: u32,
    /// Kind-specific meter floors that must be strictly exceeded (`left > min_percent`).
    pub floors: Vec<PoolFloor>,
}

impl TakeRequest {
    /// Legacy pool-only request with no lane limit.
    #[allow(clippy::too_many_arguments)]
    pub fn pool_only(
        pool: String,
        units: f64,
        holder: String,
        capacity: f64,
        protected_reserve: f64,
        max_age_secs: u64,
        unmetered: bool,
        process: HolderProcess,
    ) -> Self {
        Self {
            pool,
            units,
            holder,
            capacity,
            protected_reserve,
            max_age_secs,
            unmetered,
            process,
            offer_key: String::new(),
            lanes: 0,
            order_id: String::new(),
            attempt: 0,
            floors: Vec::new(),
        }
    }
}

/// Read-only reservation summary for a single pool.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct PoolReservationState {
    pub active_units: f64,
    pub has_dead_holder: bool,
    pub active_lanes: u32,
}

/// Read-only snapshot of `slots.json` and `observe-cache.json` exhaustions taken under ONE
/// `state.lock` acquisition. Never creates `state_dir`, never reaps dead holders, and never
/// mutates disk. Matching (`cai-m`) reads per-offer lane counts, per-pool reservation states,
/// and active offer exhaustions from one snapshot using the exact same functions as admission.
#[derive(Debug, Clone, Default)]
pub struct LedgerSnapshot {
    reservations: Vec<Reservation>,
    exhausted_offers: HashMap<String, caio::ExhaustedOffer>,
}

impl LedgerSnapshot {
    /// Live lanes currently held on `offer_key`, counted with the SAME function as admission.
    pub fn offer_lane_count(&self, offer_key: &str) -> u32 {
        active_lane_count_slice(&self.reservations, offer_key)
    }

    /// True iff `offer_key` is busy (all declared `lanes` in use), using the SAME predicate as admission.
    pub fn is_offer_busy(&self, offer_key: &str, lanes: u32) -> bool {
        is_offer_lanes_busy(&self.reservations, offer_key, lanes)
    }

    /// Read-only reservation summary for `pool` (active units + unsettled dead-holder flag).
    pub fn pool_state(&self, pool: &str) -> PoolReservationState {
        summarize_pool_reservations_slice(&self.reservations, pool)
    }

    /// Active exhaustion record for `offer_key` at `now`, if not yet expired.
    pub fn offer_exhausted(&self, offer_key: &str, now: u64) -> Option<&caio::ExhaustedOffer> {
        let ex = self.exhausted_offers.get(offer_key)?;
        (now < ex.until_epoch).then_some(ex)
    }
}

/// Non-mutating dry-run view of whether a slot take would succeed.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SlotPlan {
    pub pool: String,
    pub units: f64,
    pub holder: String,
    pub available: f64,
    pub reserved: f64,
    pub protected_reserve: f64,
    pub spendable: f64,
    pub allowed: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

/// Domain errors returned by [`Ledger::take`] and [`Ledger::take_many`].
#[derive(Debug, Clone, PartialEq)]
pub enum SlotError {
    InvalidRequest(String),
    UnknownCapacity {
        pool: String,
        reason: String,
    },
    StaleObservation {
        pool: String,
        observed_at: u64,
        granted_at: u64,
        age_secs: u64,
        max_age_secs: u64,
    },
    BelowProtectedReserve {
        pool: String,
        available: f64,
        reserved: f64,
        requested: f64,
        protected_reserve: f64,
        spendable: f64,
    },
    BusyLanes {
        offer_key: String,
        lanes: u32,
        active: u32,
    },
    OfferExhausted {
        offer_key: String,
        until_epoch: u64,
        reason: caio::ErrorKind,
    },
    BelowFloor {
        pool: String,
        meter: caio::MeterKind,
        left: f64,
        min_percent: f64,
    },
}

impl fmt::Display for SlotError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            SlotError::InvalidRequest(msg) => write!(f, "invalid slot request: {msg}"),
            SlotError::UnknownCapacity { pool, reason } => {
                write!(f, "refused slot on {pool}: capacity unknown ({reason})")
            }
            SlotError::StaleObservation {
                pool,
                age_secs,
                max_age_secs,
                ..
            } => write!(
                f,
                "refused slot on {pool}: reading age {age_secs}s exceeds max_age {max_age_secs}s at grant time"
            ),
            SlotError::BelowProtectedReserve {
                pool,
                available,
                reserved,
                requested,
                protected_reserve,
                spendable,
            } => write!(
                f,
                "refused slot on {pool}: requesting {requested} would cross protected reserve {protected_reserve} (available={available}, reserved={reserved}, spendable={spendable})"
            ),
            SlotError::BusyLanes {
                offer_key,
                lanes,
                active,
            } => write!(
                f,
                "refused slot: offer {offer_key} busy ({active}/{lanes} lanes in use); skipped, never queued"
            ),
            SlotError::OfferExhausted {
                offer_key,
                until_epoch,
                reason,
            } => write!(
                f,
                "refused slot: offer {offer_key} exhausted ({reason}) until {}",
                caio::time::format_rfc3339(*until_epoch)
            ),
            SlotError::BelowFloor {
                pool,
                meter,
                left,
                min_percent,
            } => write!(
                f,
                "refused slot on {pool}: {meter} meter remaining {left}% is not above floor {min_percent}%"
            ),
        }
    }
}

impl std::error::Error for SlotError {}

/// Result of calling [`Ledger::take`].
#[derive(Debug)]
pub enum TakeOutcome {
    Granted(Reservation),
    Refused(SlotError),
}

/// Declared pool parameters for [`take_declared_slot`].
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct DeclaredPool {
    pub capacity: f64,
    pub protected_reserve: f64,
    pub max_age_secs: u64,
    pub unmetered: bool,
}

/// Outcome of [`take_declared_slot`].
#[derive(Debug)]
pub enum DeclaredTakeOutcome {
    Granted(Reservation),
    Refused(String),
}

/// Reserve `units` on a declared pool under `state.lock`, stringifying refusal reasons.
pub fn take_declared_slot(
    ledger: &Ledger,
    pool: &str,
    units: f64,
    holder: &str,
    decl: DeclaredPool,
    process: HolderProcess,
) -> Result<DeclaredTakeOutcome> {
    let req = TakeRequest::pool_only(
        pool.to_owned(),
        units,
        holder.to_owned(),
        decl.capacity,
        decl.protected_reserve,
        decl.max_age_secs,
        decl.unmetered,
        process,
    );
    match ledger.take(&req)? {
        TakeOutcome::Granted(res) => Ok(DeclaredTakeOutcome::Granted(res)),
        TakeOutcome::Refused(err) => Ok(DeclaredTakeOutcome::Refused(err.to_string())),
    }
}

/// Result of calling [`Ledger::take_many`].
#[derive(Debug)]
pub enum TakeManyOutcome {
    Granted(Vec<Reservation>),
    Refused(SlotError),
}

#[derive(Debug, Default, Serialize, Deserialize)]
struct LedgerFile {
    #[serde(default)]
    next_seq: u64,
    #[serde(default)]
    reservations: Vec<Reservation>,
}

/// File-locked reservation ledger and settlement coordinator rooted at `state_dir`.
///
/// Shares `<state_dir>/state.lock` with `caio` so observation cache reads/writes and slot
/// reservations execute under one lock.
#[derive(Debug, Clone)]
pub struct Ledger {
    state_dir: PathBuf,
}

impl Ledger {
    pub fn new(state_dir: PathBuf) -> Self {
        Self { state_dir }
    }

    pub fn state_dir(&self) -> &Path {
        &self.state_dir
    }

    fn data_path(&self) -> PathBuf {
        self.state_dir.join("slots.json")
    }

    /// Reap any reservations whose holder process AND recorded harness process group are both gone.
    ///
    /// Every reaped reservation was never settled, so its pool(s) are marked unknown in `cache`
    /// (incrementing per-pool `seq`) and `observe-cache.json` is written atomically BEFORE the
    /// dead reservations are removed from `slots.json`. If writing `observe-cache.json` fails,
    /// `slots.json` is untouched and the error propagates.
    fn reap_dead_locked(
        &self,
        lock: &StateLock,
        cache: &mut CacheFile,
        slots: &mut LedgerFile,
        now: u64,
    ) -> Result<bool> {
        let mut alive = Vec::with_capacity(slots.reservations.len());
        let mut dead_pools: Vec<String> = Vec::new();
        let mut seen_dead: HashSet<String> = HashSet::new();

        for res in slots.reservations.drain(..) {
            if is_reservation_alive(&res) {
                alive.push(res);
            } else if seen_dead.insert(res.pool.clone()) {
                dead_pools.push(res.pool);
            }
        }

        if dead_pools.is_empty() {
            slots.reservations = alive;
            return Ok(false);
        }

        cache.schema_version = caio::CACHE_SCHEMA_VERSION;
        for pool in &dead_pools {
            cache.mark_unknown(pool, now);
        }
        // Persist unknown markers FIRST; if this fails, leave `slots.json` intact on disk.
        lock.save_cache(cache)?;

        slots.reservations = alive;
        save_file_atomic(&self.data_path(), slots)?;
        Ok(true)
    }

    /// Convenience helper for hooks that already hold `lock` and `cache` but have not loaded `slots`.
    fn reap_dead_with_cache(&self, lock: &StateLock, cache: &mut CacheFile) -> Result<()> {
        if !self.data_path().try_exists()? {
            return Ok(());
        }
        let mut slots = load_file(&self.data_path())?;
        let _ = self.reap_dead_locked(lock, cache, &mut slots, now_secs())?;
        Ok(())
    }

    /// Reap dead holders only when at least one dead reservation exists (avoiding reading
    /// `observe-cache.json` when every active holder is alive).
    fn reap_dead_if_any(&self, lock: &StateLock, slots: &mut LedgerFile, now: u64) -> Result<bool> {
        if slots.reservations.iter().all(is_reservation_alive) {
            return Ok(false);
        }
        let mut cache = lock.load_cache()?;
        self.reap_dead_locked(lock, &mut cache, slots, now)
    }

    /// Attempt to reserve `req.units` on `req.pool`, doing everything under `state.lock`:
    /// reap dead holders, read newest cached balance, check age, subtract active reservations,
    /// check declared reserve, and grant.
    pub fn take(&self, req: &TakeRequest) -> Result<TakeOutcome> {
        self.take_with_clock(req, now_secs)
    }

    /// Deterministic variant of [`Ledger::take`] that reads `clock()` while holding `state.lock`.
    pub fn take_with_clock<C>(&self, req: &TakeRequest, clock: C) -> Result<TakeOutcome>
    where
        C: FnOnce() -> u64,
    {
        match self.take_many_with_clock(std::slice::from_ref(req), clock)? {
            TakeManyOutcome::Granted(mut list) => Ok(TakeOutcome::Granted(list.remove(0))),
            TakeManyOutcome::Refused(err) => Ok(TakeOutcome::Refused(err)),
        }
    }

    /// Atomically reserve slots across multiple pools in one `state.lock` acquisition
    /// (all-or-nothing), reading newest balances from `observe-cache.json` under the lock.
    pub fn take_many(&self, reqs: &[TakeRequest]) -> Result<TakeManyOutcome> {
        self.take_many_with_clock(reqs, now_secs)
    }

    /// Deterministic variant of [`Ledger::take_many`] that reads `clock()` under `state.lock`.
    pub fn take_many_with_clock<C>(&self, reqs: &[TakeRequest], clock: C) -> Result<TakeManyOutcome>
    where
        C: FnOnce() -> u64,
    {
        if reqs.is_empty() {
            return Ok(TakeManyOutcome::Refused(SlotError::InvalidRequest(
                "at least one pool request is required".into(),
            )));
        }
        for req in reqs {
            if let Err(e) = validate_request(req) {
                return Ok(TakeManyOutcome::Refused(e));
            }
        }

        let lock = StateLock::acquire(&self.state_dir)?;
        let mut cache = lock.load_cache()?;
        let mut slots = load_file(&self.data_path())?;
        let granted_at = clock();

        self.reap_dead_locked(&lock, &mut cache, &mut slots, granted_at)?;

        // Lane admission: one attempt holds one lane of its offer across all its pools, and a
        // batch needs one free lane for each attempt in it. Every granted lane gets its own
        // index, so two takes of one process never count as one.
        // Uses the ONE shared counting predicate shared with matching (`cai-m`).
        let mut new_lanes: Vec<(&str, BatchAttempt<'_>, u32)> = Vec::new();
        for req in reqs.iter().filter(|r| r.lanes > 0) {
            let key = req.offer_key.as_str();
            let attempt = batch_attempt(req);
            if new_lanes.iter().any(|(k, a, _)| *k == key && *a == attempt) {
                continue;
            }
            let active = active_lane_count_slice(&slots.reservations, key);
            let pending = new_lanes.iter().filter(|(k, ..)| *k == key).count() as u32;
            if active.saturating_add(pending) >= req.lanes {
                return Ok(TakeManyOutcome::Refused(SlotError::BusyLanes {
                    offer_key: req.offer_key.clone(),
                    lanes: req.lanes,
                    active,
                }));
            }
            let mut idx = 0u32;
            while slots
                .reservations
                .iter()
                .any(|r| r.offer_key == key && r.lane_index == Some(idx))
                || new_lanes.iter().any(|(k, _, i)| *k == key && *i == idx)
            {
                idx += 1;
            }
            new_lanes.push((key, attempt, idx));
        }

        let mut pending_by_pool: HashMap<&str, f64> = HashMap::new();
        for req in reqs {
            let available = match resolve_available_from_cache(req, &cache, granted_at) {
                Ok(v) => v,
                Err(err) => return Ok(TakeManyOutcome::Refused(err)),
            };
            let already_active = active_units(&slots, &req.pool);
            let batch_pending = pending_by_pool
                .get(req.pool.as_str())
                .copied()
                .unwrap_or(0.0);
            let reserved = already_active + batch_pending;
            let spendable = (available - reserved - req.protected_reserve).max(0.0);
            if available <= 0.0 || available - reserved - req.units < req.protected_reserve - EPS {
                return Ok(TakeManyOutcome::Refused(SlotError::BelowProtectedReserve {
                    pool: req.pool.clone(),
                    available,
                    reserved,
                    requested: req.units,
                    protected_reserve: req.protected_reserve,
                    spendable,
                }));
            }
            *pending_by_pool.entry(req.pool.as_str()).or_insert(0.0) += req.units;
        }

        // Enforce per-offer exhaustion (after unknown/stale capacity so fail-closed always wins).
        let mut ex_checked: Vec<&str> = Vec::new();
        for req in reqs {
            if req.offer_key.is_empty() || ex_checked.contains(&req.offer_key.as_str()) {
                continue;
            }
            ex_checked.push(req.offer_key.as_str());
            if let Some(ex) = cache.active_exhaustion(&req.offer_key, granted_at) {
                return Ok(TakeManyOutcome::Refused(SlotError::OfferExhausted {
                    offer_key: req.offer_key.clone(),
                    until_epoch: ex.until_epoch,
                    reason: ex.reason,
                }));
            }
        }

        // Enforce kind-specific meter floors across the metered pools in this request.
        if let Err(err) = check_floors_from_cache(reqs, &cache) {
            return Ok(TakeManyOutcome::Refused(err));
        }

        let mut granted = Vec::with_capacity(reqs.len());
        for req in reqs {
            slots.next_seq = slots.next_seq.saturating_add(1);
            let id = generate_reservation_id(granted_at, slots.next_seq)?;
            let res = Reservation {
                id,
                pool: req.pool.clone(),
                units: req.units,
                holder: req.holder.clone(),
                pid: req.process.pid,
                proc_start_time: req.process.start_time,
                harness_pgid: None,
                acquired_at: granted_at,
                offer_key: req.offer_key.clone(),
                lane_index: new_lanes
                    .iter()
                    .find(|(k, a, _)| *k == req.offer_key && *a == batch_attempt(req))
                    .map(|(.., idx)| *idx),
                order_id: req.order_id.clone(),
                attempt: (req.attempt > 0).then_some(req.attempt),
            };
            slots.reservations.push(res.clone());
            granted.push(res);
        }
        save_file_atomic(&self.data_path(), &slots)?;
        Ok(TakeManyOutcome::Granted(granted))
    }

    /// Record the spawned harness's process group (`pgid`) on every reservation in
    /// `reservation_ids` under `state.lock`, so reaping will not drop the reservation while any
    /// process in that group lives.
    pub fn attach_harness_pgid(&self, reservation_ids: &[String], pgid: u32) -> Result<()> {
        if pgid <= 1 || pgid > i32::MAX as u32 {
            bail!("invalid harness process group {pgid}");
        }
        if reservation_ids.is_empty() {
            return Ok(());
        }
        let lock = StateLock::acquire(&self.state_dir)?;
        let mut slots = load_file(&self.data_path())?;
        let mut updated = 0usize;
        for res in &mut slots.reservations {
            if reservation_ids.iter().any(|id| id == &res.id) {
                res.harness_pgid = Some(pgid);
                updated += 1;
            }
        }
        if updated != reservation_ids.len() {
            bail!(
                "cannot attach harness pgid {pgid}: found {updated} of {} reservations",
                reservation_ids.len()
            );
        }
        save_file_atomic(&self.data_path(), &slots)?;
        drop(lock);
        Ok(())
    }

    /// Observe all `targets` under the shared `state.lock`, reaping dead unsettled holders first
    /// so dead reservations mark pools unknown before cache checks and fresh observations clear them.
    pub fn observe_all(
        &self,
        targets: &[PoolTarget],
        max_age_secs: u64,
        timeout_override: Option<u64>,
        repo_root: Option<&Path>,
    ) -> Result<ObservationSnapshot> {
        caio::observe_with_hooks(
            targets,
            &self.state_dir,
            |_| max_age_secs,
            timeout_override,
            repo_root,
            |lock, cache| self.reap_dead_with_cache(lock, cache),
            |_, _| Ok(()),
            &HashSet::new(),
        )
    }

    /// One-step settlement with live observers: fetches refreshed observations outside `state.lock`
    /// while `reservation_ids` remain active, then under ONE `state.lock` acquisition publishes
    /// the refreshed balances (or marks conflicted/missing consumed pools unknown), writes
    /// `observe-cache.json`, and ONLY IF THAT SUCCEEDED releases `reservation_ids` in `slots.json`.
    /// Returns the snapshot read directly from `observe-cache.json` under the lock after the write.
    pub fn settle_refresh(
        &self,
        targets: &[PoolTarget],
        consumed_pools: &[&str],
        reservation_ids: &[String],
        timeout_override: Option<u64>,
        repo_root: Option<&Path>,
    ) -> Result<ObservationSnapshot> {
        let want: HashSet<String> = consumed_pools.iter().map(|s| (*s).to_owned()).collect();
        caio::observe_with_hooks(
            targets,
            &self.state_dir,
            |t| {
                if want.contains(&t.pool) {
                    0
                } else {
                    t.max_age_secs
                }
            },
            timeout_override,
            repo_root,
            |lock, cache| self.reap_dead_with_cache(lock, cache),
            |_lock, _cache| self.remove_reservations_locked(reservation_ids),
            &want,
        )
    }

    /// Mark `offer_key` exhausted in `observe-cache.json` under `state.lock` until `until_epoch`,
    /// pruning any already-expired exhaustions at `now`.
    pub fn mark_offer_exhausted(
        &self,
        offer_key: &str,
        until_epoch: u64,
        now: u64,
        reason: caio::ErrorKind,
    ) -> Result<()> {
        if offer_key.trim().is_empty() {
            return Ok(());
        }
        let lock = StateLock::acquire(&self.state_dir)?;
        let mut cache = lock.load_cache()?;
        cache.schema_version = caio::CACHE_SCHEMA_VERSION;
        cache.prune_expired_exhaustions(now);
        cache.mark_offer_exhausted(offer_key.to_owned(), until_epoch, now, reason);
        lock.save_cache(&cache)?;
        Ok(())
    }

    /// Publish caller-supplied observations (e.g. deterministic test callbacks) into
    /// `observe-cache.json` under `state.lock`, incrementing per-pool `seq`.
    pub fn publish_observations(&self, observations: &[PoolObservation]) -> Result<()> {
        if observations.is_empty() {
            return Ok(());
        }
        let lock = StateLock::acquire(&self.state_dir)?;
        let mut cache = lock.load_cache()?;
        cache.schema_version = caio::CACHE_SCHEMA_VERSION;
        self.reap_dead_with_cache(&lock, &mut cache)?;
        for obs in observations {
            cache.publish_entry(obs.pool.clone(), cached_pool_from_observation(obs));
        }
        lock.save_cache(&cache)?;
        Ok(())
    }

    /// One-step settlement for caller-supplied observations (used by deterministic test callbacks):
    /// under ONE `state.lock` acquisition, publishes `observations` (marking any missing
    /// `consumed_pools` unknown), writes `observe-cache.json`, and ONLY IF THAT SUCCEEDED releases
    /// `reservation_ids` from `slots.json`.
    pub fn settle_observations(
        &self,
        observations: &[PoolObservation],
        consumed_pools: &[&str],
        reservation_ids: &[String],
    ) -> Result<()> {
        let lock = StateLock::acquire(&self.state_dir)?;
        let mut cache = lock.load_cache()?;
        cache.schema_version = caio::CACHE_SCHEMA_VERSION;
        let mut slots = load_file(&self.data_path())?;
        let now = now_secs();
        self.reap_dead_locked(&lock, &mut cache, &mut slots, now)?;

        let mut published: HashSet<&str> = HashSet::new();
        for obs in observations {
            cache.publish_entry(obs.pool.clone(), cached_pool_from_observation(obs));
            published.insert(obs.pool.as_str());
        }
        for &pool in consumed_pools {
            if !published.contains(pool) {
                cache.mark_unknown(pool, now);
            }
        }
        // Write cache FIRST; if this fails, reservations are NOT released!
        lock.save_cache(&cache)?;

        if !reservation_ids.is_empty() {
            let before = slots.reservations.len();
            slots
                .reservations
                .retain(|r| !reservation_ids.iter().any(|id| id == &r.id));
            if slots.reservations.len() < before {
                save_file_atomic(&self.data_path(), &slots)?;
            }
        }
        Ok(())
    }

    /// One-step unknown settlement: under ONE `state.lock` acquisition, marks every pool in
    /// `consumed_pools` unknown in `observe-cache.json` (incrementing per-pool `seq`), writes
    /// `observe-cache.json`, and ONLY IF THAT SUCCEEDED releases `reservation_ids` in `slots.json`.
    /// If writing `observe-cache.json` fails, `reservation_ids` stay in `slots.json`.
    pub fn settle_unknown(
        &self,
        consumed_pools: &[&str],
        reservation_ids: &[String],
    ) -> Result<()> {
        self.settle_unknown_with_cache_save(consumed_pools, reservation_ids, |lock, cache| {
            lock.save_cache(cache)
        })
    }

    fn settle_unknown_with_cache_save<F>(
        &self,
        consumed_pools: &[&str],
        reservation_ids: &[String],
        save_cache: F,
    ) -> Result<()>
    where
        F: FnOnce(&StateLock, &CacheFile) -> Result<()>,
    {
        let lock = StateLock::acquire(&self.state_dir)?;
        let mut cache = lock.load_cache()?;
        cache.schema_version = caio::CACHE_SCHEMA_VERSION;
        let mut slots = load_file(&self.data_path())?;
        let now = now_secs();
        self.reap_dead_locked(&lock, &mut cache, &mut slots, now)?;

        for &pool in consumed_pools {
            cache.mark_unknown(pool, now);
        }
        // Write cache FIRST; if this fails, reservations stay in `slots.json`.
        save_cache(&lock, &cache)?;

        if !reservation_ids.is_empty() {
            let before = slots.reservations.len();
            slots
                .reservations
                .retain(|r| !reservation_ids.iter().any(|id| id == &r.id));
            if slots.reservations.len() < before {
                save_file_atomic(&self.data_path(), &slots)?;
            }
        }
        Ok(())
    }

    fn remove_reservations_locked(&self, reservation_ids: &[String]) -> Result<()> {
        if reservation_ids.is_empty() || !self.data_path().try_exists()? {
            return Ok(());
        }
        let mut slots = load_file(&self.data_path())?;
        let before = slots.reservations.len();
        slots
            .reservations
            .retain(|r| !reservation_ids.iter().any(|id| id == &r.id));
        if slots.reservations.len() < before {
            save_file_atomic(&self.data_path(), &slots)?;
        }
        Ok(())
    }

    /// Read-only dry-run check of whether a take would succeed right now (never mutates disk).
    pub fn preview_take(&self, req: &TakeRequest) -> Result<SlotPlan> {
        let now = now_secs();
        let (cache, snapshot) = match StateLock::acquire_if_dir_exists(&self.state_dir)? {
            Some(lock) => {
                let cache = lock.load_cache()?;
                let slots = if self.data_path().try_exists()? {
                    load_file(&self.data_path())?
                } else {
                    LedgerFile::default()
                };
                let exhausted_offers = cache.exhausted_offers.clone();
                (
                    cache,
                    LedgerSnapshot {
                        reservations: slots.reservations,
                        exhausted_offers,
                    },
                )
            }
            None => (CacheFile::empty(), LedgerSnapshot::default()),
        };
        let res_state = snapshot.pool_state(&req.pool);
        let reserved = res_state.active_units;
        if let Err(e) = validate_request(req) {
            return Ok(SlotPlan {
                pool: req.pool.clone(),
                units: req.units,
                holder: req.holder.clone(),
                available: 0.0,
                reserved,
                protected_reserve: req.protected_reserve,
                spendable: 0.0,
                allowed: false,
                reason: Some(e.to_string()),
            });
        }
        if !req.unmetered && res_state.has_dead_holder {
            return Ok(SlotPlan {
                pool: req.pool.clone(),
                units: req.units,
                holder: req.holder.clone(),
                available: 0.0,
                reserved,
                protected_reserve: req.protected_reserve,
                spendable: 0.0,
                allowed: false,
                reason: Some(
                    SlotError::UnknownCapacity {
                        pool: req.pool.clone(),
                        reason: "unsettled reservation of dead holder".into(),
                    }
                    .to_string(),
                ),
            });
        }
        let available = match resolve_available_from_cache(req, &cache, now) {
            Ok(v) => v,
            Err(e) => {
                return Ok(SlotPlan {
                    pool: req.pool.clone(),
                    units: req.units,
                    holder: req.holder.clone(),
                    available: 0.0,
                    reserved,
                    protected_reserve: req.protected_reserve,
                    spendable: 0.0,
                    allowed: false,
                    reason: Some(e.to_string()),
                });
            }
        };
        let spendable = (available - reserved - req.protected_reserve).max(0.0);
        if let Some(ex) = snapshot.offer_exhausted(&req.offer_key, now) {
            return Ok(SlotPlan {
                pool: req.pool.clone(),
                units: req.units,
                holder: req.holder.clone(),
                available,
                reserved,
                protected_reserve: req.protected_reserve,
                spendable,
                allowed: false,
                reason: Some(
                    SlotError::OfferExhausted {
                        offer_key: req.offer_key.clone(),
                        until_epoch: ex.until_epoch,
                        reason: ex.reason,
                    }
                    .to_string(),
                ),
            });
        }
        if let Err(err) = check_floors_from_cache(std::slice::from_ref(req), &cache) {
            return Ok(SlotPlan {
                pool: req.pool.clone(),
                units: req.units,
                holder: req.holder.clone(),
                available,
                reserved,
                protected_reserve: req.protected_reserve,
                spendable,
                allowed: false,
                reason: Some(err.to_string()),
            });
        }
        if snapshot.is_offer_busy(&req.offer_key, req.lanes) {
            let active = snapshot.offer_lane_count(&req.offer_key);
            return Ok(SlotPlan {
                pool: req.pool.clone(),
                units: req.units,
                holder: req.holder.clone(),
                available,
                reserved,
                protected_reserve: req.protected_reserve,
                spendable,
                allowed: false,
                reason: Some(
                    SlotError::BusyLanes {
                        offer_key: req.offer_key.clone(),
                        lanes: req.lanes,
                        active,
                    }
                    .to_string(),
                ),
            });
        }
        let allowed =
            available > 0.0 && available - reserved - req.units >= req.protected_reserve - EPS;
        let reason = (!allowed).then(|| {
            SlotError::BelowProtectedReserve {
                pool: req.pool.clone(),
                available,
                reserved,
                requested: req.units,
                protected_reserve: req.protected_reserve,
                spendable,
            }
            .to_string()
        });
        Ok(SlotPlan {
            pool: req.pool.clone(),
            units: req.units,
            holder: req.holder.clone(),
            available,
            reserved,
            protected_reserve: req.protected_reserve,
            spendable,
            allowed,
            reason,
        })
    }

    /// Read-only snapshot of all reservations and active offer exhaustions under ONE `state.lock`
    /// acquisition. Never creates `state_dir`, never reaps dead holders, and never mutates disk.
    pub fn snapshot_readonly(&self) -> Result<LedgerSnapshot> {
        let Some(lock) = StateLock::acquire_if_dir_exists(&self.state_dir)? else {
            return Ok(LedgerSnapshot::default());
        };
        let reservations = if self.data_path().try_exists()? {
            load_file(&self.data_path())?.reservations
        } else {
            Vec::new()
        };
        let exhausted_offers = lock.load_cache()?.exhausted_offers;
        Ok(LedgerSnapshot {
            reservations,
            exhausted_offers,
        })
    }

    /// Read-only reservation state for `pool` (never creates `state_dir` and never mutates disk).
    pub fn pool_reservation_state(&self, pool: &str) -> Result<PoolReservationState> {
        Ok(self.snapshot_readonly()?.pool_state(pool))
    }

    /// Sum of live reserved units for `pool` (read-only; never creates the state directory).
    pub fn active_reserved(&self, pool: &str) -> Result<f64> {
        Ok(self.pool_reservation_state(pool)?.active_units)
    }

    /// Explicitly release a single reservation by its own id under `state.lock`.
    ///
    /// Explicit release IS a settlement: in the same lock step, BEFORE `slots.json` changes, the
    /// released pool (plus any pools of dead holders reaped at the same time) is marked unknown in
    /// `observe-cache.json`. If writing `observe-cache.json` fails, `slots.json` is untouched and
    /// an error is returned.
    pub fn release_by_id(&self, id: &str) -> Result<bool> {
        self.release_by_id_with_cache_save(id, |lock, cache| lock.save_cache(cache))
    }

    fn release_by_id_with_cache_save<F>(&self, id: &str, save_cache: F) -> Result<bool>
    where
        F: FnOnce(&StateLock, &CacheFile) -> Result<()>,
    {
        let lock = StateLock::acquire(&self.state_dir)?;
        let mut slots = load_file(&self.data_path())?;
        let now = now_secs();

        let mut keep = Vec::with_capacity(slots.reservations.len());
        let mut unknown_pools: Vec<String> = Vec::new();
        let mut seen_unknown: HashSet<String> = HashSet::new();
        let mut removed = false;

        for res in slots.reservations.drain(..) {
            let is_target = res.id == id;
            let alive = is_reservation_alive(&res);
            if is_target || !alive {
                if is_target {
                    removed = true;
                }
                if seen_unknown.insert(res.pool.clone()) {
                    unknown_pools.push(res.pool);
                }
            } else {
                keep.push(res);
            }
        }

        if unknown_pools.is_empty() {
            slots.reservations = keep;
            return Ok(false);
        }

        let mut cache = lock.load_cache()?;
        cache.schema_version = caio::CACHE_SCHEMA_VERSION;
        for pool in &unknown_pools {
            cache.mark_unknown(pool, now);
        }
        // Persist unknown markers FIRST; if this fails, leave `slots.json` intact on disk.
        save_cache(&lock, &cache)?;

        slots.reservations = keep;
        save_file_atomic(&self.data_path(), &slots)?;
        Ok(removed)
    }

    /// Release reservations for `(pool, holder)` ONLY when their holder process (and harness
    /// process group) is gone. Refuses with an error if any matching reservation is still alive.
    ///
    /// In the same `state.lock` step, BEFORE `slots.json` changes, every released/reaped pool is
    /// marked unknown in `observe-cache.json`.
    pub fn release_by_holder(&self, pool: &str, holder: &str) -> Result<Vec<String>> {
        let lock = StateLock::acquire(&self.state_dir)?;
        let mut slots = load_file(&self.data_path())?;
        let now = now_secs();

        let mut keep = Vec::with_capacity(slots.reservations.len());
        let mut unknown_pools: Vec<String> = Vec::new();
        let mut seen_unknown: HashSet<String> = HashSet::new();
        let mut removed = Vec::new();
        let mut has_live_match = false;

        for res in slots.reservations.drain(..) {
            let matches = res.pool == pool && res.holder == holder;
            if is_reservation_alive(&res) {
                if matches {
                    has_live_match = true;
                }
                keep.push(res);
            } else {
                if matches {
                    removed.push(res.id);
                }
                if seen_unknown.insert(res.pool.clone()) {
                    unknown_pools.push(res.pool);
                }
            }
        }

        if !unknown_pools.is_empty() {
            let mut cache = lock.load_cache()?;
            cache.schema_version = caio::CACHE_SCHEMA_VERSION;
            for p in &unknown_pools {
                cache.mark_unknown(p, now);
            }
            // Persist unknown markers FIRST; if this fails, leave `slots.json` intact on disk.
            lock.save_cache(&cache)?;

            slots.reservations = keep;
            save_file_atomic(&self.data_path(), &slots)?;
        } else {
            slots.reservations = keep;
        }

        if has_live_match {
            bail!(
                "refused to release live reservation for {pool}/{holder} by pool/holder; use --id with the reservation id"
            );
        }
        Ok(removed)
    }

    /// Reap dead holders (marking their pools unknown first) and return remaining live
    /// reservations (optionally filtered by pool).
    pub fn list(&self, pool: Option<&str>) -> Result<Vec<Reservation>> {
        if !self.data_path().try_exists()? {
            return Ok(Vec::new());
        }
        let lock = StateLock::acquire(&self.state_dir)?;
        let mut slots = load_file(&self.data_path())?;
        self.reap_dead_if_any(&lock, &mut slots, now_secs())?;
        Ok(slots
            .reservations
            .into_iter()
            .filter(|r| pool.is_none_or(|p| r.pool == p))
            .collect())
    }
}

fn resolve_available_from_cache(
    req: &TakeRequest,
    cache: &CacheFile,
    granted_at: u64,
) -> std::result::Result<f64, SlotError> {
    if req.unmetered {
        return Ok(req.capacity);
    }
    let Some(entry) = cache.entries.get(&req.pool) else {
        return Err(SlotError::UnknownCapacity {
            pool: req.pool.clone(),
            reason: "no observation".into(),
        });
    };
    if entry.status != ObservationStatus::Ok {
        let status_label = match entry.status {
            ObservationStatus::Ok => "ok",
            ObservationStatus::NoMeter => "no_meter",
            ObservationStatus::ActivityOnly => "activity_only",
            ObservationStatus::Error => "error",
        };
        let detail = match entry.error {
            Some(err) => format!("{status_label} ({err})"),
            None => status_label.to_owned(),
        };
        return Err(SlotError::UnknownCapacity {
            pool: req.pool.clone(),
            reason: format!("observation status {detail}"),
        });
    }
    let age_secs = granted_at.saturating_sub(entry.observed_epoch);
    if age_secs > req.max_age_secs {
        return Err(SlotError::StaleObservation {
            pool: req.pool.clone(),
            observed_at: entry.observed_epoch,
            granted_at,
            age_secs,
            max_age_secs: req.max_age_secs,
        });
    }
    let Some(left) = binding_left(&entry.windows) else {
        return Err(SlotError::UnknownCapacity {
            pool: req.pool.clone(),
            reason: "missing remaining balance".into(),
        });
    };
    Ok(left)
}

fn check_floors_from_cache(
    reqs: &[TakeRequest],
    cache: &CacheFile,
) -> std::result::Result<(), SlotError> {
    let mut checked: Vec<(caio::MeterKind, u64)> = Vec::new();
    for req in reqs {
        for floor in &req.floors {
            let key = (floor.meter, floor.min_percent.to_bits());
            if checked.contains(&key) {
                continue;
            }
            checked.push(key);
            let mut min_left: Option<(f64, &str)> = None;
            for r in reqs {
                if r.unmetered {
                    continue;
                }
                let Some(entry) = cache.entries.get(&r.pool) else {
                    continue;
                };
                for w in &entry.windows {
                    if w.meter == Some(floor.meter)
                        && let Some(left) = w.left
                        && left.is_finite()
                        && left >= 0.0
                    {
                        match min_left {
                            None => min_left = Some((left, r.pool.as_str())),
                            Some((prev, _)) if left < prev => {
                                min_left = Some((left, r.pool.as_str()))
                            }
                            _ => {}
                        }
                    }
                }
            }
            match min_left {
                None => {
                    return Err(SlotError::UnknownCapacity {
                        pool: req.pool.clone(),
                        reason: format!("missing required {} meter for floor", floor.meter),
                    });
                }
                Some((left, pool)) if left <= floor.min_percent => {
                    return Err(SlotError::BelowFloor {
                        pool: pool.to_owned(),
                        meter: floor.meter,
                        left,
                        min_percent: floor.min_percent,
                    });
                }
                Some(_) => {}
            }
        }
    }
    Ok(())
}

fn validate_request(req: &TakeRequest) -> std::result::Result<(), SlotError> {
    if req.pool.trim().is_empty() {
        return Err(SlotError::InvalidRequest("pool must not be empty".into()));
    }
    if req.holder.trim().is_empty() {
        return Err(SlotError::InvalidRequest("holder must not be empty".into()));
    }
    if !req.units.is_finite() || req.units <= 0.0 {
        return Err(SlotError::InvalidRequest(
            "units must be finite and > 0".into(),
        ));
    }
    if !req.capacity.is_finite() || req.capacity < 0.0 {
        return Err(SlotError::InvalidRequest(
            "capacity must be finite and >= 0".into(),
        ));
    }
    if !req.protected_reserve.is_finite() || req.protected_reserve < 0.0 {
        return Err(SlotError::InvalidRequest(
            "protected_reserve must be finite and >= 0".into(),
        ));
    }
    if !req.unmetered && req.max_age_secs == 0 {
        return Err(SlotError::InvalidRequest(
            "max_age_secs must be > 0 for metered pools".into(),
        ));
    }
    if req.lanes > 0 && req.offer_key.trim().is_empty() {
        return Err(SlotError::InvalidRequest(
            "offer_key must not be empty when lanes > 0".into(),
        ));
    }
    if !is_process_alive(req.process) {
        return Err(SlotError::InvalidRequest(format!(
            "holder process pid {} is not alive",
            req.process.pid
        )));
    }
    Ok(())
}

/// Order id, attempt, holder pid and process start time of one request of a batch.
type BatchAttempt<'a> = (&'a str, u32, u32, u64);

fn batch_attempt(req: &TakeRequest) -> BatchAttempt<'_> {
    (
        &req.order_id,
        req.attempt,
        req.process.pid,
        req.process.start_time,
    )
}

/// Identity of one held lane: order id + attempt + holder pid + process start time + lane
/// index. Lanes are counted per live identity, never by holder string: fifty concurrent
/// `cai run` processes may share `cai-run:a1` but never an identity. The lane index keeps
/// two takes of one process apart, also when it names no order.
#[derive(PartialEq, Eq, Hash)]
struct LaneIdentity {
    order_id: String,
    attempt: Option<u32>,
    pid: u32,
    proc_start_time: u64,
    lane_index: Option<u32>,
}

fn lane_identity(r: &Reservation) -> LaneIdentity {
    LaneIdentity {
        order_id: r.order_id.clone(),
        attempt: r.attempt,
        pid: r.pid,
        proc_start_time: r.proc_start_time,
        lane_index: r.lane_index,
    }
}

/// The ONE lane-counting function, used by admission (`take_many`, under `state.lock`),
/// `preview_take`, and matching (`LedgerSnapshot::offer_lane_count`): distinct live
/// reservation identities holding `offer_key`, across every pool. A multi-pool attempt
/// shares one identity across its pools and therefore counts once.
fn active_lane_count_slice(reservations: &[Reservation], offer_key: &str) -> u32 {
    let mut seen: HashSet<LaneIdentity> = HashSet::new();
    for r in reservations.iter().filter(|r| r.offer_key == offer_key) {
        if is_reservation_alive(r) {
            seen.insert(lane_identity(r));
        }
    }
    seen.len() as u32
}

/// The ONE notion of "busy" shared by admission (`take_many`), `preview_take`, and matching
/// (`LedgerSnapshot::is_offer_busy`): true iff `lanes > 0` and live lane holders >= `lanes`.
pub fn is_offer_lanes_busy(reservations: &[Reservation], offer_key: &str, lanes: u32) -> bool {
    lanes > 0 && active_lane_count_slice(reservations, offer_key) >= lanes
}

/// Live lanes in use by one offer (`account/model/access`). Same counting code as admission:
/// lanes belong to the offer, balances to the pool.
pub fn offer_lane_count(offer_key: &str, reservations: &[Reservation]) -> u32 {
    active_lane_count_slice(reservations, offer_key)
}

fn summarize_pool_reservations_slice(
    reservations: &[Reservation],
    pool: &str,
) -> PoolReservationState {
    let mut active_units = 0.0;
    let mut has_dead_holder = false;
    let mut offers: Vec<&str> = Vec::new();
    for r in reservations.iter().filter(|r| r.pool == pool) {
        if is_reservation_alive(r) {
            active_units += r.units;
            if !r.offer_key.is_empty() && !offers.contains(&r.offer_key.as_str()) {
                offers.push(r.offer_key.as_str());
            }
        } else {
            has_dead_holder = true;
        }
    }
    // Pool-level lane total is the sum of per-offer lanes on this pool (informational only;
    // admission and matching always count per offer via `active_lane_count_slice`).
    let active_lanes = offers
        .iter()
        .map(|key| active_lane_count_slice(reservations, key))
        .sum();
    PoolReservationState {
        active_units,
        has_dead_holder,
        active_lanes,
    }
}

fn generate_reservation_id(granted_at: u64, seq: u64) -> Result<String> {
    let mut bytes = [0u8; 16];
    let mut urandom =
        File::open("/dev/urandom").context("cannot open /dev/urandom for reservation id")?;
    urandom
        .read_exact(&mut bytes)
        .context("cannot read entropy for reservation id")?;
    let mut hex = String::with_capacity(32);
    for b in bytes {
        use std::fmt::Write as _;
        let _ = write!(&mut hex, "{b:02x}");
    }
    Ok(format!("s-{granted_at}-{seq}-{hex}"))
}

fn active_units(file: &LedgerFile, pool: &str) -> f64 {
    file.reservations
        .iter()
        .filter(|r| r.pool == pool)
        .map(|r| r.units)
        .sum()
}

fn load_file(path: &Path) -> Result<LedgerFile> {
    let there = path
        .try_exists()
        .with_context(|| format!("cannot read slot ledger {}", path.display()))?;
    if !there {
        return Ok(LedgerFile::default());
    }
    let text = fs::read_to_string(path)
        .with_context(|| format!("cannot read slot ledger {}", path.display()))?;
    if text.trim().is_empty() {
        return Ok(LedgerFile::default());
    }
    serde_json::from_str(&text).with_context(|| format!("malformed slot ledger {}", path.display()))
}

fn save_file_atomic(path: &Path, data: &LedgerFile) -> Result<()> {
    let dir = path.parent().context("slot ledger path has no parent")?;
    let seq = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
    let tmp = dir.join(format!(
        ".slots.json.tmp.{}.{}.{}",
        std::process::id(),
        now_secs(),
        seq
    ));
    let body = serde_json::to_vec_pretty(data)?;
    {
        #[cfg(unix)]
        let mut f = {
            use std::os::unix::fs::OpenOptionsExt;
            fs::OpenOptions::new()
                .create_new(true)
                .write(true)
                .mode(0o600)
                .open(&tmp)
                .with_context(|| format!("cannot create temp file {}", tmp.display()))?
        };
        #[cfg(not(unix))]
        let mut f = File::create(&tmp)
            .with_context(|| format!("cannot create temp file {}", tmp.display()))?;
        f.write_all(&body)?;
        f.sync_all()?;
    }
    if let Err(err) = fs::rename(&tmp, path) {
        let _ = fs::remove_file(&tmp);
        return Err(err)
            .with_context(|| format!("cannot replace {} with {}", path.display(), tmp.display()));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use caio::{CachedPool, ObserverConfig, ObserverKind, ParsedWindow};
    use std::process::Command;
    use std::sync::{Arc, Barrier, mpsc};
    use std::thread;
    use std::time::Duration;

    fn seed_cache(state_dir: &Path, pool: &str, left: f64, observed_epoch: u64) {
        let lock = StateLock::acquire(state_dir).unwrap();
        let mut cache = lock.load_cache().unwrap();
        cache.publish_entry(
            pool.to_owned(),
            CachedPool {
                seq: 0,
                observed_epoch,
                source: ObserverKind::AgyUsage,
                status: ObservationStatus::Ok,
                windows: vec![ParsedWindow {
                    meter: None,
                    left: Some(left),
                    resets_at_epoch: None,
                }],
                error: None,
            },
        );
        lock.save_cache(&cache).unwrap();
    }

    fn req(pool: &str, units: f64, holder: &str) -> TakeRequest {
        TakeRequest {
            pool: pool.into(),
            units,
            holder: holder.into(),
            capacity: 100.0,
            protected_reserve: 30.0,
            max_age_secs: 900,
            unmetered: false,
            process: HolderProcess::current().unwrap(),
            offer_key: String::new(),
            lanes: 0,
            order_id: String::new(),
            attempt: 0,
            floors: Vec::new(),
        }
    }

    #[test]
    fn enforces_protected_reserve_boundary() {
        let dir = tempfile::tempdir().unwrap();
        seed_cache(dir.path(), "p", 100.0, 100);
        let ledger = Ledger::new(dir.path().to_path_buf());
        let ok = ledger
            .take_with_clock(&req("p", 70.0, "w1"), || 100)
            .unwrap();
        assert!(matches!(ok, TakeOutcome::Granted(_)));
        let refused = ledger
            .take_with_clock(&req("p", 0.1, "w2"), || 100)
            .unwrap();
        assert!(matches!(
            refused,
            TakeOutcome::Refused(SlotError::BelowProtectedReserve { .. })
        ));
    }

    #[test]
    fn release_frees_capacity() {
        let dir = tempfile::tempdir().unwrap();
        seed_cache(dir.path(), "p", 100.0, 100);
        let ledger = Ledger::new(dir.path().to_path_buf());
        let TakeOutcome::Granted(r1) = ledger
            .take_with_clock(&req("p", 40.0, "w1"), || 100)
            .unwrap()
        else {
            panic!("expected grant");
        };
        let TakeOutcome::Granted(_r2) = ledger
            .take_with_clock(&req("p", 30.0, "w2"), || 100)
            .unwrap()
        else {
            panic!("expected grant");
        };
        assert!(matches!(
            ledger
                .take_with_clock(&req("p", 10.0, "w3"), || 100)
                .unwrap(),
            TakeOutcome::Refused(SlotError::BelowProtectedReserve { .. })
        ));
        assert!(ledger.release_by_id(&r1.id).unwrap());
        // Explicit release settles the released pool unknown until refreshed.
        assert!(matches!(
            ledger
                .take_with_clock(&req("p", 40.0, "w3"), || 101)
                .unwrap(),
            TakeOutcome::Refused(SlotError::UnknownCapacity { .. })
        ));
        seed_cache(dir.path(), "p", 100.0, 101);
        let TakeOutcome::Granted(_) = ledger
            .take_with_clock(&req("p", 40.0, "w3"), || 101)
            .unwrap()
        else {
            panic!("expected grant after release + fresh observation");
        };
    }

    #[test]
    fn parallel_takers_never_double_spend() {
        let dir = tempfile::tempdir().unwrap();
        let state = dir.path().to_path_buf();
        seed_cache(&state, "shared", 100.0, 1000);
        let threads = 16;
        let barrier = Arc::new(Barrier::new(threads));
        let handles: Vec<_> = (0..threads)
            .map(|i| {
                let s = state.clone();
                let b = Arc::clone(&barrier);
                thread::spawn(move || {
                    let ledger = Ledger::new(s);
                    b.wait();
                    matches!(
                        ledger
                            .take_with_clock(&req("shared", 10.0, &format!("h{i}")), || 1000)
                            .unwrap(),
                        TakeOutcome::Granted(_)
                    )
                })
            })
            .collect();
        let wins = handles
            .into_iter()
            .map(|h| h.join().unwrap())
            .filter(|&ok| ok)
            .count();
        assert_eq!(wins, 7, "capacity 100, reserve 30, unit 10 -> strictly 7");
        let ledger = Ledger::new(state);
        let reserved = ledger.active_reserved("shared").unwrap();
        assert!((reserved - 70.0).abs() < 1e-9, "reserved={reserved}");
    }

    #[test]
    fn take_many_is_atomic_across_multiple_pools() {
        // Finding 8 regression: reserving multiple pools is all-or-nothing.
        let dir = tempfile::tempdir().unwrap();
        seed_cache(dir.path(), "p1", 100.0, 500);
        seed_cache(dir.path(), "p2", 100.0, 500);
        let ledger = Ledger::new(dir.path().to_path_buf());
        let r1 = req("p1", 10.0, "w");
        let r2 = req("p2", 80.0, "w"); // exceeds spendable 70

        let outcome = ledger
            .take_many_with_clock(&[r1.clone(), r2], || 500)
            .unwrap();
        assert!(matches!(
            outcome,
            TakeManyOutcome::Refused(SlotError::BelowProtectedReserve { .. })
        ));
        assert!(ledger.list(None).unwrap().is_empty());

        let r2_ok = req("p2", 20.0, "w");
        let TakeManyOutcome::Granted(list) =
            ledger.take_many_with_clock(&[r1, r2_ok], || 500).unwrap()
        else {
            panic!("expected atomic grant across both pools");
        };
        assert_eq!(list.len(), 2);
        assert_eq!(list[0].acquired_at, 500);
        assert_eq!(list[1].acquired_at, 500);
        assert_eq!(ledger.active_reserved("p1").unwrap(), 10.0);
        assert_eq!(ledger.active_reserved("p2").unwrap(), 20.0);
    }

    #[test]
    fn preview_take_does_not_mutate_ledger() {
        let dir = tempfile::tempdir().unwrap();
        seed_cache(dir.path(), "p", 100.0, now_secs());
        let ledger = Ledger::new(dir.path().to_path_buf());
        let plan = ledger.preview_take(&req("p", 50.0, "w")).unwrap();
        assert!(plan.allowed);
        assert!((plan.spendable - 70.0).abs() < 1e-9);
        assert!(ledger.list(None).unwrap().is_empty());
    }

    #[test]
    fn invalid_inputs_are_refused() {
        let dir = tempfile::tempdir().unwrap();
        seed_cache(dir.path(), "p", 100.0, 10);
        let ledger = Ledger::new(dir.path().to_path_buf());
        let mut r = req("p", 0.0, "w");
        assert!(matches!(
            ledger.take_with_clock(&r, || 10).unwrap(),
            TakeOutcome::Refused(SlotError::InvalidRequest(_))
        ));
        r.units = 1.0;
        r.holder = " ".into();
        assert!(matches!(
            ledger.take_with_clock(&r, || 10).unwrap(),
            TakeOutcome::Refused(SlotError::InvalidRequest(_))
        ));
    }

    #[test]
    fn stale_reading_at_grant_time_is_refused_inside_lock() {
        // Finding 4 regression: freshness is checked INSIDE state.lock at granted_at so a reading
        // that expires while waiting for the lock is refused atomically.
        let dir = tempfile::tempdir().unwrap();
        let state = dir.path().to_path_buf();
        let observed_at = now_secs().saturating_sub(1); // fresh now (1s <= 2s), stale after 2.2s wait
        seed_cache(&state, "p", 100.0, observed_at);

        let lock = StateLock::acquire(&state).unwrap();
        let state_clone = state.clone();
        let taker = thread::spawn(move || {
            let ledger = Ledger::new(state_clone);
            let mut r = req("p", 10.0, "stale-waiter");
            r.max_age_secs = 2;
            ledger.take(&r).unwrap()
        });

        thread::sleep(Duration::from_millis(2200));
        drop(lock);

        let outcome = taker.join().unwrap();
        assert!(
            matches!(
                outcome,
                TakeOutcome::Refused(SlotError::StaleObservation {
                    max_age_secs: 2,
                    ..
                })
            ),
            "expected StaleObservation refusal, got {outcome:?}"
        );

        // Multi-pool take_many must refuse all-or-nothing when any pool's reading is stale.
        seed_cache(&state, "p1", 100.0, 1000);
        seed_cache(&state, "p2", 100.0, 900); // age 100 > 60 at clock=1000
        let ledger = Ledger::new(state);
        let mut r1 = req("p1", 10.0, "w");
        r1.max_age_secs = 60;
        let mut r2 = req("p2", 10.0, "w");
        r2.max_age_secs = 60;
        let multi = ledger.take_many_with_clock(&[r1, r2], || 1000).unwrap();
        assert!(matches!(
            multi,
            TakeManyOutcome::Refused(SlotError::StaleObservation { ref pool, .. }) if pool == "p2"
        ));
        assert!(ledger.list(None).unwrap().is_empty());
    }

    #[test]
    fn reservation_never_expires_while_holder_lives_and_dead_holder_marks_pool_unknown() {
        // Finding H2 regression:
        // 1. A reservation does NOT expire by time while its holder process lives (even 24h later).
        // 2. When a holder process dies without settling, reaping its reservation marks its pool
        //    unknown in observe-cache.json until the next successful observation.
        // 3. A stale proc_start_time (simulating PID reuse) is treated as dead and reaped.
        let dir = tempfile::tempdir().unwrap();
        let state = dir.path().to_path_buf();
        let ledger = Ledger::new(state.clone());

        // Part 1: Live holder keeps reservation indefinitely (no time-based TTL expiry).
        seed_cache(&state, "live-pool", 26.0, 1000);
        let mut r_live = req("live-pool", 1.0, "long-running-worker");
        r_live.protected_reserve = 25.0;
        let TakeOutcome::Granted(res_live) = ledger.take_with_clock(&r_live, || 1000).unwrap()
        else {
            panic!("expected grant");
        };
        assert_eq!(res_live.pid, std::process::id());

        // Simulate 24 hours elapsing with a fresh observation: live reservation MUST still block!
        let later = 1000 + 86_400;
        seed_cache(&state, "live-pool", 26.0, later);
        let mut r_comp = req("live-pool", 1.0, "competitor");
        r_comp.protected_reserve = 25.0;
        let refused = ledger.take_with_clock(&r_comp, || later).unwrap();
        assert!(
            matches!(
                refused,
                TakeOutcome::Refused(SlotError::BelowProtectedReserve { .. })
            ),
            "live holder's reservation must never expire by time; got {refused:?}"
        );
        assert_eq!(ledger.list(Some("live-pool")).unwrap().len(), 1);
        assert!(ledger.release_by_id(&res_live.id).unwrap());

        // Part 2: Spawn a real child process, grant it a reservation, then kill it unsettled.
        seed_cache(&state, "crash-pool", 80.0, now_secs());
        let mut child = Command::new("sh")
            .args(["-c", "sleep 60"])
            .spawn()
            .expect("spawn child holder");
        let child_proc = HolderProcess::for_pid(child.id()).unwrap();
        let mut r_child = req("crash-pool", 10.0, "crashing-worker");
        r_child.process = child_proc;
        let TakeOutcome::Granted(_) = ledger.take(&r_child).unwrap() else {
            panic!("expected grant for live child");
        };
        assert_eq!(ledger.list(Some("crash-pool")).unwrap().len(), 1);

        // Kill and wait on the child without settling its reservation.
        child.kill().unwrap();
        let _ = child.wait();
        assert!(!is_process_alive(child_proc));

        // Next take MUST reap the dead reservation, mark crash-pool unknown, and REFUSE!
        let after_crash = ledger.take(&req("crash-pool", 1.0, "next-worker")).unwrap();
        assert!(
            matches!(
                after_crash,
                TakeOutcome::Refused(SlotError::UnknownCapacity { ref pool, .. }) if pool == "crash-pool"
            ),
            "dead unsettled holder must make pool unknown until next observation, got {after_crash:?}"
        );
        assert!(ledger.list(Some("crash-pool")).unwrap().is_empty());
        let cached = caio::read_cached_pool(&state, "crash-pool", now_secs())
            .unwrap()
            .expect("unknown marker must be persisted");
        assert_eq!(cached.status, ObservationStatus::Error);
        assert_eq!(cached.left, None);

        // Next successful observation restores crash-pool so subsequent takes succeed again.
        let target = PoolTarget {
            account: "acc".into(),
            vendor: "v".into(),
            pool: "crash-pool".into(),
            unit: "percent".into(),
            capacity: 100.0,
            protected_reserve: 30.0,
            max_age_secs: 900,
            observer: ObserverConfig {
                kind: ObserverKind::AgyUsage,
                provider: None,
                group: Some("G".into()),
                argv: vec![
                    "sh".into(),
                    "-c".into(),
                    "printf 'G\\tW\\t60%%\\t2026-12-27T00:00:00Z\\n'".into(),
                ],
                timeout_secs: 10,
            },
        };
        let snap = ledger.observe_all(&[target], 0, None, None).unwrap();
        assert_eq!(snap.pools[0].left, Some(60.0));
        assert!(matches!(
            ledger.take(&req("crash-pool", 10.0, "recovered")).unwrap(),
            TakeOutcome::Granted(_)
        ));

        // Part 3: PID reuse check — current live PID paired with a mismatched start_time is dead.
        let reused = HolderProcess {
            pid: std::process::id(),
            start_time: HolderProcess::current().unwrap().start_time.wrapping_add(1),
        };
        assert!(!is_process_alive(reused));
    }

    #[test]
    fn paused_second_taker_cannot_spend_obsolete_balance_after_settlement() {
        // Finding H3 regression:
        // 26 units left, 25 protected reserve, two takers of 1 unit each.
        // Taker 2 reads the initial balance (26), pauses BEFORE acquiring state.lock while Taker 1
        // takes 1 unit, settles the cache to 25, and releases its reservation.
        // Taker 2 resumes and tries to take 1 unit -> MUST be refused (exactly 1 grant total).
        let dir = tempfile::tempdir().unwrap();
        let state = dir.path().to_path_buf();
        seed_cache(&state, "p", 26.0, now_secs());

        let (read_tx, read_rx) = mpsc::channel();
        let (resume_tx, resume_rx) = mpsc::channel();

        let state_t2 = state.clone();
        let taker2 = thread::spawn(move || {
            // Taker 2 observes 26.0 BEFORE acquiring the lock.
            let pre_lock = caio::read_cached_pool(&state_t2, "p", now_secs())
                .unwrap()
                .unwrap();
            assert_eq!(pre_lock.left, Some(26.0));
            // Pause between reading and locking!
            read_tx.send(()).unwrap();
            resume_rx.recv().unwrap();

            let ledger = Ledger::new(state_t2);
            let mut r = req("p", 1.0, "taker-2");
            r.protected_reserve = 25.0;
            ledger.take(&r).unwrap()
        });

        // Wait until Taker 2 has read 26.0 and is paused before locking.
        read_rx.recv().unwrap();

        // Taker 1 takes 1 unit, settles balance to 25.0, and releases its reservation in one step.
        let ledger1 = Ledger::new(state.clone());
        let mut r1 = req("p", 1.0, "taker-1");
        r1.protected_reserve = 25.0;
        let t1_outcome = ledger1.take(&r1).unwrap();
        let TakeOutcome::Granted(res1) = t1_outcome else {
            panic!("expected Taker 1 to be granted, got {t1_outcome:?}");
        };
        let settled_obs = PoolObservation {
            account: "acc".into(),
            vendor: "v".into(),
            pool: "p".into(),
            unit: "percent".into(),
            capacity: 100.0,
            protected_reserve: 25.0,
            left: Some(25.0),
            resets_at: None,
            observed_at: caio::time::format_rfc3339(now_secs()),
            age_secs: 0,
            source: "agy-usage".into(),
            status: ObservationStatus::Ok,
            windows: vec![],
            error: None,
        };
        ledger1
            .settle_observations(&[settled_obs], &["p"], &[res1.id])
            .unwrap();
        assert!(ledger1.list(Some("p")).unwrap().is_empty());

        // Resume Taker 2: MUST be refused because state.lock reads the newest balance (25.0).
        resume_tx.send(()).unwrap();
        let t2_outcome = taker2.join().unwrap();
        assert!(
            matches!(
                t2_outcome,
                TakeOutcome::Refused(SlotError::BelowProtectedReserve { available, .. })
                    if (available - 25.0).abs() < 1e-9
            ),
            "paused Taker 2 must see settled balance 25.0 and be refused; got {t2_outcome:?}"
        );
    }

    #[test]
    fn settle_keeps_reservation_when_cache_write_fails() {
        // Finding 7 & H2 regression: if observe-cache.json cannot be written during settlement
        // (neither refreshed balance nor unknown marker), settlement MUST return Err AND keep
        // the reservation in slots.json.
        let dir = tempfile::tempdir().unwrap();
        let state = dir.path().to_path_buf();
        seed_cache(&state, "p", 50.0, now_secs());

        let ledger = Ledger::new(state.clone());
        let TakeOutcome::Granted(res) = ledger.take(&req("p", 5.0, "worker")).unwrap() else {
            panic!("expected grant");
        };

        let mut save_called = false;
        let err = ledger
            .settle_unknown_with_cache_save(
                &["p"],
                std::slice::from_ref(&res.id),
                |_lock, _cache| {
                    save_called = true;
                    bail!("injected observe-cache.json write failure")
                },
            )
            .unwrap_err();
        assert!(
            save_called,
            "load_cache must succeed before save_cache fails"
        );
        assert!(
            format!("{err:#}").contains("observe-cache.json"),
            "unexpected error: {err:#}"
        );

        // Reservation MUST still be present in slots.json!
        let active = ledger.list(Some("p")).unwrap();
        assert_eq!(active.len(), 1);
        assert_eq!(active[0].id, res.id);
    }

    #[test]
    fn explicit_release_settles_unknown_keeps_on_cache_error_and_blocks_live_holder_release() {
        // B1 regression:
        // 1. Explicit release by id marks the pool unknown BEFORE modifying slots.json (preventing
        //    re-spending the pre-release balance).
        // 2. If observe-cache.json cannot be written, release_by_id returns Err and leaves the
        //    reservation intact.
        // 3. release_by_holder refuses while the holder process lives, and succeeds (marking the
        //    pool unknown first) once the holder process is gone.
        let dir = tempfile::tempdir().unwrap();
        let state = dir.path().to_path_buf();
        let ledger = Ledger::new(state.clone());

        // 1. 26 left, reserve 25 -> take 1, release by id -> pool marked unknown, second take refused.
        seed_cache(&state, "p", 26.0, now_secs());
        let mut r = req("p", 1.0, "cai-run:a1");
        r.protected_reserve = 25.0;
        let TakeOutcome::Granted(res1) = ledger.take(&r).unwrap() else {
            panic!("expected first grant");
        };

        // Live holder release by (pool, holder) MUST fail and keep reservation!
        let err = ledger.release_by_holder("p", "cai-run:a1").unwrap_err();
        assert!(format!("{err:#}").contains("live reservation"), "{err:#}");
        assert_eq!(ledger.list(Some("p")).unwrap().len(), 1);

        // Explicit release by id marks pool unknown and removes reservation.
        assert!(ledger.release_by_id(&res1.id).unwrap());
        assert!(ledger.list(Some("p")).unwrap().is_empty());
        let cached = caio::read_cached_pool(&state, "p", now_secs())
            .unwrap()
            .expect("unknown marker must be written");
        assert_eq!(cached.status, ObservationStatus::Error);
        assert_eq!(cached.left, None);
        assert!(matches!(
            ledger.take(&r).unwrap(),
            TakeOutcome::Refused(SlotError::UnknownCapacity { .. })
        ));

        // 2. Cache write failure during release_by_id must return Err and keep reservation.
        seed_cache(&state, "p-fail", 50.0, now_secs());
        let TakeOutcome::Granted(res_fail) = ledger.take(&req("p-fail", 5.0, "w")).unwrap() else {
            panic!("expected grant");
        };
        let mut save_called = false;
        assert!(
            ledger
                .release_by_id_with_cache_save(&res_fail.id, |_lock, _cache| {
                    save_called = true;
                    bail!("injected observe-cache.json write failure")
                })
                .is_err()
        );
        assert!(
            save_called,
            "load_cache must succeed before save_cache fails"
        );
        assert_eq!(ledger.list(Some("p-fail")).unwrap().len(), 1);

        // 3. Dead holder release by (pool, holder) succeeds and marks its pool unknown.
        seed_cache(&state, "p-dead", 80.0, now_secs());
        let mut child = Command::new("sh")
            .args(["-c", "sleep 60"])
            .spawn()
            .expect("spawn dead-to-be child");
        let child_proc = HolderProcess::for_pid(child.id()).unwrap();
        let mut r_dead = req("p-dead", 10.0, "dead-holder");
        r_dead.process = child_proc;
        let TakeOutcome::Granted(res_dead) = ledger.take(&r_dead).unwrap() else {
            panic!("expected grant for child");
        };
        child.kill().unwrap();
        let _ = child.wait();
        assert!(!is_process_alive(child_proc));

        let released = ledger.release_by_holder("p-dead", "dead-holder").unwrap();
        assert_eq!(released, vec![res_dead.id]);
        let cached_dead = caio::read_cached_pool(&state, "p-dead", now_secs())
            .unwrap()
            .expect("unknown marker must be written");
        assert_eq!(cached_dead.status, ObservationStatus::Error);
        assert_eq!(cached_dead.left, None);
    }

    #[test]
    fn reservation_with_live_harness_pgid_is_not_reaped_after_holder_dies() {
        // B2 ledger regression: a reservation that records a harness process group MUST NOT be
        // reaped while any process in that group lives, even after the holder (cai) process dies.
        let dir = tempfile::tempdir().unwrap();
        let state = dir.path().to_path_buf();
        let ledger = Ledger::new(state.clone());
        seed_cache(&state, "p", 26.0, now_secs());

        let mut holder_child = Command::new("sh")
            .args(["-c", "sleep 60"])
            .spawn()
            .expect("spawn holder");
        let holder_proc = HolderProcess::for_pid(holder_child.id()).unwrap();

        let mut harness_cmd = Command::new("sh");
        harness_cmd.args(["-c", "sleep 60"]);
        #[cfg(unix)]
        std::os::unix::process::CommandExt::process_group(&mut harness_cmd, 0);
        let mut harness_child = harness_cmd.spawn().expect("spawn harness group");
        let pgid = harness_child.id();

        let mut r = req("p", 1.0, "cai-run:a1");
        r.protected_reserve = 25.0;
        r.process = holder_proc;
        let TakeOutcome::Granted(res) = ledger.take(&r).unwrap() else {
            panic!("expected grant");
        };
        ledger
            .attach_harness_pgid(std::slice::from_ref(&res.id), pgid)
            .unwrap();

        // Kill holder (cai), leaving harness process group alive!
        holder_child.kill().unwrap();
        let _ = holder_child.wait();
        assert!(!is_process_alive(holder_proc));
        assert!(is_pgid_alive(pgid));

        // Reservation MUST NOT be reaped while harness_pgid lives!
        let active = ledger.list(Some("p")).unwrap();
        assert_eq!(active.len(), 1);
        assert_eq!(active[0].harness_pgid, Some(pgid));
        assert!(ledger.release_by_holder("p", "cai-run:a1").is_err());

        let mut comp = req("p", 1.0, "competitor");
        comp.protected_reserve = 25.0;
        assert!(matches!(
            ledger.take(&comp).unwrap(),
            TakeOutcome::Refused(SlotError::BelowProtectedReserve { .. })
        ));

        // Now kill harness process group; once gone, reservation is reaped & pool marked unknown.
        harness_child.kill().unwrap();
        let _ = harness_child.wait();
        assert!(!is_pgid_alive(pgid));

        assert!(matches!(
            ledger.take(&comp).unwrap(),
            TakeOutcome::Refused(SlotError::UnknownCapacity { .. })
        ));
        assert!(ledger.list(Some("p")).unwrap().is_empty());
        let cached = caio::read_cached_pool(&state, "p", now_secs())
            .unwrap()
            .expect("unknown marker must be persisted");
        assert_eq!(cached.status, ObservationStatus::Error);
    }

    #[test]
    fn lanes_refuse_second_holder_and_free_on_release() {
        let dir = tempfile::tempdir().unwrap();
        let ledger = Ledger::new(dir.path().to_path_buf());
        seed_cache(dir.path(), "p1", 100.0, now_secs());
        seed_cache(dir.path(), "p2", 100.0, now_secs());
        let mk = |pool: &str, holder: &str| TakeRequest {
            pool: pool.into(),
            units: 1.0,
            holder: holder.into(),
            capacity: 100.0,
            protected_reserve: 0.0,
            max_age_secs: 900,
            unmetered: false,
            process: HolderProcess::current().unwrap(),
            offer_key: "acc/m1/a1".into(),
            lanes: 1,
            order_id: "o-1".into(),
            attempt: 1,
            floors: Vec::new(),
        };
        let one = ledger.take_many(&[mk("p1", "h1"), mk("p2", "h1")]).unwrap();
        let TakeManyOutcome::Granted(grants) = one else {
            panic!("expected multi-pool grant: {one:?}");
        };
        assert_eq!(grants.len(), 2);
        assert_eq!(grants[0].lane_index, Some(0));
        assert_eq!(grants[1].lane_index, Some(0));
        let two = ledger.take(&mk("p1", "h2")).unwrap();
        assert!(
            matches!(
                two,
                TakeOutcome::Refused(SlotError::BusyLanes {
                    lanes: 1,
                    active: 1,
                    ..
                })
            ),
            "{two:?}"
        );
        // Multi-pool same holder counts once: a second pool for h1 in same offer reuses lane 0.
        assert_eq!(ledger.pool_reservation_state("p1").unwrap().active_lanes, 1);
        assert_eq!(ledger.pool_reservation_state("p2").unwrap().active_lanes, 1);
        let ids: Vec<String> = grants.into_iter().map(|r| r.id).collect();
        ledger.settle_unknown(&["p1", "p2"], &ids).unwrap();
        seed_cache(dir.path(), "p1", 100.0, now_secs());
        seed_cache(dir.path(), "p2", 100.0, now_secs());
        let retry = ledger.take_many(&[mk("p1", "h2"), mk("p2", "h2")]).unwrap();
        let TakeManyOutcome::Granted(retry_grants) = retry else {
            panic!("released lane must be reusable: {retry:?}");
        };
        assert_eq!(retry_grants.len(), 2);
        assert_eq!(retry_grants[0].lane_index, Some(0));
        assert_eq!(retry_grants[1].lane_index, Some(0));
    }

    #[test]
    fn lanes_count_processes_not_holder_strings_and_free_on_release() {
        // Step-2b defect 1: 50 default `cai run` processes share holder "cai-run:a1";
        // lanes must count live reservations (order id + attempt + pid + start time),
        // never the holder string.
        let dir = tempfile::tempdir().unwrap();
        let ledger = Ledger::new(dir.path().to_path_buf());
        seed_cache(dir.path(), "p1", 100.0, now_secs());
        let mut kids: Vec<std::process::Child> = Vec::new();
        let spawn_holder = |kids: &mut Vec<std::process::Child>| {
            let kid = Command::new("sleep")
                .arg("30")
                .spawn()
                .expect("spawn holder");
            let proc = HolderProcess::for_pid(kid.id()).unwrap();
            kids.push(kid);
            proc
        };
        let mk = |proc: HolderProcess, order_id: &str| TakeRequest {
            pool: "p1".into(),
            units: 1.0,
            holder: "cai-run:a1".into(),
            capacity: 100.0,
            protected_reserve: 0.0,
            max_age_secs: 900,
            unmetered: false,
            process: proc,
            offer_key: "acc/m1/a1".into(),
            lanes: 2,
            order_id: order_id.into(),
            attempt: 1,
            floors: Vec::new(),
        };
        let p1 = spawn_holder(&mut kids);
        let p2 = spawn_holder(&mut kids);
        let p3 = spawn_holder(&mut kids);
        let one = ledger.take(&mk(p1, "o-one")).unwrap();
        let TakeOutcome::Granted(res1) = one else {
            panic!("first take must grant: {one:?}");
        };
        let two = ledger.take(&mk(p2, "o-one")).unwrap();
        let TakeOutcome::Granted(res2) = two else {
            panic!("second take must grant: {two:?}");
        };
        let mut r1_no_idx = res1.clone();
        let mut r2_no_idx = res2.clone();
        r1_no_idx.lane_index = None;
        r2_no_idx.lane_index = None;
        assert_eq!(offer_lane_count("acc/m1/a1", &[r1_no_idx, r2_no_idx]), 2);
        let three = ledger.take(&mk(p3, "o-one")).unwrap();
        assert!(
            matches!(
                three,
                TakeOutcome::Refused(SlotError::BusyLanes {
                    lanes: 2,
                    active: 2,
                    ..
                })
            ),
            "third concurrent process must be refused at 2 lanes: {three:?}"
        );
        // The reservation records order id + holder process identity on disk.
        let raw = std::fs::read_to_string(dir.path().join("slots.json")).unwrap();
        assert!(raw.contains("\"order_id\": \"o-one\""), "{raw}");
        // Releasing the first reservation frees its lane for the third process.
        ledger.settle_unknown(&["p1"], &[res1.id]).unwrap();
        seed_cache(dir.path(), "p1", 100.0, now_secs());
        let retry = ledger.take(&mk(p3, "o-one")).unwrap();
        assert!(
            matches!(retry, TakeOutcome::Granted(_)),
            "released lane must be reusable: {retry:?}"
        );
        for mut kid in kids {
            let _ = kid.kill();
            let _ = kid.wait();
        }
    }

    #[test]
    fn sibling_offers_on_shared_pool_have_independent_lanes_and_preview_checks_lanes() {
        let dir = tempfile::tempdir().unwrap();
        let ledger = Ledger::new(dir.path().to_path_buf());
        let proc = HolderProcess::current().unwrap();
        let mk = |offer_key: &str, order_id: &str| TakeRequest {
            pool: "freellmapi-main/fleet".into(),
            units: 1.0,
            holder: "cai-run:a1".into(),
            capacity: 100.0,
            protected_reserve: 0.0,
            max_age_secs: 900,
            unmetered: true,
            process: proc,
            offer_key: offer_key.into(),
            lanes: 1,
            order_id: order_id.into(),
            attempt: 1,
            floors: Vec::new(),
        };
        let r1 = ledger
            .take(&mk("freellmapi-main/auto/claude-fla", "o-1"))
            .unwrap();
        assert!(matches!(r1, TakeOutcome::Granted(_)));
        // Same offer is busy in both preview_take and take:
        let prev_busy = ledger
            .preview_take(&mk("freellmapi-main/auto/claude-fla", "o-2"))
            .unwrap();
        assert!(!prev_busy.allowed, "preview_take must refuse busy offer");
        assert!(
            prev_busy
                .reason
                .as_deref()
                .is_some_and(|s| s.contains("busy")),
            "{prev_busy:?}"
        );
        // Sibling offer on the SAME shared pool is NOT busy and succeeds:
        let prev_sib = ledger
            .preview_take(&mk("freellmapi-main/free-router/claude-fla", "o-2"))
            .unwrap();
        assert!(prev_sib.allowed, "sibling offer must have its own lane");
        let r2 = ledger
            .take(&mk("freellmapi-main/free-router/claude-fla", "o-2"))
            .unwrap();
        assert!(matches!(r2, TakeOutcome::Granted(_)), "{r2:?}");
        // Single snapshot agrees with admission on both offers:
        let snap = ledger.snapshot_readonly().unwrap();
        assert!(snap.is_offer_busy("freellmapi-main/auto/claude-fla", 1));
        assert!(snap.is_offer_busy("freellmapi-main/free-router/claude-fla", 1));
        assert!(!snap.is_offer_busy("freellmapi-main/kilo-auto/claude-fla", 1));
    }

    #[test]
    fn concurrent_settle_refresh_on_same_pool_does_not_poison_cache() {
        let dir = tempfile::tempdir().unwrap();
        let state = dir.path().to_path_buf();
        let ledger = Ledger::new(state.clone());
        seed_cache(&state, "acc/shared", 90.0, now_secs());

        let mut kids: Vec<std::process::Child> = Vec::new();
        let mut res_ids = Vec::new();
        for i in 0..3 {
            let kid = Command::new("sleep").arg("300").spawn().unwrap();
            let kp = HolderProcess::for_pid(kid.id()).unwrap();
            kids.push(kid);
            let TakeOutcome::Granted(r) = ledger
                .take(&TakeRequest {
                    pool: "acc/shared".into(),
                    units: 1.0,
                    holder: format!("w{i}"),
                    capacity: 100.0,
                    protected_reserve: 0.0,
                    max_age_secs: 900,
                    unmetered: false,
                    process: kp,
                    offer_key: "acc/m1/a1".into(),
                    lanes: 4,
                    order_id: format!("o-{i}"),
                    attempt: 1,
                    floors: Vec::new(),
                })
                .unwrap()
            else {
                panic!("expected grant {i}");
            };
            res_ids.push(r.id);
        }

        let target = PoolTarget {
            account: "acc".into(),
            vendor: "v".into(),
            pool: "acc/shared".into(),
            unit: "percent".into(),
            capacity: 100.0,
            protected_reserve: 0.0,
            max_age_secs: 900,
            observer: ObserverConfig {
                kind: ObserverKind::AgyUsage,
                provider: None,
                group: Some("G".into()),
                argv: vec![
                    "sh".into(),
                    "-c".into(),
                    "sleep 0.12; printf 'G\\tWeekly Limit Remaining\\t80%%\\t2099-01-01T00:00:00Z\\n'".into(),
                ],
                timeout_secs: 30,
            },
        };

        let barrier = Arc::new(Barrier::new(3));
        let handles: Vec<_> = res_ids
            .into_iter()
            .map(|rid| {
                let s = state.clone();
                let t = target.clone();
                let b = Arc::clone(&barrier);
                thread::spawn(move || {
                    let l = Ledger::new(s);
                    b.wait();
                    l.settle_refresh(&[t], &["acc/shared"], &[rid], None, None)
                })
            })
            .collect();

        for h in handles {
            let snap = h.join().unwrap().expect("settle_refresh should succeed");
            assert_eq!(snap.pools[0].status, ObservationStatus::Ok);
        }

        for mut kid in kids {
            let _ = kid.kill();
            let _ = kid.wait();
        }

        assert!(ledger.list(Some("acc/shared")).unwrap().is_empty());
        let cached = caio::read_cached_pool(&state, "acc/shared", now_secs())
            .unwrap()
            .expect("cached pool must exist");
        assert_eq!(
            cached.status,
            ObservationStatus::Ok,
            "concurrent settle_refresh poisoned cache: {cached:?}"
        );
        assert_eq!(cached.left, Some(80.0));
    }

    #[test]
    fn a_group_of_ended_uncollected_processes_is_not_alive() {
        use std::os::unix::process::CommandExt as _;
        let mut child = std::process::Command::new("true")
            .process_group(0)
            .spawn()
            .unwrap();
        let pgid = child.id();
        // Wait until it has ended and leave it uncollected: `kill(-pgid, 0)` still reaches it.
        let mut info: libc::siginfo_t = unsafe { std::mem::zeroed() };
        let flags = libc::WEXITED | libc::WNOWAIT;
        while unsafe { libc::waitid(libc::P_PID, pgid, &mut info, flags) } != 0 {
            let error = std::io::Error::last_os_error();
            assert_eq!(error.kind(), std::io::ErrorKind::Interrupted, "{error}");
        }
        assert!(!is_pgid_alive(pgid), "an ended group still counts");
        child.wait().unwrap();
    }

    #[test]
    fn a_group_collected_while_we_ask_is_not_alive() {
        use std::os::unix::process::CommandExt;
        for round in 0..30u32 {
            let mut child = std::process::Command::new("true")
                .process_group(0)
                .spawn()
                .unwrap();
            let pgid = child.id();
            while read_proc_stat(pgid).is_ok_and(|stat| is_live_state(stat.state)) {
                std::thread::yield_now();
            }
            // Ended, not collected; collected at another moment of the questions each time.
            let collector = std::thread::spawn(move || {
                std::thread::sleep(std::time::Duration::from_micros(u64::from(round) * 100));
                child.wait().unwrap();
            });
            while !collector.is_finished() {
                assert!(!is_pgid_alive(pgid), "round {round}");
            }
            collector.join().unwrap();
        }
    }

    /// The kernel cuts a process name at 15 bytes, also inside a letter; its `stat` file is
    /// then no text, and it must still be seen to run.
    #[cfg(target_os = "linux")]
    #[test]
    fn a_running_member_whose_name_is_no_text_is_alive() {
        use std::os::unix::process::CommandExt as _;
        let dir = tempfile::tempdir().unwrap();
        let program = dir.path().join("aaaaaaaaaaaaaaé");
        std::os::unix::fs::symlink("/bin/sh", &program).unwrap();
        // The leader leaves it running in its group, ends, and is not collected. It is a shell
        // under that name, waiting on a pipe this test holds: every build host has `/bin/sh`.
        let mut leader = std::process::Command::new("sh")
            .args([
                "-c",
                r#"exec 3<&0; "$0" -c 'read held <&3' >/dev/null 2>&1 &"#,
            ])
            .arg(&program)
            .process_group(0)
            .stdin(std::process::Stdio::piped())
            .spawn()
            .unwrap();
        let pgid = leader.id();
        // Held here: `wait` would close it and so end the member.
        let held = leader.stdin.take();
        let mut info: libc::siginfo_t = unsafe { std::mem::zeroed() };
        let flags = libc::WEXITED | libc::WNOWAIT;
        while unsafe { libc::waitid(libc::P_PID, pgid, &mut info, flags) } != 0 {
            let error = std::io::Error::last_os_error();
            assert_eq!(error.kind(), std::io::ErrorKind::Interrupted, "{error}");
        }
        // Until the kernel has given the child its new name, it is still the leader's `sh`.
        thread::sleep(Duration::from_millis(200));
        let alive = is_pgid_alive(pgid);
        unsafe { libc::kill(-(pgid as libc::pid_t), libc::SIGKILL) };
        leader.wait().unwrap();
        drop(held);
        assert!(alive, "a running member was not seen");
    }

    #[test]
    fn concurrent_observe_all_during_settle_refresh_does_not_poison_cache() {
        let dir = tempfile::tempdir().unwrap();
        let state = dir.path().to_path_buf();
        let started = dir.path().join("settle_started");
        let release = dir.path().join("settle_release");
        let ledger = Ledger::new(state.clone());
        seed_cache(&state, "acc/shared", 90.0, now_secs());

        let TakeOutcome::Granted(res) = ledger.take(&req("acc/shared", 1.0, "w1")).unwrap() else {
            panic!("expected grant");
        };

        let state_bg = state.clone();
        let started_bg = started.clone();
        let release_bg = release.clone();
        let rid = res.id.clone();
        let worker = thread::spawn(move || {
            let l = Ledger::new(state_bg);
            let t = PoolTarget {
                account: "acc".into(),
                vendor: "v".into(),
                pool: "acc/shared".into(),
                unit: "percent".into(),
                capacity: 100.0,
                protected_reserve: 0.0,
                max_age_secs: 900,
                observer: ObserverConfig {
                    kind: ObserverKind::AgyUsage,
                    provider: None,
                    group: Some("G".into()),
                    argv: vec![
                        "sh".into(),
                        "-c".into(),
                        format!(
                            "if [ ! -f {} ]; then : > {}; while [ ! -f {} ]; do sleep 0.02; done; fi; printf 'G\\tWeekly Limit Remaining\\t75%%\\t2099-01-01T00:00:00Z\\n'",
                            release_bg.display(),
                            started_bg.display(),
                            release_bg.display(),
                        ),
                    ],
                    timeout_secs: 30,
                },
            };
            l.settle_refresh(&[t], &["acc/shared"], &[rid], None, None)
        });

        let wait_deadline = std::time::Instant::now() + Duration::from_secs(30);
        while !started.exists() && std::time::Instant::now() < wait_deadline {
            thread::sleep(Duration::from_millis(10));
        }
        assert!(started.exists(), "settle_refresh did not start observer");

        // Bump seq mid-fetch via a concurrent observe_all.
        let t_fast = PoolTarget {
            account: "acc".into(),
            vendor: "v".into(),
            pool: "acc/shared".into(),
            unit: "percent".into(),
            capacity: 100.0,
            protected_reserve: 0.0,
            max_age_secs: 900,
            observer: ObserverConfig {
                kind: ObserverKind::AgyUsage,
                provider: None,
                group: Some("G".into()),
                argv: vec![
                    "sh".into(),
                    "-c".into(),
                    "printf 'G\\tWeekly Limit Remaining\\t78%%\\t2099-01-01T00:00:00Z\\n'".into(),
                ],
                timeout_secs: 30,
            },
        };
        let obs_snap = ledger.observe_all(&[t_fast], 0, None, None).unwrap();
        assert_eq!(obs_snap.pools[0].left, Some(78.0));

        // Release attempt 1 so settle_refresh hits the deterministic seq conflict and retries.
        std::fs::write(&release, "go").unwrap();

        let settle_snap = worker.join().unwrap().expect("settle_refresh must succeed");
        assert_eq!(
            settle_snap.pools[0].status,
            ObservationStatus::Ok,
            "settle_refresh poisoned cache on seq conflict: {settle_snap:?}"
        );
        assert!(ledger.list(Some("acc/shared")).unwrap().is_empty());
        let cached = caio::read_cached_pool(&state, "acc/shared", now_secs())
            .unwrap()
            .expect("cached pool must exist");
        assert_eq!(
            cached.status,
            ObservationStatus::Ok,
            "cached pool must stay ok after retry: {cached:?}"
        );
        assert_eq!(cached.left, Some(75.0));
    }

    fn lane_req(order_id: &str, pool: &str) -> TakeRequest {
        TakeRequest {
            offer_key: "acc/m1/a1".into(),
            lanes: 2,
            order_id: order_id.into(),
            ..req(pool, 1.0, "h")
        }
    }

    /// One process may hold several lanes; each take counts, also without an order id.
    #[test]
    fn every_take_of_one_process_holds_its_own_lane() {
        let dir = tempfile::tempdir().unwrap();
        let ledger = Ledger::new(dir.path().to_path_buf());
        seed_cache(dir.path(), "p1", 100.0, now_secs());
        for _ in 0..2 {
            let one = ledger.take(&lane_req("", "p1")).unwrap();
            assert!(matches!(one, TakeOutcome::Granted(_)), "{one:?}");
        }
        let third = ledger.take(&lane_req("", "p1")).unwrap();
        assert!(
            matches!(
                third,
                TakeOutcome::Refused(SlotError::BusyLanes { active: 2, .. })
            ),
            "{third:?}"
        );
    }

    #[test]
    fn a_batch_of_two_attempts_needs_two_free_lanes() {
        let dir = tempfile::tempdir().unwrap();
        let ledger = Ledger::new(dir.path().to_path_buf());
        seed_cache(dir.path(), "p1", 100.0, now_secs());
        seed_cache(dir.path(), "p2", 100.0, now_secs());
        let first = ledger.take(&lane_req("o-1", "p1")).unwrap();
        assert!(matches!(first, TakeOutcome::Granted(_)), "{first:?}");
        let two = [lane_req("o-2", "p1"), lane_req("o-3", "p2")];
        let refused = ledger.take_many(&two).unwrap();
        assert!(
            matches!(
                refused,
                TakeManyOutcome::Refused(SlotError::BusyLanes { .. })
            ),
            "{refused:?}"
        );
        // One attempt over two pools takes the one lane left, and counts once.
        let one = [lane_req("o-2", "p1"), lane_req("o-2", "p2")];
        let granted = ledger.take_many(&one).unwrap();
        assert!(
            matches!(granted, TakeManyOutcome::Granted(_)),
            "{granted:?}"
        );
        let snapshot = ledger.snapshot_readonly().unwrap();
        assert_eq!(snapshot.offer_lane_count("acc/m1/a1"), 2);
    }

    /// The kernel cuts a process name at 15 bytes, also inside a letter.
    #[cfg(target_os = "linux")]
    #[test]
    fn a_holder_whose_name_is_no_text_can_be_identified() {
        let dir = tempfile::tempdir().unwrap();
        let program = dir.path().join("aaaaaaaaaaaaaaé");
        std::os::unix::fs::symlink("/bin/sh", &program).unwrap();
        let mut child = Command::new(&program)
            .args(["-c", "read held"])
            .stdin(std::process::Stdio::piped())
            .spawn()
            .unwrap();
        let holder = HolderProcess::for_pid(child.id());
        drop(child.stdin.take());
        child.wait().unwrap();
        assert!(holder.is_ok(), "{holder:?}");
    }

    #[cfg(unix)]
    #[test]
    fn a_ledger_that_cannot_be_looked_at_is_not_an_empty_one() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let state = dir.path().join("state");
        let ledger = Ledger::new(state.clone());
        assert!(ledger.list(None).unwrap().is_empty());
        std::fs::create_dir(&state).unwrap();
        std::fs::write(state.join("slots.json"), "{}").unwrap();
        std::fs::set_permissions(&state, std::fs::Permissions::from_mode(0o000)).unwrap();
        let listed = ledger.list(None);
        // Root looks into a locked folder all the same.
        let root = std::fs::read_dir(&state).is_ok();
        std::fs::set_permissions(&state, std::fs::Permissions::from_mode(0o700)).unwrap();
        assert!(root || listed.is_err(), "{listed:?}");
    }
}
