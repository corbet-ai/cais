use std::path::PathBuf;
use std::process::ExitCode;

use anyhow::{Result, bail};
use cai_s::{HolderProcess, Ledger, Reservation, TakeOutcome, TakeRequest};
use clap::{Parser, Subcommand};

/// Slots CLI: atomic reservation ledger over declared quota pools.
#[derive(Parser)]
#[command(name = "cais", version)]
struct Cli {
    /// State directory for slot reservations and observation cache (default: $XDG_STATE_HOME/cai).
    #[arg(long, global = true)]
    state_dir: Option<PathBuf>,
    #[command(subcommand)]
    command: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Manage atomic slot reservations over declared quota pools.
    Slot {
        #[command(subcommand)]
        action: SlotCmd,
    },
}

#[derive(Subcommand)]
enum SlotCmd {
    /// Atomically reserve units on a declared pool (refused if unknown capacity or crossing
    /// protected_reserve declared in `a/`). Held until released or the holder process exits.
    Take {
        #[arg(long)]
        pool: String,
        #[arg(long)]
        units: f64,
        #[arg(long)]
        holder: String,
        /// OS PID owning this reservation (defaults to the parent process).
        #[arg(long)]
        pid: Option<u32>,
        #[arg(long)]
        json: bool,
        /// Declared full capacity from a/ (used when --unmetered is true).
        #[arg(long)]
        capacity: Option<f64>,
        /// Declared protected reserve from a/ that reservations must never cross.
        #[arg(long)]
        protected_reserve: Option<f64>,
        /// Declared maximum allowed observation age in seconds from a/.
        #[arg(long)]
        max_age_secs: Option<u64>,
        /// Declared unmetered flag from a/ (pass --unmetered or --unmetered=true|false).
        #[arg(long, num_args = 0..=1, default_missing_value = "true")]
        unmetered: Option<bool>,
    },
    /// Release a slot reservation by its own id (settling the pool unknown first), or reap dead
    /// reservations by (pool, holder) when their holder process is gone.
    Release {
        #[arg(long)]
        id: Option<String>,
        #[arg(long)]
        pool: Option<String>,
        #[arg(long)]
        holder: Option<String>,
        #[arg(long)]
        json: bool,
    },
    /// List live slot reservations (reaping dead holders first).
    List {
        #[arg(long)]
        pool: Option<String>,
        #[arg(long)]
        json: bool,
    },
}

struct DeclaredPool {
    capacity: f64,
    protected_reserve: f64,
    max_age_secs: u64,
    unmetered: bool,
}

enum DeclaredTakeOutcome {
    Granted(Reservation),
    Refused(String),
}

fn take_declared_slot(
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

fn fmt_num(v: f64) -> String {
    let v = if v.abs() < 1e-9 { 0.0 } else { v };
    if v.fract() == 0.0 {
        format!("{v:.0}")
    } else {
        format!("{v:.1}")
    }
}

fn print_table(header: &[&str], rows: &[Vec<String>]) {
    let cols = header.len();
    let mut width: Vec<usize> = header.iter().map(|h| h.chars().count()).collect();
    for row in rows {
        for (i, cell) in row.iter().enumerate().take(cols) {
            width[i] = width[i].max(cell.chars().count());
        }
    }
    let print_line = |cells: &[&str]| {
        let mut s = String::new();
        for (i, cell) in cells.iter().enumerate() {
            if i > 0 {
                s.push_str("  ");
            }
            s.push_str(cell);
            if i + 1 < cols {
                for _ in cell.chars().count()..width[i] {
                    s.push(' ');
                }
            }
        }
        println!("{}", s.trim_end());
    };
    print_line(header);
    for row in rows {
        let cells: Vec<&str> = row.iter().map(String::as_str).collect();
        print_line(&cells);
    }
}

fn run_cli(cli: Cli) -> Result<ExitCode> {
    let state_dir = cai_s::default_state_dir(cli.state_dir.as_deref());
    let ledger = Ledger::new(state_dir);

    match cli.command {
        Cmd::Slot { action } => match action {
            SlotCmd::Take {
                pool,
                units,
                holder,
                pid,
                json,
                capacity,
                protected_reserve,
                max_age_secs,
                unmetered,
            } => {
                let decl = match (capacity, protected_reserve, max_age_secs, unmetered) {
                    (
                        Some(capacity),
                        Some(protected_reserve),
                        Some(max_age_secs),
                        Some(unmetered),
                    ) => DeclaredPool {
                        capacity,
                        protected_reserve,
                        max_age_secs,
                        unmetered,
                    },
                    _ => {
                        let mut missing = Vec::new();
                        if capacity.is_none() {
                            missing.push("--capacity");
                        }
                        if protected_reserve.is_none() {
                            missing.push("--protected-reserve");
                        }
                        if max_age_secs.is_none() {
                            missing.push("--max-age-secs");
                        }
                        if unmetered.is_none() {
                            missing.push("--unmetered");
                        }
                        eprintln!(
                            "cais: `cais slot take` requires declared pool values (--capacity, --protected-reserve, --max-age-secs, --unmetered); missing: {}",
                            missing.join(", ")
                        );
                        eprintln!(
                            "usage: cais slot take --pool <POOL> --units <UNITS> --holder <HOLDER> --capacity <N> --protected-reserve <N> --max-age-secs <SECS> --unmetered[=true|false] [--pid <PID>] [--json]"
                        );
                        return Ok(ExitCode::from(2));
                    }
                };
                let process = match pid {
                    Some(p) => HolderProcess::for_pid(p)?,
                    None => HolderProcess::parent()?,
                };
                match take_declared_slot(&ledger, &pool, units, &holder, decl, process)? {
                    DeclaredTakeOutcome::Granted(res) => {
                        if json {
                            println!("{}", serde_json::to_string_pretty(&res)?);
                        } else {
                            println!(
                                "granted {} on {} ({} units, holder {}, pid {})",
                                res.id, res.pool, res.units, res.holder, res.pid
                            );
                        }
                    }
                    DeclaredTakeOutcome::Refused(reason) => {
                        if json {
                            println!(
                                "{}",
                                serde_json::json!({"granted": false, "reason": reason})
                            );
                        } else {
                            eprintln!("cais: {reason}");
                        }
                        return Ok(ExitCode::from(1));
                    }
                }
            }
            SlotCmd::Release {
                id,
                pool,
                holder,
                json,
            } => {
                if let Some(slot_id) = id {
                    let removed = ledger.release_by_id(&slot_id)?;
                    if json {
                        println!(
                            "{}",
                            serde_json::json!({"id": slot_id, "released": removed})
                        );
                    } else {
                        println!("{}", if removed { "released" } else { "not found" });
                    }
                } else if let (Some(p), Some(h)) = (pool, holder) {
                    let ids = ledger.release_by_holder(&p, &h)?;
                    if json {
                        println!(
                            "{}",
                            serde_json::json!({"pool": p, "holder": h, "released": ids})
                        );
                    } else {
                        println!("released {} slot(s)", ids.len());
                    }
                } else {
                    bail!("provide either --id ID or both --pool P and --holder H");
                }
            }
            SlotCmd::List { pool, json } => {
                let list = ledger.list(pool.as_deref())?;
                if json {
                    #[derive(serde::Serialize)]
                    struct ListedSlot<'a> {
                        pool: &'a str,
                        units: f64,
                        holder: &'a str,
                        pid: u32,
                        #[serde(skip_serializing_if = "Option::is_none")]
                        harness_pgid: Option<u32>,
                        acquired_at: u64,
                    }
                    let view: Vec<ListedSlot<'_>> = list
                        .iter()
                        .map(|r| ListedSlot {
                            pool: &r.pool,
                            units: r.units,
                            holder: &r.holder,
                            pid: r.pid,
                            harness_pgid: r.harness_pgid,
                            acquired_at: r.acquired_at,
                        })
                        .collect();
                    println!("{}", serde_json::to_string_pretty(&view)?);
                    return Ok(ExitCode::SUCCESS);
                }
                if list.is_empty() {
                    println!("no active slots");
                    return Ok(ExitCode::SUCCESS);
                }
                let rows: Vec<Vec<String>> = list
                    .iter()
                    .map(|r| {
                        vec![
                            r.pool.clone(),
                            fmt_num(r.units),
                            r.holder.clone(),
                            r.pid.to_string(),
                        ]
                    })
                    .collect();
                print_table(&["pool", "units", "holder", "pid"], &rows);
            }
        },
    }
    Ok(ExitCode::SUCCESS)
}

fn main() -> ExitCode {
    match run_cli(Cli::parse()) {
        Ok(code) => code,
        Err(e) => {
            eprintln!("cais: {e:#}");
            ExitCode::from(2)
        }
    }
}
