# cais: Slots

<!-- ccid:security:begin (rendered by ccid render; do not edit by hand) -->
**Security and dependencies:** watched by Renovate (with OSV vulnerability alerts); an update is merged only when its tests pass. See the [security policy](SECURITY.md).
<!-- ccid:security:end -->

`cais` is the Slots piece of the `cai` family: the atomic reservation
ledger where an orchestrator picks an offer and a slot is reserved
before a run starts. Tools ask for a bucket (kind and tier), never a
model; free and local sources come first.

## The ledger

What is left of a plan is its last reading, less what the slots on it hold, less
what ended since that reading was asked for. One exclusive OS file lock on
`<state_dir>/state.lock` guards both `observe-cache.json` and `slots.json`, so
nothing is spent twice across threads or processes. `take` reads the newest
balance from the cache under the lock, checks its age, takes off the units, checks
the declared reserve, and grants. A slot never expires by time while its holder
process (or recorded harness process group) lives.

When what a slot was taken for has ended, nobody knows how much it drew, and asking
the plan takes up to 23 seconds. So the one who has finished does not ask: the slot is
free at once, and its units stay off the plan until the next reading. Whoever needs to
know next asks, and only if the last reading no longer tells: it serves for as long as
the caller says, or until what ended since might have used up a tenth of what was free.
Orders side by side do not disturb each other: a run that ends while somebody asks does
not spoil that reading.

The crate is `cais` (library plus the `cais` binary). It depends on
`caio` and `caih`, pinned by `rev` to their `corbet-ai` repositories, and on
nothing in `corbet-ai/cai`; whether a harness's process group still runs is
asked of `caih::group_runs`; the shared `state.lock`, cache schema and
`observe` are the contract with matching and observation.

### State files and schema

See [SCHEMA.md](SCHEMA.md) for the `slots.json` format, `Reservation`
fields, and when a slot ends. One
exclusive OS lock (`<state_dir>/state.lock`) guards both `slots.json`
(owned by `cais`, unversioned) and `observe-cache.json` (owned by
`caio`, schema v2).

## CLI

Global flag: `--state-dir <PATH>` (default: `$XDG_STATE_HOME/cai`, then
`$HOME/.local/state/cai`).

`cais slot take` takes declared pool values as flags; resolving them
from `a/` is the caller's job (this keeps `cais` free of
a catalog dependency on `cai-m`).

```sh
cais [--state-dir <PATH>] slot take \
  --pool <POOL> --units <UNITS> --holder <HOLDER> \
  --capacity <N> --protected-reserve <N> --max-age-secs <SECS> \
  --unmetered[=true|false] [--pid <PID>] [--json]

cais [--state-dir <PATH>] slot release \
  (--id <ID> | --pool <POOL> --holder <HOLDER>) [--json]

cais [--state-dir <PATH>] slot list [--pool <POOL>] [--json]
```

Output formats:

- `slot take`: `granted <id> on <pool> (<units> units, holder <holder>, pid <pid>)` (or pretty JSON of the `Reservation`); on refusal prints `cais: <reason>` to stderr (or `{"granted":false,"reason":...}` JSON on stdout) and exits `1`.
- `slot release`: `released` / `not found` (JSON `{"id": ..., "released": bool}`), or `released <n> slot(s)` (JSON `{"pool": ..., "holder": ..., "released": [...]}`).
- `slot list`: `pool  units  holder  pid` table or `no active slots` (JSON array of `{pool, units, holder, pid, harness_pgid?, acquired_at}`).

Exit codes: `0` on success, `1` on slot refusal, `2` on usage or runtime
errors (including missing declared pool flags on `slot take` or
incomplete `slot release` arguments).

## Not here

| Item | Where it belongs |
|---|---|
| Deployment settings | the server repository, `configs/ai.nix` |
| Building on deploy | Never: `nixai` deploys the published release and never compiles |
| Resolving pool declarations from `a/` | the caller (`cai` root), which passes declared values to `cais slot take` |

Settings stay in infra `configs/ai.nix`; `nixai` deploys the published
release and never compiles.

## Build and check

```sh
cargo fmt --all -- --check
cargo test --locked --all-targets
cargo clippy --all-targets --locked -- -D warnings
```

The static release binary is built by `.ci/cais-release-build.sh`
(declared in `.ci/release.toml`); see `SECURITY.md` for the reporting
channel.
