# cais: Slots

<!-- ccid:security:begin (rendered by ccid render; do not edit by hand) -->
**Security and dependencies:** watched by Renovate (with OSV vulnerability alerts); an update is merged only when its tests pass. See the [security policy](SECURITY.md).
<!-- ccid:security:end -->

`cais` is the Slots piece of the `cai` family: the atomic reservation
ledger where an orchestrator picks an offer and a slot is reserved
before a run starts. Tools ask for a bucket (kind and tier), never a
model; free and local sources come first.

## The ledger

One exclusive OS file lock on `<state_dir>/state.lock` guards both
`observe-cache.json` and `slots.json`, so there is no double-spend
across threads or processes. `take` reads the newest balance from the
cache under the lock, checks its age, subtracts active reservations,
checks the declared reserve, and grants. A reservation never expires
by time while its holder process (or recorded harness process group)
lives; it is reaped only when neither lives, or released explicitly.
Settlement publishes the refreshed balance or marks the pool unknown
before releasing, in one step under `state.lock`; if neither can be
written, the reservation stays and an error is returned.

The crate is `cai-s` (library plus the `cais` binary). It depends on
`cai-o` pinned by `rev` to `corbet-ai/cai` until `corbet-ai/caio`
lands; the shared `state.lock`, cache schema and `observe_with_hooks`
are the contract with matching and observation.

## Not here

| Item | Where it belongs |
|---|---|
| Deployment settings | the server repository, `configs/ai.nix` |
| Building on deploy | Never: `nixai` deploys the published release and never compiles |
| Full `cais slot` CLI surface | a later slice; this crate ships the library and a `--version` stub |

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
