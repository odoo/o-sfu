# Tests

[Integration](integration/), [room scenarios](core-room/) and shared
[harnesses](src/support/) cover server behavior. Specialized targets live in
[benchmarks](benchmarks/), [Miri](miri/), [fuzz](fuzz/) and [proofs](proofs/).

## Local checks

Run from the repository root:

```bash
cargo +nightly fmt --all --check
cargo check --locked
cargo clippy --locked --all-targets --all-features -- -D warnings
RUSTFLAGS="--cfg specs" cargo clippy --locked --workspace --all-targets -- -D warnings
cargo test --locked --release
cargo test --locked -p o-sfu -p o-sfu-tests -p o-sfu-core-room-tests -p o-sfu-specs
npm --prefix crates/client run verify
```

Unfinished lifecycle obligations fail debug builds and builds with the
`test-support` feature of `o-sfu-transport`, which core unit tests and the
room and integration test crates enable. Release builds without it only log
them.

## Browser suites

`verify` runs Playwright with direct connections. Run [Chaos fault scenarios](signaling-proxy/README.md)
separately from the repository root:

```bash
npm --prefix crates/client run test:chaos
```

[Chaos CI](../.github/workflows/chaos.yml) runs nightly, manually and on relevant PRs.

## Callgrind benchmarks

Requires Valgrind and a `gungraun-runner` version matching `gungraun` in
[`Cargo.lock`](../Cargo.lock). These measure instruction and simulated cycle
costs, not throughput. [CI setup](../.github/workflows/performance.yml).

Use `packet_loop_callgrind` below or another comparison target from
[`Cargo.toml`](Cargo.toml):

```bash
# Apply the same allocator setting to both revisions, including older baselines.
export GUNGRAUN_ENVS='_RJEM_MALLOC_CONF=abort_conf:true,experimental_tcache_gc:false'

# On the baseline revision
cargo bench --locked -p o-sfu-tests --bench packet_loop_callgrind -- --save-baseline=local --save-summary=json

# After applying changes in the same checkout
cargo bench --locked -p o-sfu-tests --bench packet_loop_callgrind -- --baseline=local --save-summary=json
```

When changing a scenario, verify that removing its required work fails its self-test:

```bash
cargo test --locked -p o-sfu-tests --test benchmark_scenarios
```

The worker target is manual only. Thread scheduling makes its
instruction counts to undeterministic for the PR comparison gate:

```bash
cargo bench --locked -p o-sfu-tests --features worker-benchmarks --bench packet_loop_worker_callgrind -- --save-summary=json
```

## Specialized checks

Use the [Miri](../.github/workflows/ub-tests.yml),
[fuzzing](../.github/workflows/fuzzing.yml),
[Rustdoc](../.github/workflows/rustdoc.yml) and
[Kani](../.github/workflows/formal-verification.yml) workflows for toolchain setup.
The Miri, ASan and fuzzing nightlies must satisfy the workspace `rust-version`.
Run Kani in CI unless developing a proof locally.

Build the `o-sfu-specs` Rustdoc index together with sibling `PROOFS/` chapters:

```bash
RUSTDOCFLAGS="-D warnings" cargo doc --locked --no-deps --document-private-items \
  -p o-sfu -p o-sfu-core -p o-sfu-model -p o-sfu-protocol -p o-sfu-rfc \
  -p o-sfu-router -p o-sfu-specs -p o-sfu-telemetry -p o-sfu-transport
```

Local fuzz builds must use `cargo-fuzz` to supply `cfg(fuzzing)`:

```bash
cargo +nightly-2026-08-21 fuzz check --fuzz-dir tests/fuzz --features fuzz-targets
```
