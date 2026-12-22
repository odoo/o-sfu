# R3. Keep tests and proofs out of production files

Keep verification bodies out of production source files:

| Location | Contents | Gate |
| --- | --- | --- |
| Nearest `TESTS/` | Unit tests, property suites and support modules | `cfg(test)`, support feature or `cfg(fuzzing)` |
| `tests/fuzz/` | Fuzz targets | `fuzz-targets` feature |
| Nearest `PROOFS/` | Private-state specifications and proofs | `#[cfg(any(kani, doc, specs))]` |
| [`tests/proofs/`](../../tests/proofs/) (`o-sfu-specs`) | Public-API specifications and Rustdoc index | `#[cfg(any(kani, doc, specs))]` |

Rustdoc examples stay beside their APIs. Production crates must not depend on
`o-sfu-specs`.

For `TESTS/`, name cross-crate support `test_support`, `benchmark_support` or
`fuzz_support`, declared once with `#[path]` in the module whose private state
it reaches. Keep helpers with the tests, prefer the production API and expose
only the internal hooks needed without changing production behavior.

For `PROOFS/` and `o-sfu-specs`:

- Prefix Kani harnesses with `proves_` under `#[cfg_attr(kani, kani::proof)]`.
  Keep a crate-local stub behind `#[cfg(all(not(kani), any(doc, specs)))]` for
  `kani::any`, `kani::assume` and `kani::cover` so `--cfg specs` Clippy checks
  proof bodies and `cargo doc` builds pages without Kani.
- Define reference model functions and `snapshot` on model types and group
  internal constants, drivers, generators and `cover` helpers in one inline
  `#[doc(hidden)] mod support` per chapter so `--document-private-items`
  rustdoc function lists show only `proves_` harnesses.
- Gate exhaustive finite-model proofs run by `cargo test` (and
  finite-model-only modules or helpers) on `#[cfg(any(test, doc))]` with
  `#[cfg_attr(test, test)]`. When a chapter also contains Kani harnesses, widen
  its module gate to `#[cfg(any(kani, doc, specs, test))]` and keep Kani-only
  items behind `#[cfg(any(kani, doc, specs))]`.

**Layout:**

```text
o-sfu/
|-- crates/transport/src/
|   |-- PROOFS/
|   |   `-- kani_stub.rs           (non-Kani stub for doc and specs builds)
|   |-- codec/
|   |   |-- vp8.rs                 (production)
|   |   |-- TESTS/
|   |   |   `-- vp8.rs             (unit tests)
|   |   `-- PROOFS/
|   |       `-- vp8.rs             (private-state specification and proof)
|   `-- worker/
|       |-- mod.rs                 (production)
|       `-- TESTS/
|           |-- mod.rs             (unit tests)
|           `-- test_support.rs    (hooks for test crates, behind a feature)
`-- tests/
    `-- proofs/                    (`o-sfu-specs` index and public-API proofs)
```

**Example:** `vp8.rs` links its test and proof modules without containing their
bodies. `worker/mod.rs` declares the hooks in `TESTS/test_support.rs` that
`o-sfu-core` and test crates reach through the `test-support` feature.

**Avoid**

```rust
// The cfg gate excludes verification from runtime builds but leaves it in this file.
#[cfg(test)]
mod tests {
    #[test]
    fn inline_test_body() {}
}

#[cfg(any(kani, doc, specs))]
mod proofs {
    #[cfg_attr(kani, kani::proof)]
    fn inline_proof_body() {}
}
```

**Prefer**

```rust
// Path modules retain private-item access without inline verification bodies.
#[cfg(any(kani, doc, specs))]
#[path = "PROOFS/vp8.rs"]
mod proofs;

#[cfg(test)]
#[path = "TESTS/vp8.rs"]
mod tests;

// Unit tests share the support that the feature exposes to other crates.
#[cfg(any(test, feature = "test-support"))]
#[path = "TESTS/test_support.rs"]
mod test_support;
```

**Rationale:** Separate files keep production modules focused and keep
verification scaffolding out of runtime code. This also allows easy exclusion
of tests and proofs when grepping files. Production builds enable no support
feature, `cfg(test)`, `cfg(fuzzing)`, `cfg(kani)`, `cfg(doc)` or `cfg(specs)`,
so a file's path tells whether it ships.
