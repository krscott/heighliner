# Verification

## Hybrid logical clock

The clock proof uses the transitions in [step.rs](../src/hlc/step.rs).
It checks the maximum of two readings, the exact tick result, and strict
progress past both inputs unless either is already `(u64::MAX, u32::MAX)`.
At exhaustion the counter returns to zero and the wall time saturates.
The proofs cover one observe/tick pair with arbitrary inputs. Node identity,
clock persistence and the conversion to and from timestamps remain outside
the proofs.

Run each command from the repository root with the standalone
verifier on PATH. Verus is not needed for normal builds.

```sh
verus --crate-type lib --no-external-by-default verification/verus.rs
```

- [Verus 0.2026.12.13.c2ee748](https://github.com/verus-lang/verus/releases/tag/release/0.2026.12.13.c2ee748)
  uses Rust 1.100.1. The contracts on the transitions are enabled by Verus.

## Record merging

```sh
verus --crate-type lib --no-external-by-default verification/merge.rs
```

[The proof](merge.rs) models each record as a map from clock readings to
the ranks of serialized contents. Missing records have empty maps. The
greatest rank wins a collision, including when a tombstone participates.
This rule is commutative, associative and idempotent.

Verus checks the [production loops and updates](../src/record/update.rs)
using its standard BTreeMap contracts. For valid stores and a predicate that
accepts every version, the loops terminate, preserve nonempty records and
implement the merge rule for every record. Both loop invariants track the
entries remaining in the iterator.

The traversal uses numeric stand-ins for record keys and clock readings.
It assumes cloning preserves values, key ordering agrees with equality,
and serialized content has a deterministic order with equal tie-break keys
identifying equal content. The Rust tests cover the concrete types, JSON
serialization, and filters that can reject versions. In particular, the proof
does not cover the clock drift filter in `ConfigDb::merge` or its rejection count.
