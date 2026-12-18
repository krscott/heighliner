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

[The merge proof](merge.rs) treats each (record key, HLC) pair as one map
key. Its value is the rank of the serialized content among the inputs. This
assumes that serialization is deterministic and equal keys for breaking ties
identify equal content. A tombstone participates like any other content.

For merges accepting all versions, Verus proves commutativity, associativity,
idempotence and stability under repeated delivery. Induction over a sequence
of keys shows that visiting every incoming version, in any order and with
possible repeats, implements the pointwise maximum.

Verus checks both levels of the [production map update](../src/record/update.rs)
using its standard BTreeMap contracts. Starting from valid maps with nonempty
records, insertion preserves those invariants and implements the flat update.
The proof assumes key ordering agrees with equality. It uses a numeric HLC
stand-in for the outer update and replaces each content with its rank. The
inner update is generic over ordered keys.

The actual merge loops, filtering, rejection count, JSON ordering and concrete
key implementations remain outside the proof. Keep the production property
tests to cover the connection between those loops and the model.
