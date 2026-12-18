# Verification

Run `just verify` from the development shell on x86_64 Linux. Nix supplies
[Verus and its matching Rust libraries](../nix/verus.nix) on demand.
Normal builds do not require Verus.

To upgrade, replace the `verus-bin` URL in [flake.nix](../flake.nix) with
the new [x86 Linux release](https://github.com/verus-lang/verus/releases)
ZIP URL, keeping the `tarball+` prefix. Run `nix flake lock` and `just verify`.
The release specifies its Rust version. If the pinned overlay lacks that
version, run `nix flake update rust-overlay` and retry verification.

## Hybrid logical clock

The clock proof uses the transitions in [step.rs](../src/hlc/step.rs).
It checks the maximum of two readings, the exact tick result, and strict
progress past both inputs unless either is already `(u64::MAX, u32::MAX)`.
At exhaustion the counter returns to zero and the wall time saturates.
The proofs cover one observe/tick pair with arbitrary inputs. Node identity,
clock persistence and the conversion to and from timestamps remain outside
the proofs.

## Record merging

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
