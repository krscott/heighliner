use super::{Content, Hlc, Record, RecordKey};
use std::collections::BTreeMap;

#[cfg(verus_keep_ghost)]
use vstd::{laws_cmp::*, prelude::*, std_specs::btree::*};

#[cfg_attr(verus_keep_ghost, verus_spec(
    requires btree_map_inv(old(map)), obeys_cmp::<K>(), obeys_cmp_concrete_eq::<K>(),
    ensures btree_map_inv(final(map)),
        super::ranks(final(map)) == super::insert(super::ranks(old(map)), key, incoming.rank as int),
))]
fn insert_version<K: Ord>(map: &mut BTreeMap<K, Content>, key: K, incoming: Content) {
    match map.get_mut(&key) {
        Some(current) => {
            if incoming.tie_break_key() > current.tie_break_key() {
                *current = incoming;
            }
        }
        None => {
            map.insert(key, incoming);
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(
    requires super::valid(old(map)), obeys_cmp::<K>(), obeys_cmp_concrete_eq::<K>(),
    ensures super::valid(final(map)),
        super::updated(old(map), final(map), key, hlc, content.rank as int),
))]
pub(super) fn insert<K: Ord>(map: &mut BTreeMap<K, Record>, key: K, hlc: Hlc, content: Content) {
    match map.get_mut(&key) {
        Some(record) => insert_version(&mut record.versions, hlc, content),
        None => {
            let mut versions = BTreeMap::new();
            versions.insert(hlc, content);
            map.insert(key, Record { versions });
        }
    }
}

#[cfg(verus_keep_ghost)]
use vstd::std_specs::iter::IteratorSpec;
#[cfg(verus_keep_ghost)]
vstd::prelude::verus! { broadcast use super::advance; }

#[allow(clippy::while_let_on_iterator)] // The loop invariants refer to the remaining entries.
#[cfg_attr(verus_keep_ghost, verifier::loop_isolation(false))]
#[cfg_attr(verus_keep_ghost, verus_spec(
    r =>
    requires super::valid(old(dst)), super::valid(src),
        forall|h: &Hlc| #[trigger] accept.requires((h,)),
        forall|h: &Hlc, b: bool| #[trigger] accept.ensures((h,), b) ==> b,
    ensures super::valid(final(dst)), r == 0, super::done(old(dst), src, final(dst)),
))]
pub(super) fn merge(
    dst: &mut BTreeMap<RecordKey, Record>,
    src: &BTreeMap<RecordKey, Record>,
    accept: impl Fn(&Hlc) -> bool,
) -> usize {
    let mut rejected = 0;
    let mut records = src.iter();
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant super::valid(dst), rejected == 0,
            super::outer(old(dst), src, dst, records.remaining()),
        decreases records.remaining().len(),
    ))]
    while let Some((key, record)) = records.next() {
        let mut versions = record.versions.iter();
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant super::valid(dst), rejected == 0,
                super::inner(old(dst), src, dst, records.remaining(), *key, versions.remaining()),
            decreases versions.remaining().len(),
        ))]
        while let Some((hlc, content)) = versions.next() {
            if accept(hlc) {
                insert(dst, key.clone(), hlc.clone(), content.clone());
            } else {
                rejected += 1;
            }
        }
    }
    rejected
}
