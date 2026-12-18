use super::{Content, Hlc, Record};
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
