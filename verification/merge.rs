//! View a store as a map from (record key, HLC) to the rank of its serialized
//! content. Ranks preserve the order of distinct tie-break keys in the inputs.
use std::collections::BTreeMap;
use vstd::prelude::*;
use vstd::std_specs::btree::btree_map_inv;

#[path = "../src/record/update.rs"]
mod update;

verus! {

struct Content { rank: usize }
type Hlc = u64;
struct Record { versions: BTreeMap<Hlc, Content> }

spec fn ranks<K>(m: &BTreeMap<K, Content>) -> Map<K, int> {
    Map::new(m@.dom(), |k: K| m@[k].rank as int)
}

impl Content {
    fn tie_break_key(&self) -> (r: usize)
        ensures r == self.rank,
    { self.rank }
}

type Store<K> = Map<K, int>;

spec fn winner(a: Option<int>, b: Option<int>) -> Option<int> {
    match (a, b) {
        (Some(x), Some(y)) => if y > x { b } else { a },
        (None, _) => b,
        (_, None) => a,
    }
}

spec fn lookup<K>(s: Store<K>, k: K) -> Option<int> {
    if s.contains_key(k) { Some(s[k]) } else { None }
}

spec fn merge<K>(a: Store<K>, b: Store<K>) -> Store<K> {
    Map::new(
        a.dom().union(b.dom()),
        |k: K| winner(lookup(a, k), lookup(b, k)).unwrap(),
    )
}

proof fn laws<K>(a: Store<K>, b: Store<K>, c: Store<K>)
    ensures
        merge(a, b) == merge(b, a),
        merge(merge(a, b), c) == merge(a, merge(b, c)),
        merge(a, a) == a,
        merge(merge(a, b), b) == merge(a, b),
{
    assert(merge(a, b) =~= merge(b, a));
    assert(merge(a, a) =~= a);
    assert(merge(merge(a, b), c) =~= merge(a, merge(b, c)));
    assert(merge(merge(a, b), b) =~= merge(a, b));
}

// One accepted insertion, including the vacant case.
spec fn insert<K>(s: Store<K>, k: K, v: int) -> Store<K> {
    s.insert(k, winner(lookup(s, k), Some(v)).unwrap())
}

// Flatten the nested record/version traversal into a sequence of keys.
spec fn apply<K>(a: Store<K>, b: Store<K>, keys: Seq<K>) -> Store<K>
    decreases keys.len(),
{
    if keys.len() == 0 { a }
    else { insert(apply(a, b, keys.drop_last()), keys.last(), b[keys.last()]) }
}

proof fn traversal<K>(a: Store<K>, b: Store<K>, keys: Seq<K>)
    requires keys.to_set() == b.dom(),
    ensures apply(a, b, keys) == merge(a, b),
{
    prefix(a, b, keys);
    assert(b.restrict(keys.to_set()) =~= b);
}

proof fn prefix<K>(a: Store<K>, b: Store<K>, keys: Seq<K>)
    requires keys.to_set().subset_of(b.dom()),
    ensures apply(a, b, keys) == merge(a, b.restrict(keys.to_set())),
    decreases keys.len(),
{
    if keys.len() == 0 {
        assert(a =~= merge(a, b.restrict(keys.to_set())));
    } else {
        let rest = keys.drop_last();
        let k = keys.last();
        assert(keys == rest.push(k));
        assert(keys.to_set() =~= rest.to_set().insert(k));
        prefix(a, b, rest);
        assert(insert(apply(a, b, rest), k, b[k]) =~= merge(a, b.restrict(keys.to_set())));
    }
}

// Each record has at least one retained version.
spec fn valid<K: Ord>(m: &BTreeMap<K, Record>) -> bool {
    btree_map_inv(m) && forall|k: K| #[trigger] m@.contains_key(k) ==> (
        btree_map_inv(&m@[k].versions) && !m@[k].versions@.dom().is_empty())
}

spec fn row<K>(m: &BTreeMap<K, Record>, k: K) -> Store<Hlc> {
    if m@.contains_key(k) { ranks(&m@[k].versions) } else { Map::empty() }
}

spec fn updated<K>(before: &BTreeMap<K, Record>, after: &BTreeMap<K, Record>,
                   key: K, hlc: Hlc, rank: int) -> bool {
    &&& after@.dom() =~= before@.dom().insert(key)
    &&& row(after, key) =~= insert(row(before, key), hlc, rank)
    &&& forall|k: K| k != key ==> #[trigger] row(after, k) == row(before, k)
}

// Relate a nested map to the flat store without constructing a second map.
spec fn represents<K>(m: &BTreeMap<K, Record>, s: Store<(K, Hlc)>) -> bool {
    forall|k: K, h: Hlc| #[trigger] lookup(s, (k, h)) == lookup(row(m, k), h)
}

proof fn empty_store<K: Ord>(m: &BTreeMap<K, Record>)
    requires btree_map_inv(m), m@ == Map::empty(),
    ensures valid(m), represents(m, Map::empty()),
{}

proof fn update_refines_insert<K>(
    before: &BTreeMap<K, Record>, after: &BTreeMap<K, Record>,
    s: Store<(K, Hlc)>, key: K, hlc: Hlc, rank: int,
)
    requires represents(before, s), updated(before, after, key, hlc, rank),
    ensures represents(after, insert(s, (key, hlc), rank)),
{
    let next = insert(s, (key, hlc), rank);
    assert forall|k: K, h: Hlc| #[trigger] lookup(next, (k, h)) == lookup(row(after, k), h) by {
        assert(lookup(s, (k, h)) == lookup(row(before, k), h));
        if k == key && h == hlc {
            assert(lookup(next, (k, h)) == winner(lookup(s, (k, h)), Some(rank)));
        } else {
            assert(lookup(next, (k, h)) == lookup(s, (k, h)));
            assert(lookup(row(after, k), h) == lookup(row(before, k), h));
        }
    }
}
}
