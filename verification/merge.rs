#![feature(proc_macro_hygiene)]
//! Each record is a map from clock readings to the ranks of serialized contents.
//! Missing records have empty maps. The merge laws apply independently to each row.
use std::collections::BTreeMap;
use vstd::prelude::*;
use vstd::std_specs::btree::btree_map_inv;

#[path = "../src/record/update.rs"]
mod update;

verus! {

#[derive(Clone)]
struct Content { rank: usize }
type Hlc = u64;
type RecordKey = u32;
struct Record { versions: BTreeMap<Hlc, Content> }

spec fn ranks<K>(m: &BTreeMap<K, Content>) -> Map<K, int> {
    Map::new(m@.dom(), |k: K| m@[k].rank as int)
}

impl Content {
    fn tie_break_key(&self) -> (r: usize)
        ensures r == self.rank,
    { self.rank }
}

type Versions<K> = Map<K, int>;

spec fn winner(a: Option<int>, b: Option<int>) -> Option<int> {
    match (a, b) {
        (Some(x), Some(y)) => if y > x { b } else { a },
        (None, _) => b,
        (_, None) => a,
    }
}

spec fn lookup<K>(s: Versions<K>, k: K) -> Option<int> {
    if s.contains_key(k) { Some(s[k]) } else { None }
}

spec fn merge<K>(a: Versions<K>, b: Versions<K>) -> Versions<K> {
    Map::new(
        a.dom().union(b.dom()),
        |k: K| winner(lookup(a, k), lookup(b, k)).unwrap(),
    )
}

proof fn laws<K>(a: Versions<K>, b: Versions<K>, c: Versions<K>)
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
spec fn insert<K>(s: Versions<K>, k: K, v: int) -> Versions<K> {
    s.insert(k, winner(lookup(s, k), Some(v)).unwrap())
}

// Each record has at least one retained version.
spec fn valid<K: Ord>(m: &BTreeMap<K, Record>) -> bool {
    btree_map_inv(m) && forall|k: K| #[trigger] m@.contains_key(k) ==> (
        btree_map_inv(&m@[k].versions) && !m@[k].versions@.dom().is_empty())
}

spec fn row<K>(m: &BTreeMap<K, Record>, k: K) -> Versions<Hlc> {
    if m@.contains_key(k) { ranks(&m@[k].versions) } else { Map::empty() }
}

spec fn updated<K>(before: &BTreeMap<K, Record>, after: &BTreeMap<K, Record>,
                   key: K, hlc: Hlc, rank: int) -> bool {
    &&& after@.dom() =~= before@.dom().insert(key)
    &&& row(after, key) =~= insert(row(before, key), hlc, rank)
    &&& forall|k: K| k != key ==> #[trigger] row(after, k) == row(before, k)
}

type Records = BTreeMap<RecordKey, Record>;

spec fn done(a: &Records, b: &Records, dst: &Records) -> bool {
    forall|k: RecordKey| #[trigger] row(dst, k) =~= merge(row(a, k), row(b, k))
}

spec fn pending<K,V>(m: &BTreeMap<K,V>, rest: Seq<(&K,&V)>, k: K) -> bool {
    m@.contains_key(k) && rest.contains((&k, &m@[k]))
}

spec fn sound<K,V>(m: &BTreeMap<K,V>, rest: Seq<(&K,&V)>) -> bool {
    rest.no_duplicates() && forall|i:int| #![trigger rest[i]] 0 <= i < rest.len() ==> (
        m@.contains_key(*rest[i].0) && m@[*rest[i].0] == *rest[i].1)
}

// Rows still in the iterator are unchanged. All other rows are merged.
spec fn outer(a: &Records, b: &Records, dst: &Records, rest: Seq<(&RecordKey,&Record)>) -> bool {
    &&& sound(b, rest)
    &&& forall|k: RecordKey| #[trigger] row(dst, k) =~= if pending(b, rest, k) {
        row(a, k)
    } else { merge(row(a, k), row(b, k)) }
}
// Within the current row, exclude versions still in the iterator.
spec fn inner(a: &Records, b: &Records, dst: &Records, rest: Seq<(&RecordKey,&Record)>,
              key: RecordKey, vs: Seq<(&Hlc,&Content)>) -> bool {
    &&& sound(&b@[key].versions, vs)
    &&& forall|k: RecordKey| k != key ==> #[trigger] row(dst, k) =~= if pending(b, rest, k) {
        row(a, k)
    } else { merge(row(a, k), row(b, k)) }
    &&& row(dst,key) =~= merge(row(a,key), row(b,key).restrict(
        row(b,key).dom().filter(|h: Hlc| !pending(&b@[key].versions, vs, h))))

}
}

verus! {
pub(crate) broadcast proof fn advance<K,V>(s: Seq<(&K,&V)>)
    requires s.len() > 0, s.no_duplicates(),
    ensures
        (#[trigger] s.drop_first()).no_duplicates(),
        !s.drop_first().contains(s[0]),
        forall|x: (&K,&V)| #[trigger] s.contains(x) == (x == s[0] || s.drop_first().contains(x)),
{
    let t = s.drop_first();
    assert forall|x: (&K,&V)| s.contains(x) == (x == s[0] || t.contains(x)) by {
        if s.contains(x) {
            let i = s.index_of(x);
            if i != 0 { assert(t[i-1] == x); }
        }
        if t.contains(x) { assert(s[t.index_of(x)+1] == x); }
    }
    if t.contains(s[0]) { assert(s[t.index_of(s[0])+1] == s[0]); }
    assert forall|i:int,j:int| 0 <= i < j < t.len() implies t[i] != t[j] by {
        assert(s[i+1] != s[j+1]);
    }
}
}

verus! {
fn merge_all(dst: &mut Records, src: &Records)
    requires valid(old(dst)), valid(src),
    ensures valid(final(dst)), done(old(dst), src, final(dst)),
{
    update::merge(dst, src, |_h: &Hlc| -> (b: bool) ensures b, { true });
}
}
