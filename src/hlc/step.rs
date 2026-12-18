//! Clock transitions on (wall milliseconds, logical counter).

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub type Reading = (u64, u32);

#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    ensures
        r == last || r == seen,
        r.0 > last.0 || (r.0 == last.0 && r.1 >= last.1),
        r.0 > seen.0 || (r.0 == seen.0 && r.1 >= seen.1),
))]
pub fn observe(last: Reading, seen: Reading) -> Reading {
    last.max(seen)
}

#[cfg_attr(verus_keep_ghost, verus_spec(r =>
    ensures
        r.0 >= now,
        last != (u64::MAX, u32::MAX) ==>
            r.0 > last.0 || (r.0 == last.0 && r.1 > last.1),
        now > last.0 ==> r == (now, 0u32),
        now <= last.0 && last.1 < u32::MAX ==>
            r.0 == last.0 && r.1 == last.1 + 1,
        now <= last.0 && last.1 == u32::MAX ==>
            r.0 == (if last.0 == u64::MAX { last.0 as int } else { last.0 + 1 }) && r.1 == 0,
))]
pub fn tick(last: Reading, now: u64) -> Reading {
    let (wall, counter) = last;
    if now > wall {
        (now, 0)
    } else {
        match counter.checked_add(1) {
            Some(next) => (wall, next),
            None => (wall.saturating_add(1), 0),
        }
    }
}
