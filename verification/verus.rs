use vstd::prelude::*;

#[path = "../src/hlc/step.rs"]
mod step;

verus! {
fn observe_then_tick(last: step::Reading, seen: step::Reading, now: u64) {
    let r = step::tick(step::observe(last, seen), now);
    if last != (u64::MAX, u32::MAX) && seen != (u64::MAX, u32::MAX) {
        assert(r.0 > last.0 || (r.0 == last.0 && r.1 > last.1));
        assert(r.0 > seen.0 || (r.0 == seen.0 && r.1 > seen.1));
    }
}
}
