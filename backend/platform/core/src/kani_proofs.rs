use crate::{Clock, MonotonicCounter, SimClock};

#[kani::proof]
#[kani::unwind(2)]
fn sim_clock_advance_is_monotonic_and_matches_stored_value() {
    let start: u64 = kani::any();
    let delta: u64 = kani::any();
    let clock = SimClock::new(start);
    let returned = clock.advance_ms(delta);
    let stored = clock.now_ms();
    assert_eq!(returned, stored);
    assert!(stored >= start);
    assert_eq!(stored, start.saturating_add(delta));
}

#[kani::proof]
fn monotonic_counter_strictly_increases_and_errors_at_max() {
    let start: u64 = kani::any();
    let mut counter = MonotonicCounter::new(start);
    match counter.next_id() {
        Ok(next) => {
            assert!(start < u64::MAX);
            assert_eq!(next, start + 1);
            assert_eq!(counter.current(), next);
        }
        Err(_) => {
            assert_eq!(start, u64::MAX);
            assert_eq!(counter.current(), u64::MAX);
        }
    }
}
