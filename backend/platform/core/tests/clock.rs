use pcode_backend_core::{Clock, SimClock};

#[test]
fn sim_clock_advance_saturates_without_wrapping_at_u64_max() {
    let clock = SimClock::new(u64::MAX - 5);
    let returned = clock.advance_ms(10);
    assert_eq!(returned, u64::MAX);
    assert_eq!(
        clock.now_ms(),
        u64::MAX,
        "stored timestamp must saturate at u64::MAX instead of wrapping"
    );

    let returned_again = clock.advance_ms(1);
    assert_eq!(returned_again, u64::MAX);
    assert_eq!(clock.now_ms(), u64::MAX);
}
