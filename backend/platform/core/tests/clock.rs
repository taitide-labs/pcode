use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use pcode_backend_core::{
    Clock, CounterOverflowError, MonotonicCounter, SimClock, WatchCancelHandle,
};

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

#[test]
fn monotonic_counter_checks_overflow() {
    let mut counter = MonotonicCounter::new(0);
    assert_eq!(counter.current(), 0);
    assert_eq!(counter.next_id(), Ok(1));
    assert_eq!(counter.next_id(), Ok(2));
    assert_eq!(counter.current(), 2);

    let mut at_max = MonotonicCounter::new(u64::MAX);
    assert_eq!(at_max.next_id(), Err(CounterOverflowError::Overflow));
    assert_eq!(at_max.current(), u64::MAX);
}

#[tokio::test]
async fn sim_clock_sleep_until_wakes_deterministically_on_advance_and_set() {
    let clock = Arc::new(SimClock::new(1_000));
    clock.sleep_until(1_000).await;
    clock.sleep_until(500).await;

    let woke_first = Arc::new(AtomicBool::new(false));
    let woke_second = Arc::new(AtomicBool::new(false));

    let c1 = Arc::clone(&clock);
    let w1 = Arc::clone(&woke_first);
    let t1 = tokio::spawn(async move {
        c1.sleep_until(2_000).await;
        w1.store(true, Ordering::SeqCst);
    });

    let c2 = Arc::clone(&clock);
    let w2 = Arc::clone(&woke_second);
    let t2 = tokio::spawn(async move {
        c2.sleep_until(3_500).await;
        w2.store(true, Ordering::SeqCst);
    });

    tokio::task::yield_now().await;
    clock.advance_ms(999);
    tokio::task::yield_now().await;
    assert!(
        !woke_first.load(Ordering::SeqCst),
        "waiter must not wake before deadline"
    );

    clock.advance_ms(1);
    t1.await.expect("first waiter joins");
    assert!(woke_first.load(Ordering::SeqCst));
    assert!(
        !woke_second.load(Ordering::SeqCst),
        "later waiter must still sleep"
    );

    let after_backward = clock.advance_to_ms(500);
    assert_eq!(after_backward, 2_000, "advance_to_ms must remain monotonic");

    clock.advance_to_ms(4_000);
    t2.await.expect("second waiter joins");
    assert!(woke_second.load(Ordering::SeqCst));
}

#[tokio::test]
async fn watch_cancel_handle_wakes_token_immediately() {
    let (handle, token) = WatchCancelHandle::pair();
    assert!(!handle.is_cancelled());
    assert!(!token.is_cancelled());

    let cloned = token.clone();
    let waiter = tokio::spawn(async move {
        cloned.cancelled().await;
        cloned.is_cancelled()
    });

    tokio::task::yield_now().await;
    assert!(!waiter.is_finished());

    handle.cancel();
    assert!(handle.is_cancelled());
    assert!(token.is_cancelled());
    let saw_cancelled = tokio::time::timeout(Duration::from_secs(1), waiter)
        .await
        .expect("cancel must wake immediately")
        .expect("waiter joins");
    assert!(saw_cancelled);

    token.cancelled().await;
}
