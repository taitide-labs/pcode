use crate::{ModelCost, PicoUsd, Seq};

#[kani::proof]
fn kani_seq_checked_next_is_strictly_increasing_or_none_at_max() {
    let raw: u64 = kani::any();
    if let Some(seq) = Seq::new(raw) {
        match seq.checked_next() {
            Some(next) => {
                assert!(next > seq, "checked_next must be strictly greater than seq");
                assert!(next.get() == raw + 1, "checked_next must increment by 1");
            }
            None => assert!(
                raw == u64::MAX,
                "checked_next returns None only at u64::MAX"
            ),
        }
    } else {
        assert!(raw == 0, "Seq::new returns None only for zero");
    }
}

#[kani::proof]
fn kani_pico_usd_checked_add_no_overflow() {
    let a: u64 = kani::any();
    let b: u64 = kani::any();
    let pa = PicoUsd::from_pico(a);
    let pb = PicoUsd::from_pico(b);
    match pa.checked_add(pb) {
        Some(sum) => {
            assert!(
                sum.as_pico() >= a,
                "checked_add sum must not wrap below lhs"
            );
            assert!(
                sum.as_pico() >= b,
                "checked_add sum must not wrap below rhs"
            );
            assert!(
                sum.as_pico() - a == b,
                "checked_add must be exact inverse of subtraction"
            );
        }
        None => {
            assert!(
                a > u64::MAX - b,
                "checked_add returns None only on true u64 overflow"
            );
        }
    }
}

#[kani::proof]
fn kani_model_cost_add_assign_provider_flag_identity() {
    let provider_a: bool = kani::any();
    let provider_b: bool = kani::any();
    let non_zero_a: u64 = kani::any();
    let non_zero_b: u64 = kani::any();
    kani::assume(non_zero_a > 0 && non_zero_b > 0);

    let mut acc = ModelCost::default();
    let first = ModelCost {
        total: PicoUsd::from_pico(non_zero_a),
        total_from_provider: provider_a,
        ..ModelCost::default()
    };
    acc += first;
    assert!(
        acc.total_from_provider == provider_a,
        "adding into default zero preserves rhs total_from_provider"
    );

    let second = ModelCost {
        total: PicoUsd::from_pico(non_zero_b),
        total_from_provider: provider_b,
        ..ModelCost::default()
    };
    acc += second;
    assert!(
        acc.total_from_provider == (provider_a && provider_b),
        "combining two non-zero costs requires both totals to come from provider"
    );
}
