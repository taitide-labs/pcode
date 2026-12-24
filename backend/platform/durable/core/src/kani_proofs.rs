use pcode_delta::Permutation;

use crate::{
    ConversationDocPolicy, LatestForkPolicy, PrefixCommitOutcome, PrefixDurabilityState,
    RewindableForkPolicy, Seq,
};

#[kani::proof]
#[kani::unwind(5)]
fn verify_permutation_bijection_exactness() {
    let a: usize = kani::any();
    let b: usize = kani::any();
    let c: usize = kani::any();
    kani::assume(a <= 3 && b <= 3 && c <= 3);
    let valid = Permutation::is_valid_bijection(&[a, b, c]);
    let expected = a < 3 && b < 3 && c < 3 && a != b && a != c && b != c;
    assert_eq!(valid, expected);
}

#[kani::proof]
fn verify_deferred_commit_policy_strictly_matches_latest_initial() {
    let is_latest: bool = kani::any();
    let fork_sel: u8 = kani::any();
    kani::assume(fork_sel <= 2);

    let policy = if is_latest {
        if fork_sel == 0 {
            ConversationDocPolicy::Latest {
                fork: LatestForkPolicy::Initial,
            }
        } else {
            ConversationDocPolicy::Latest {
                fork: LatestForkPolicy::Current,
            }
        }
    } else {
        let fork = match fork_sel {
            0 => RewindableForkPolicy::Initial,
            1 => RewindableForkPolicy::Current,
            _ => RewindableForkPolicy::AsOf,
        };
        ConversationDocPolicy::Rewindable { fork }
    };

    let expected = is_latest && fork_sel == 0;
    assert_eq!(policy.allows_deferred(), expected);
}

#[kani::proof]
fn verify_seq_next_strictly_monotonic_below_max() {
    let raw: u64 = kani::any();
    kani::assume(raw >= 1 && raw < u64::MAX);
    if let Some(seq) = Seq::new(raw) {
        let Some(next) = seq.checked_next() else {
            return;
        };
        assert!(next > seq);
        assert_eq!(next.get(), raw + 1);
    }
}

#[kani::proof]
#[kani::unwind(5)]
fn verify_prefix_durability_group_equivalence() {
    let b0: bool = kani::any();
    let b1: bool = kani::any();
    let b2: bool = kani::any();
    let start_seq: u64 = kani::any();
    kani::assume(start_seq <= u64::MAX - 4);

    let mut group_state = PrefixDurabilityState {
        durable_seq: start_seq,
        poisoned: false,
        published_count: 0,
    };
    let group_out = group_state.apply_group(&[b0, b1, b2]);

    let mut step_state = PrefixDurabilityState {
        durable_seq: start_seq,
        poisoned: false,
        published_count: 0,
    };
    let mut step_stored = 0usize;
    let mut first_refused = None;
    for (idx, &valid) in [b0, b1, b2].iter().enumerate() {
        match step_state.apply_group(&[valid]) {
            PrefixCommitOutcome::AllStored { stored } => step_stored += stored,
            PrefixCommitOutcome::PrefixStoredAndPoisoned { .. } => {
                first_refused = Some(idx);
                break;
            }
        }
    }

    assert_eq!(group_state, step_state);
    match first_refused {
        None => assert_eq!(
            group_out,
            PrefixCommitOutcome::AllStored {
                stored: step_stored
            }
        ),
        Some(refused_at) => assert_eq!(
            group_out,
            PrefixCommitOutcome::PrefixStoredAndPoisoned {
                stored: step_stored,
                refused_at
            }
        ),
    }
}
