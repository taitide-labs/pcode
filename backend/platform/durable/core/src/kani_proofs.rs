use pcode_delta::Permutation;

use crate::{ConversationDocPolicy, LatestForkPolicy, RewindableForkPolicy, Seq};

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
