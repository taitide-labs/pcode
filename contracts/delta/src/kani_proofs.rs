//! Bounded formal verification harnesses for `pcode-delta` executed with `cargo kani`.

use crate::Permutation;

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
