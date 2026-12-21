//! IO-free platform primitives shared across backend engines and contexts.

mod clock;

pub use clock::{Clock, SimClock};
