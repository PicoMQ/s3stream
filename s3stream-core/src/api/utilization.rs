//! How busy a node is.

use crate::api::memory::Budget;

/// How much of what a node has is in use, in percent.
///
/// The host measures it and tells the engine. Work that can wait, such as
/// rewriting an object to drop a small part of it, is done only while the
/// node is under `Utilization::HALF`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord)]
pub struct Utilization(u8);

impl Utilization {
    pub const HALF: Self = Self(50);

    /// `percent` above 100 counts as 100.
    pub fn new(percent: u64) -> Self {
        Self(percent.min(100) as u8)
    }

    /// The share of a budget that is used. A budget without a limit is not
    /// used at all.
    pub fn of(budget: Budget) -> Self {
        match budget.limit {
            0 => Self(0),
            limit => Self::new(budget.used.saturating_mul(100) / limit),
        }
    }

    pub fn percent(self) -> u8 {
        self.0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn utilization_is_the_used_share_of_a_budget_and_never_above_all_of_it() {
        let of = |used, limit| Utilization::of(Budget { used, limit }).percent();

        assert_eq!(of(0, 100), 0);
        assert_eq!(of(49, 100), 49);
        assert_eq!(of(1, 3), 33);
        assert_eq!(of(300, 100), 100);
        assert_eq!(of(5, 0), 0);
        assert!(Utilization::new(49) < Utilization::HALF);
        assert!(Utilization::new(50) >= Utilization::HALF);
    }
}
