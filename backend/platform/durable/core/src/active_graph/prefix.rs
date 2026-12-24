#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum PrefixCommitOutcome {
    AllStored { stored: usize },
    PrefixStoredAndPoisoned { stored: usize, refused_at: usize },
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Hash)]
pub struct PrefixDurabilityState {
    pub durable_seq: u64,
    pub poisoned: bool,
    pub published_count: usize,
}

impl PrefixDurabilityState {
    pub fn apply_group(&mut self, batch_valid: &[bool]) -> PrefixCommitOutcome {
        if self.poisoned {
            return PrefixCommitOutcome::PrefixStoredAndPoisoned {
                stored: 0,
                refused_at: 0,
            };
        }
        let mut stored = 0usize;
        for (idx, &is_valid) in batch_valid.iter().enumerate() {
            if !is_valid {
                self.poisoned = true;
                return PrefixCommitOutcome::PrefixStoredAndPoisoned {
                    stored,
                    refused_at: idx,
                };
            }
            let Some(next_seq) = self.durable_seq.checked_add(1) else {
                self.poisoned = true;
                return PrefixCommitOutcome::PrefixStoredAndPoisoned {
                    stored,
                    refused_at: idx,
                };
            };
            self.durable_seq = next_seq;
            self.published_count = self.published_count.saturating_add(1);
            stored = stored.saturating_add(1);
        }
        PrefixCommitOutcome::AllStored { stored }
    }
}
