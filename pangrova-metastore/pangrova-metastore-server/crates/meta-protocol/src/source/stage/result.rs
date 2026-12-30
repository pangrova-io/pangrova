//! Bounded Worker-held result. No caller-provided SourceIdentity, slot START receipt or coordinator fence.
use crate::{command::InstantValue, index::Hash, storage::CodecError};
#[derive(Clone, Debug)]
pub struct OriginalStageResult {
    pub operation_id: Vec<u8>,
    pub execution_id: String,
    pub fingerprint: Hash,
    pub invocation: String,
    pub absolute_deadline: InstantValue,
    pub action: u32,
    pub ordinal: Option<u16>,
    pub response: Vec<u8>,
}
impl OriginalStageResult {
    pub fn validate(&self) -> Result<(), CodecError> {
        let maximum = match self.action {
            2 | 6 if self.ordinal.is_none() => 300 * 1024,
            4 | 5
                if self
                    .ordinal
                    .is_some_and(|v| usize::from(v) <= super::MAX_PREFIX) =>
            {
                4096
            }
            7 | 9 if self.ordinal.is_none() => 1024,
            _ => return Err(CodecError::Inconsistent),
        };
        if self.operation_id.len() != 32
            || self.operation_id.iter().all(|v| *v == 0)
            || self.fingerprint == [0; 32]
            || self.execution_id.trim().is_empty()
            || self.execution_id.len() > 128
            || self.invocation.trim().is_empty()
            || self.invocation.len() > 128
            || self.response.is_empty()
            || self.response.len() > maximum
        {
            return Err(CodecError::Bounds);
        }
        Ok(())
    }
}
