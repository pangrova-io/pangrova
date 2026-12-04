//! Canonical identity shared by both Dataset and physical writes.
use crate::canonical::pangrova::protocol::v2::TaskAttemptId;

impl TaskAttemptId {
    pub(crate) fn validate(&self) -> Result<(), String> {
        let owner = self
            .execution_owner
            .as_ref()
            .ok_or_else(|| "task_attempt.execution_owner must be present".to_owned())?;
        if self.query_or_job_id.trim().is_empty()
            || self.task_id.trim().is_empty()
            || self.stage_id < 0
            || self.partition_id < 0
            || self.plan_epoch == 0
            || self.fencing_token == 0
            || self.control_epoch == 0
            || owner.owner_id.trim().is_empty()
            || owner.owner_incarnation.trim().is_empty()
            || owner.fencing_token == 0
        {
            return Err("task_attempt is incomplete or unfenced".to_owned());
        }
        Ok(())
    }
}

pub(crate) fn hex_digest(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut output = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        output.push(HEX[(byte >> 4) as usize] as char);
        output.push(HEX[(byte & 0x0f) as usize] as char);
    }
    output
}
