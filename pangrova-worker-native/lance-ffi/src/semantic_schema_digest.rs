//! Shared official Arrow IPC identity primitive. Each versioned identity
//! compiles this source against its own independently locked Arrow cohort.
use arrow_ipc::writer::{DictionaryTracker, IpcDataGenerator, IpcWriteOptions};
use arrow_schema::Schema;
use sha2::{Digest, Sha256};

pub(crate) fn digest(schema: &Schema, domain: &[u8]) -> [u8; 32] {
    let message = IpcDataGenerator::default().schema_to_bytes_with_dictionary_tracker(
        schema,
        &mut DictionaryTracker::new(false),
        &IpcWriteOptions::default(),
    );
    let mut digest = Sha256::new();
    digest.update(domain);
    digest.update(&message.ipc_message);
    digest.finalize().into()
}
