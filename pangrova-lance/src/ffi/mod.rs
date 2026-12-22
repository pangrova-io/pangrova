//! C ABI implementations. The external interface is include/lance_c_ffi.h.

#[cfg(feature = "native-read-abi")]
#[macro_use]
pub(crate) mod guard;

#[cfg(all(feature = "native-read-abi", feature = "staged-writer"))]
pub(crate) mod physical_writer;

#[cfg(feature = "official-candidate")]
pub(crate) mod realtime_memwal;

#[cfg(feature = "official-candidate")]
pub(crate) mod realtime_initialization;

#[cfg(feature = "official-candidate")]
pub(crate) mod blob_stage_lease;

#[cfg(feature = "native-read-abi")]
pub(crate) mod reader;

#[cfg(feature = "native-read-abi")]
pub(crate) mod partition_plan;

#[cfg(feature = "official-candidate")]
pub(crate) mod selected_reader;

#[cfg(feature = "official-candidate")]
pub(crate) mod compaction;

#[cfg(feature = "official-candidate")]
pub(crate) mod ordinary_file;

#[cfg(feature = "official-candidate")]
pub(crate) mod initial_publication;

#[cfg(feature = "native-read-abi")]
#[cfg_attr(not(any(test, feature = "qualification")), allow(dead_code))]
pub(crate) mod s3_read;

#[cfg(feature = "native-read-abi")]
pub(crate) mod storage;

#[cfg(feature = "native-read-abi")]
pub(crate) mod ordinary_reader;

#[cfg(all(feature = "managed-dataset-abi", feature = "staged-writer"))]
pub(crate) mod dataset_writer;

#[cfg(all(feature = "managed-dataset-abi", feature = "staged-writer"))]
pub(crate) mod source_cleanup;

#[cfg(feature = "official-candidate")]
pub(crate) mod row_delete;

#[cfg(feature = "official-candidate")]
pub(crate) mod schema_evolution;

#[cfg(feature = "official-candidate")]
pub(crate) mod blob;

#[cfg(feature = "native-read-abi")]
pub(crate) mod artifact_storage;

#[cfg(feature = "native-read-abi")]
pub(crate) mod source_version;

#[cfg(feature = "native-read-abi")]
pub(crate) fn set_last_error(error: &str) { reader::set_error(error.to_owned()); }
#[cfg(all(feature = "native-read-abi", feature = "staged-writer"))]
pub(crate) fn physical_writer_runtime() -> Result<std::sync::Arc<tokio::runtime::Runtime>, String> {
    reader::runtime()
}
#[cfg(all(feature = "native-read-abi", feature = "staged-writer"))]
pub(crate) use storage::{LanceCStorage, LanceCBuffer, into_c_buffer};
#[cfg(all(feature = "native-read-abi", feature = "staged-writer"))]
pub(crate) use crate::write::write_identity::{parse_required_string, parse_task_attempt};
