//! The original Native scope client now comes from the shared filesystem
//! crate, not from a table-format-specific transport implementation.
#[cfg(test)]
pub(crate) use pangrova_native_filesystem::s3_http_client as client;
