//! Historical V2 schema oracle; deliberately isolated from the official Lance15
//! Arrow59 cohort. No legacy Arrow array engine is linked into that graph.
#![cfg(test)]

#[path = "../../modern-catalog/src/arrow_fence_tests.rs"]
mod arrow_fence_tests;
#[path = "../../../src/reader_output.rs"]
mod reader_output;
#[path = "../../../src/semantic_schema.rs"]
mod semantic_schema;
#[path = "../../../src/semantic_schema_digest.rs"]
mod semantic_schema_digest;
