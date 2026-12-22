// Copyright (c) Pangrova contributors. All rights reserved.
// Licensed under the Apache License, Version 2.0.
#pragma once

#include <arrow/record_batch.h>
#include <arrow/result.h>

#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <vector>

namespace arrow { class MemoryPool; }
namespace arrow::io { class InputStream; class ReadableFile; }
namespace arrow::ipc { class RecordBatchStreamReader; }

namespace pangrova::resource {

// Worker-local pinned immutable object. The caller retains the object cache
// lease until this reader and its file handles have been destroyed.
struct TabularRangeFile {
  std::string local_path;
  uint64_t size_bytes;
  std::string sha256; // Raw 32-byte SHA-256 of the complete IPC stream.
  uint64_t row_count;
  uint64_t start_row;
  uint64_t stop_row;
};

// Preflight verifies every referenced object before any row is exposed. Reads
// keep a bounded number of verified file handles. For subsequent files we
// re-open and reverify the exact immutable receipt before decoding selected
// columns in the requested order without materializing the dataset in RAM.
// The cache supplies disk capacity/pinning, while the caller's Arrow pool owns
// all reader allocations and its task grant bounds Native memory.
class VerifiedTabularRangeReader final {
 public:
  static arrow::Result<std::unique_ptr<VerifiedTabularRangeReader>> open(
      std::vector<TabularRangeFile> objects,
      std::shared_ptr<arrow::Schema> source_schema,
      std::vector<std::string> projection,
      uint64_t expected_rows,
      uint64_t maximum_object_bytes,
      uint64_t maximum_batch_bytes,
      arrow::MemoryPool* pool,
      std::function<bool()> cancelled,
      std::vector<int> required_source_fields = {});

  ~VerifiedTabularRangeReader();
  VerifiedTabularRangeReader(const VerifiedTabularRangeReader&) = delete;
  VerifiedTabularRangeReader& operator=(const VerifiedTabularRangeReader&) = delete;

  const std::shared_ptr<arrow::Schema>& schema() const { return output_schema_; }
  // A null batch means exact EOF, not an empty or missing object.
  arrow::Result<std::shared_ptr<arrow::RecordBatch>> next(int64_t max_rows);

 private:
  struct OpenedFile {
    TabularRangeFile descriptor;
    std::shared_ptr<arrow::io::ReadableFile> file;
    // Discovered by full receipt preflight; dictionary-free native-endian
    // streams can start at the first selected complete batch message.
    int64_t selected_message_offset{0};
    uint64_t selected_message_row{0};
  };
  VerifiedTabularRangeReader(
      std::shared_ptr<arrow::Schema> source_schema, std::vector<int> included,
      std::vector<int> reorder, std::shared_ptr<arrow::Schema> output_schema,
      uint64_t maximum_batch_bytes, arrow::MemoryPool* pool,
      std::function<bool()> cancelled, std::vector<int> required_source_fields);

  arrow::Status live() const;
  arrow::Status verifyIdentity(const OpenedFile& object);
  arrow::Status verify(OpenedFile& object);
  arrow::Status validateBatch(const arrow::RecordBatch& batch,
      const std::vector<int>& included) const;
  arrow::Result<std::shared_ptr<arrow::ipc::RecordBatchStreamReader>> projectedReader(
      const OpenedFile& object) const;

  std::shared_ptr<arrow::Schema> source_schema_;
  std::vector<int> included_;
  std::vector<int> reorder_;
  std::vector<int> required_source_fields_;
  std::shared_ptr<arrow::Schema> output_schema_;
  const uint64_t maximum_batch_bytes_;
  arrow::MemoryPool* const pool_;
  std::function<bool()> cancelled_;
  std::vector<OpenedFile> files_;
  size_t current_file_{0};
  uint64_t object_position_{0};
  std::shared_ptr<arrow::ipc::RecordBatchStreamReader> current_reader_;
  std::shared_ptr<arrow::io::InputStream> current_message_stream_;
  std::shared_ptr<arrow::RecordBatch> pending_;
  int64_t pending_position_{0};
  int64_t pending_end_{0};
};

} // namespace pangrova::resource
