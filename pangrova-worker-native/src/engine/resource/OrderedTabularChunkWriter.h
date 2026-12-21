#pragma once

#include <arrow/ipc/writer.h>
#include <arrow/record_batch.h>

#include <cstdint>
#include <filesystem>
#include <functional>
#include <memory>
#include <vector>

namespace arrow { class MemoryPool; }
namespace pangrova::resource {
class BoundedTabularOutputStream;

inline constexpr uint64_t kTabularChunkMaximumBytes = 64ULL * 1024 * 1024 - 64ULL * 1024; // outer TaskReport headroom
inline constexpr uint32_t kTabularCohortMaximumObjects = 1024;
inline constexpr uint64_t kTabularCohortMaximumReportBytes = 4ULL * 1024 * 1024 - 64ULL * 1024; // outer TaskReport headroom

struct TabularChunk {
  std::string path;
  uint64_t size_bytes;
  uint64_t row_count;
  uint32_t ordinal;
};

// One work-unit cohort of independently readable, ordered IPC streams. Exact
// framing and EOS are counted before each write. No output is returned until
// every stream was successfully closed; the caller owns the private directory.
class OrderedTabularChunkWriter final {
 public:
  OrderedTabularChunkWriter(std::filesystem::path directory,
      std::shared_ptr<arrow::Schema> schema, arrow::MemoryPool* pool,
      uint64_t maximum_object_bytes, uint64_t maximum_total_bytes,
      uint32_t maximum_objects, std::function<bool()> cancelled,
      std::vector<int> required_source_fields = {});
  ~OrderedTabularChunkWriter();

  OrderedTabularChunkWriter(const OrderedTabularChunkWriter&) = delete;
  OrderedTabularChunkWriter& operator=(const OrderedTabularChunkWriter&) = delete;

  void append(const std::shared_ptr<arrow::RecordBatch>& batch);
  const std::vector<TabularChunk>& finish();

 private:
  void requireLive() const;
  void openChunk();
  void closeChunk();
  void writePayload(const arrow::ipc::IpcPayload& payload);
  uint64_t availablePayloadBytes() const;

  const std::filesystem::path directory_;
  const std::shared_ptr<arrow::Schema> schema_;
  const uint64_t maximum_object_bytes_;
  const uint64_t maximum_total_bytes_;
  const uint32_t maximum_objects_;
  const std::function<bool()> cancelled_;
  std::vector<int> required_source_fields_;
  arrow::ipc::IpcWriteOptions options_;
  arrow::ipc::IpcPayload schema_payload_;
  std::vector<TabularChunk> chunks_;
  std::shared_ptr<BoundedTabularOutputStream> sink_;
  std::filesystem::path current_path_;
  uint64_t current_rows_{0};
  uint64_t current_bytes_{0};
  uint64_t completed_bytes_{0};
  bool finished_{false};
  bool failed_{false};
};

}  // namespace pangrova::resource
