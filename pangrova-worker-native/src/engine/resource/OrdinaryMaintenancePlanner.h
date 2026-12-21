#pragma once

#include <array>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <vector>

namespace pangrova::resource {

// Metadata-only run planning. The engine boundary carries immutable source and
// receipt bytes and precise budgets; SDK handles and provider types stay in the
// format implementation.
struct OrdinaryMaintenancePlanningOptions {
  uint64_t row_bound;
  uint64_t metadata_bytes;
  uint64_t decoded_bytes;
  uint64_t target_rows;
  uint64_t rows_per_group;
  uint64_t max_file_bytes;
  uint64_t min_file_bytes;
  uint64_t batch_rows;
  uint64_t io_buffer_bytes;
  uint64_t data_cache_bytes;
  uint64_t max_source_fragments;
  uint64_t max_source_rows;
  uint64_t max_source_bytes;
  uint32_t deletion_threshold_bits;
};

// Typed locator metadata from the existing independently authenticated planning owner.
struct RecordedBTreePlanningSource {
  std::array<uint8_t, 16> contributor;
  int32_t field_id;
  std::array<uint8_t, 32> membership_sha256;
};

class OrdinaryMaintenancePlanner {
 public:
  struct Summary {
    std::array<uint8_t, 32> plan_sha256;
    uint64_t groups;
    std::optional<RecordedBTreePlanningSource> btree;
  };
  struct Group {
    std::array<uint8_t, 32> plan_sha256, sdk_task_sha256, input_inventory_sha256;
    uint64_t ordinal, input_files, input_bytes, physical_rows;
  };

  virtual ~OrdinaryMaintenancePlanner() = default;
  virtual void prepare() = 0;
  virtual Summary summary() const = 0;
  virtual Group group(size_t ordinal) const = 0;
  virtual void cancel() const = 0;
  virtual void close() = 0;
};

// Factory implemented by the original format owner. No format SDK or provider
// object is exposed to JNI.
std::unique_ptr<OrdinaryMaintenancePlanner> openLanceOrdinaryMaintenancePlanner(
    std::string accepted, std::vector<std::string> receipts, std::string completeDigest,
    std::string storage, OrdinaryMaintenancePlanningOptions options, uint64_t deadline,
    uint64_t readBytes, std::optional<RecordedBTreePlanningSource> btree = std::nullopt);

}  // namespace pangrova::resource
