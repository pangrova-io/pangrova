#pragma once

#include <array>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <span>
#include <stdexcept>
#include <string>
#include <vector>

#include "engine/resource/OrdinaryMaintenancePlanner.h"

namespace pangrova::resource {

// Existing maintenance host selects the role after qualifying the original
// run. Neither role owns a provider write, a Catalog CAS, or a drain receipt.
class OrdinaryMaintenanceFinalization {
 public:
  using Digest = std::array<uint8_t, 32>;
  using Attempt = std::array<uint8_t, 16>;

  enum class Role { Producer, Observer };

  struct Intent {
    Digest fingerprint;
    Attempt transaction;
    uint64_t timestamp_nanos;
  };

  struct Member {
    std::string path;
    uint64_t bytes;
  };

  struct Output {
    Member object;
    Digest sha256;
  };

  struct IndexedInventory {
    Attempt successor;
    int32_t field_id;
    size_t files;
  };

  struct Observation {
    uint64_t version, rows;
    Digest original_manifest, schema, manifest, transaction;
    std::vector<Member> retained, generated;
  };

  struct JoinedReads {
    uint64_t requested_bytes, returned_bytes, payload_calls, metadata_calls, failed_calls;
  };

  virtual ~OrdinaryMaintenanceFinalization() = default;
  virtual void begin(const Digest& originalPlan) = 0;
  virtual void reopenSettledStage(const OrdinaryMaintenancePlanner::Group& issued,
      const Attempt& attempt, std::span<const std::string> receipts, size_t outputFiles, uint64_t outputBytes) const = 0;
  virtual void freeze(const Intent& intent) const = 0;
  virtual IndexedInventory freezeIndexed(const Intent& intent, const std::string& spill,
      size_t outputFiles, uint64_t outputBytes) = 0;
  virtual Output frozenOutput(size_t index) const = 0;
  virtual void readFrozen(size_t index, uint64_t offset, std::span<uint8_t> destination) const = 0;

  // One physically joined exact Java provider range borrows the same original budget as the SDK.
  virtual void bindRecoveredReadExtents(std::span<const uint64_t>) {
    throw std::logic_error("Original indexed provider recovery is not installed");
  }
  virtual void beginExternalRead(uint64_t bytes) = 0;
  virtual void finishExternalRead(uint64_t verifiedBytes) = 0;
  virtual void abortExternalRead() = 0;
  virtual Observation observe(const Intent& intent, std::span<const std::string> receipts,
      size_t retainedLimit, size_t generatedCount) const = 0;
  virtual void cancel() const = 0;
  // This is a coherent local provider observation after join, never a
  // durable Stage/Worker receipt. A failed join must retain the same owner.
  virtual JoinedReads close() = 0;
};

// Worker-local internal factory for the original already admitted S3 cohort.
std::unique_ptr<OrdinaryMaintenanceFinalization> openLanceOrdinaryMaintenanceFinalization(
    std::string accepted, std::vector<std::string> receipts, std::string completeDigest, std::string storage,
    OrdinaryMaintenancePlanningOptions options, uint64_t deadline, uint64_t readBytes,
    OrdinaryMaintenanceFinalization::Role role, std::optional<RecordedBTreePlanningSource> btree);

}  // namespace pangrova::resource
