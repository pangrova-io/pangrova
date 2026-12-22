#include "engine/resource/OrdinaryMaintenanceFinalization.h"
#include "lance/LanceOrdinaryFinalOwner.h"
#include "lance/LanceOrdinaryPlanningOwner.h"

namespace pangrova::resource {
namespace {
std::unique_ptr<lance::LanceOrdinaryPlanningOwner> openOriginalPlanningOwner(
    std::string accepted, std::vector<std::string> receipts, std::string completeDigest,
    std::string storage, OrdinaryMaintenancePlanningOptions options, uint64_t deadline,
    uint64_t readBytes, std::optional<RecordedBTreePlanningSource> btree) {
  lance::LanceOrdinaryPlanningOwner::Storage original;
  if (!original.ParseFromString(storage)) {
    throw std::invalid_argument("Invalid original Native maintenance storage metadata");
  }
  return std::make_unique<lance::LanceOrdinaryPlanningOwner>(std::move(accepted), std::move(receipts),
      std::move(completeDigest), std::move(original),
      LanceCOrdinaryRewriteProfile{options.target_rows, options.rows_per_group, options.max_file_bytes,
          options.min_file_bytes, options.batch_rows, options.io_buffer_bytes, options.data_cache_bytes,
          options.max_source_fragments, options.max_source_rows, options.max_source_bytes,
          options.deletion_threshold_bits},
      deadline, options.row_bound, options.metadata_bytes, options.decoded_bytes, readBytes, btree);
}

}  // namespace

std::unique_ptr<OrdinaryMaintenancePlanner> openLanceOrdinaryMaintenancePlanner(
    std::string accepted, std::vector<std::string> receipts, std::string completeDigest,
    std::string storage, OrdinaryMaintenancePlanningOptions options, uint64_t deadline,
    uint64_t readBytes, std::optional<RecordedBTreePlanningSource> btree) {
  return openOriginalPlanningOwner(std::move(accepted), std::move(receipts), std::move(completeDigest),
      std::move(storage), options, deadline, readBytes, btree);
}

std::unique_ptr<OrdinaryMaintenanceFinalization> openLanceOrdinaryMaintenanceFinalization(
    std::string accepted, std::vector<std::string> receipts, std::string completeDigest,
    std::string storage, OrdinaryMaintenancePlanningOptions options, uint64_t deadline,
    uint64_t readBytes, OrdinaryMaintenanceFinalization::Role role,
    std::optional<RecordedBTreePlanningSource> btree) {
  auto original = openOriginalPlanningOwner(std::move(accepted), std::move(receipts), std::move(completeDigest),
      std::move(storage), options, deadline, readBytes, btree);
  return std::make_unique<lance::LanceOrdinaryFinalOwner>(std::move(original), role);
}

}  // namespace pangrova::resource
