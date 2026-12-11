#pragma once

#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>
#include <vector>

#include "engine/resource/ExactObjectRoute.h"
#include "pangrova/protocol/v2/task.pb.h"

namespace pangrova::split {

// Original split and authenticated Worker-local context retained together for DWIO.
struct ExactSourceReadContext {
  protocol::v2::DataSplit split;
  std::shared_ptr<const protocol::v2::ObjectStoreExecutionBinding> storage;
  uint64_t deadline_epoch_ms;
};

// The exact file identity is admitted independently of its table snapshot.
// The scoped storage lease separately verifies the original tenant, catalog
// and provider route against these canonical receipt fields.
struct ExactSourceIdentity {
  protocol::v2::ExactObjectRevisionRef::Provider provider;
  std::string uri;
  std::string object_key;
  std::string provider_version;
  std::string scope_sha256;
  std::string catalog;
  std::string read_name;
  uint64_t size;
  std::string table_root;
  bool paimon{false};
};

// Private Native qualification: only the exact whole Iceberg Parquet shape
// supported by the existing original-source contract; provider activation is
// a separately qualified storage concern.
ExactSourceIdentity requireExactSourceIdentity(const protocol::v2::DataSplit& split);

// Pure identity/shape inspection of the retained Paimon whole append file.
// Returns only its canonical split identifier, never a provider read grant.
// Submission additionally requires the original publication root.
std::string inspectPaimonExactSourceIdentity(const protocol::v2::DataSplit& split);

// The already admitted MOW split is the sole owner of its optional exact vector.
// A separate provider read neither creates a new split nor changes its task budget.
ExactSourceIdentity requirePaimonExactDeletionVectorIdentity(const protocol::v2::DataSplit& split);

// One original canonical fixed-PK LSM merge group, admitted once before
// any member is opened. Its ordinal is process-local, never a new source
// split or a separate task/read grant.
class ExactPaimonMorReadContext final {
 public:
  static std::shared_ptr<const ExactPaimonMorReadContext> fromOriginal(
      const protocol::v2::DataSplit& split,
      std::shared_ptr<const protocol::v2::ObjectStoreExecutionBinding> storage,
      const std::string& tenant, uint64_t deadlineEpochMs);

  const ExactSourceIdentity& member(size_t ordinal) const { return members_.at(ordinal); }
  size_t size() const { return members_.size(); }
  const protocol::v2::ObjectStoreExecutionBinding& storage() const { return *storage_; }
  uint64_t deadlineEpochMs() const { return deadline_epoch_ms_; }

 private:
  ExactPaimonMorReadContext(std::vector<ExactSourceIdentity> members,
      std::shared_ptr<const protocol::v2::ObjectStoreExecutionBinding> storage, uint64_t deadlineEpochMs);
  const std::vector<ExactSourceIdentity> members_;
  const std::shared_ptr<const protocol::v2::ObjectStoreExecutionBinding> storage_;
  const uint64_t deadline_epoch_ms_;
};

resource::ExactObjectRoute requireExactSourceStorageRoute(const ExactSourceIdentity& source,
    const protocol::v2::ObjectStoreExecutionBinding& storage, const std::string& tenant);

}  // namespace pangrova::split
