#pragma once

#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "engine/resource/ExactObjectRoute.h"
#include "pangrova/protocol/v2/task.pb.h"

namespace pangrova::split {

struct IcebergEqualityDependencyConfig;
struct IcebergPositionDependencyConfig;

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
  std::string external_root{};
  std::string external_registration_sha256{};
  std::string external_closure_sha256{};
};

// Private Native qualification: only the exact whole Iceberg Parquet shape
// supported by the existing original-source contract; provider activation is
// a separately qualified storage concern.
ExactSourceIdentity requireExactSourceIdentity(const protocol::v2::DataSplit& split);

// Pure identity/shape inspection of the retained Paimon whole append file.
// Returns only its canonical split identifier, never a provider read grant.
// Submission additionally requires the original publication root.
std::string inspectPaimonExactSourceIdentity(const protocol::v2::DataSplit& split);

// Parse candidate evidence from the original Iceberg split without granting
// access or changing ordinary read admission. Shared by the task parser and
// the private retained group validation before opening any member.
IcebergEqualityDependencyConfig requireIcebergEqualityDependencyShape(
    const protocol::v2::DataSplit& source, const protocol::v2::DeleteFileDetail& file);

// Checks an original v2 positional dependency without admitting a task or opening a provider.
IcebergPositionDependencyConfig requireIcebergPositionDependencyShape(
    const protocol::v2::DataSplit& source, const protocol::v2::DeleteFileDetail& file);

// Returns the original candidate's data identity only after checking the whole
// canonical Iceberg split and every dependency; never authorizes a provider.
ExactSourceIdentity inspectIcebergEqualityCandidate(const protocol::v2::DataSplit& split);
ExactSourceIdentity inspectIcebergMixedCandidate(const protocol::v2::DataSplit& split);
// Pure external V161 verification. The mixed read lease still requires verified current Worker authority.
ExactSourceIdentity inspectExternalIcebergMixedCandidate(const protocol::v2::DataSplit& split);

// Metadata-only reader for a signed accepted manifest; never a physical data-file grant.
ExactSourceIdentity requirePaimonManifestIdentity(const protocol::v2::DataSplit& split);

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
  // A filter belongs to exactly one physical file, even when its object stores several ranges.
  const ExactSourceIdentity* vectorFor(size_t ordinal,
      const protocol::v2::DeletionVectorReference* reference) const;
  const protocol::v2::ObjectStoreExecutionBinding& storage() const { return *storage_; }
  uint64_t deadlineEpochMs() const { return deadline_epoch_ms_; }

 private:
  struct Vector {
    ExactSourceIdentity source;
    protocol::v2::DeletionVectorReference reference;
  };
  ExactPaimonMorReadContext(std::vector<ExactSourceIdentity> members,
      std::vector<std::optional<Vector>> vectors,
      std::shared_ptr<const protocol::v2::ObjectStoreExecutionBinding> storage, uint64_t deadlineEpochMs);
  const std::vector<ExactSourceIdentity> members_;
  const std::vector<std::optional<Vector>> vectors_;
  const std::shared_ptr<const protocol::v2::ObjectStoreExecutionBinding> storage_;
  const uint64_t deadline_epoch_ms_;
};

// Constructed only after the sealed task has been authenticated. The exact Worker-local
// binding is still verified here; each deletion is a member, never a separate read grant.
class ExactIcebergEqualityReadContext final {
 public:
  static std::shared_ptr<const ExactIcebergEqualityReadContext> fromOriginal(
      const protocol::v2::DataSplit& split,
      std::shared_ptr<const protocol::v2::ObjectStoreExecutionBinding> storage, const std::string& tenant,
      uint64_t deadlineEpochMs, std::string_view originalTaskDigest, size_t dependentSplits);

  const ExactSourceIdentity& data() const { return data_; }
  const ExactSourceIdentity& dependency(size_t ordinal) const { return dependencies_.at(ordinal); }
  const protocol::v2::ObjectStoreExecutionBinding& storage() const { return *storage_; }
  uint64_t deadlineEpochMs() const { return deadline_epoch_ms_; }
  uint64_t maximumDecodedKeys() const { return storage_->qualified_iceberg_equality_read().maximum_decoded_keys() / dependent_splits_; }
  uint64_t maximumEncodedKeyBytes() const {
    return storage_->qualified_iceberg_equality_read().maximum_encoded_key_bytes() / dependent_splits_;
  }
  uint64_t maximumDecodedPositionRows() const {
    return storage_->qualified_iceberg_equality_read().maximum_decoded_position_rows();
  }

 private:
  ExactIcebergEqualityReadContext(ExactSourceIdentity data, std::vector<ExactSourceIdentity> dependencies,
      std::shared_ptr<const protocol::v2::ObjectStoreExecutionBinding> storage, uint64_t deadlineEpochMs,
      size_t dependentSplits);
  const ExactSourceIdentity data_;
  const std::vector<ExactSourceIdentity> dependencies_;
  const std::shared_ptr<const protocol::v2::ObjectStoreExecutionBinding> storage_;
  const uint64_t deadline_epoch_ms_;
  const size_t dependent_splits_;
};

resource::ExactObjectRoute requireExactSourceStorageRoute(const ExactSourceIdentity& source,
    const protocol::v2::ObjectStoreExecutionBinding& storage, const std::string& tenant);

}  // namespace pangrova::split
