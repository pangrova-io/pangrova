#include "lance/LanceOrdinaryAcceptedManifest.h"

#include <stdexcept>

#ifdef PANGROVA_LINK_OSS_READER
#include <algorithm>
#include <span>
#include <string_view>

#include "engine/resource/ExactObjectRoute.h"
#include "engine/resource/FileContentIdentity.h"
#include "engine/resource/ScopedVersionReadLease.h"
#include "engine/resource/oss/OssProviderSession.h"
#endif

namespace pangrova::lance {
#ifdef PANGROVA_LINK_OSS_READER
namespace {
namespace pb = protocol::v2;
constexpr uint64_t kMaximumManifestBytes = 8 * 1024 * 1024;

bool known(const google::protobuf::Message& message) {
  return message.GetReflection()->GetUnknownFields(message).empty();
}

bool digest(const pb::Checksum& value) {
  return known(value) && value.algorithm() == pb::Checksum::ALGORITHM_SHA256 &&
      value.digest().size() == 32;
}

bool hexDigest(std::string_view value) {
  return value.size() == 64 && std::all_of(value.begin(), value.end(), [](char c) {
    return (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f');
  });
}

void require(bool valid) {
  if (!valid) throw std::invalid_argument("Invalid original accepted ordinary Lance manifest");
}

resource::ExactObjectRoute requireManifest(const pb::AcceptedSourceSnapshotRef& accepted,
    const pb::LanceReadObjectReceipt& manifest, const pb::ObjectStoreExecutionBinding& storage,
    const std::string& tenant) {
  const auto& catalog = accepted.catalog();
  const auto& root = accepted.dataset_uri();
  const auto& receipt = manifest.revision();
  const auto& scope = accepted.exact_revision_scope_sha256();
  // Only an exact accepted receipt from the ordinary OSS owner; the governing
  // original operation validates the allowed base version. Generic read and maintenance
  // qualification are independent, unchanged contracts.
  require(known(accepted) && known(catalog) && known(manifest) && accepted.has_catalog() &&
      storage.has_catalog() && storage.has_ordinary_oss_write_policy() &&
      catalog.SerializeAsString() == storage.catalog().SerializeAsString() &&
      catalog.connector_provider() == "lance" && catalog.catalog_revision() > 0 &&
      accepted.accepted_origin_catalog_revision() == catalog.catalog_revision() &&
      !accepted.table_id().empty() && accepted.table_generation() > 0 &&
      accepted.tenant_id() == tenant && !tenant.empty() && storage.tenant_id() == tenant &&
      accepted.version() > 0 && accepted.naming_scheme() == "V2" && root.starts_with("oss://") &&
      hexDigest(accepted.membership_id()) &&
      accepted.manifest_relative_path() == "_pangrova/prepared/" + accepted.membership_id() + ".manifest" &&
      manifest.relative_path() == accepted.manifest_relative_path() &&
      accepted.has_manifest_sha256() && digest(accepted.manifest_sha256()) &&
      accepted.has_physical_schema_sha256() && digest(accepted.physical_schema_sha256()) &&
      manifest.has_content_sha256() && digest(manifest.content_sha256()) &&
      manifest.content_sha256().digest() == accepted.manifest_sha256().digest() &&
      manifest.has_revision() && resource::validExactObjectRevisionEnvelope(receipt) &&
      receipt.provider() == pb::ExactObjectRevisionRef::PROVIDER_OSS &&
      accepted.size_bytes() > 0 && accepted.size_bytes() <= kMaximumManifestBytes &&
      receipt.size_bytes() == accepted.size_bytes() && scope.size() == 32 &&
      receipt.scope_sha256() == scope && storage.ordinary_oss_write_policy().scope_sha256() == scope);
  const auto originalCatalog = catalog.SerializeAsString();
  const auto uri = root + "/" + manifest.relative_path();
  return resource::requireOrdinaryOssWriteRoute({receipt.provider(), uri, receipt.object_key(),
      scope, originalCatalog, root, resource::ExactObjectRouteProfile::ManagedSource}, storage, tenant);
}
}  // namespace
#endif

std::string readOrdinaryAcceptedManifest(const protocol::v2::AcceptedSourceSnapshotRef& accepted,
    const protocol::v2::LanceReadObjectReceipt& manifest,
    const protocol::v2::ObjectStoreExecutionBinding& originalLocalStorage,
    const std::string& originalTenant,
    const std::shared_ptr<resource::TaskObjectReadBudget>& originalBudget,
    uint64_t deadlineEpochMs) {
#ifndef PANGROVA_LINK_OSS_READER
  throw std::logic_error("Original accepted OSS manifest requires the linked provider owner");
#else
  using namespace resource;
  require(originalBudget && deadlineEpochMs != 0);
  const auto route = requireManifest(accepted, manifest, originalLocalStorage, originalTenant);
  const auto& policy = originalLocalStorage.ordinary_oss_write_policy();
  const auto algorithm = policy.server_side_encryption() == pb::OrdinaryOssWritePolicy::AES256
      ? "AES256" : "KMS";
  const OssEncryptionPolicy encryption(algorithm, policy.kms_key_id());
  const auto session = std::make_shared<const OssProviderSession>(route, originalLocalStorage);
  const auto uri = accepted.dataset_uri() + "/" + manifest.relative_path();
  const auto expiry = StorageReadLease::Deadline::max();
  // A separate bounded read lease over the original task budget, never its previous write lease.
  auto lease = std::make_shared<StorageReadLease>(originalBudget, expiry, 1, kExactReadRangeBytes);
  std::string bytes;
  try {
    auto reader = ScopedVersionReadLease::openRetained(manifest.revision(), lease, deadlineEpochMs,
        expiry, [&](const auto& revision) {
          return session->openVersion(uri, revision.version_id(), revision.size_bytes(), encryption);
        });
    const auto observed = reader.statExact(expiry);
    require(observed.version == manifest.revision().version_id() && observed.size == accepted.size_bytes());
    // The hard metadata limit was checked before this allocation. Read exactly the admitted
    // immutable generation and charge each range once to the original bounded task budget.
    bytes.resize(static_cast<size_t>(accepted.size_bytes()));
    FileContentDigest checksum;
    for (size_t cursor = 0; cursor < bytes.size();) {
      const size_t count = std::min(bytes.size() - cursor, static_cast<size_t>(kExactReadRangeBytes));
      auto destination = std::span(reinterpret_cast<uint8_t*>(bytes.data() + cursor), count);
      const auto status = reader.readAt(cursor, destination, expiry);
      if (status != RangeStatus::OK) throw ScopedRangeReadError(status);
      checksum.append(std::string_view(bytes.data() + cursor, count));
      cursor += count;
    }
    const auto actual = checksum.finish();
    require(actual.sha256 == manifest.content_sha256().digest() && actual.size == accepted.size_bytes());
    reader.requireActive(expiry);
  } catch (...) {
    lease->revokeAndDrain();
    throw;
  }
  lease->revokeAndDrain();
  return bytes;
#endif
}

}  // namespace pangrova::lance
