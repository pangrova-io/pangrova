#include "engine/resource/ScopedSourceReaderFactory.h"

#include "engine/resource/ExactObjectRoute.h"

#ifdef PANGROVA_LINK_OSS_READER
#include "engine/resource/oss/OssScopedVersionReader.h"
#include "engine/resource/oss/OssProviderSession.h"
#endif
#include "engine/resource/s3/S3ScopedVersionReader.h"
#include "engine/split/ExactSourceIdentity.h"

#include <stdexcept>
#include <utility>

namespace pangrova::resource {

std::unique_ptr<ScopedObjectVersionReader> openScopedSourceReader(
    const protocol::v2::DataSplit& selected, const protocol::v2::ObjectStoreExecutionBinding& storage,
    const std::string& tenant, const ScopedSourceReaderFactory& ossProvider) {
  const auto source = split::requireExactSourceIdentity(selected);
  (void)split::requireExactSourceStorageRoute(source, storage, tenant);
  if (source.provider == protocol::v2::ExactObjectRevisionRef::PROVIDER_OSS) {
    if (!ossProvider) {
#ifdef PANGROVA_LINK_OSS_READER
      return openPrivateOssSourceReader(selected, storage, tenant);
#else
      throw std::invalid_argument("Native OSS exact source provider is unavailable");
#endif
    }
    auto reader = ossProvider(selected, storage, tenant);
    if (!reader) throw std::invalid_argument("Native OSS exact source provider returned no reader");
    return reader;
  }
  if (source.provider != protocol::v2::ExactObjectRevisionRef::PROVIDER_S3) {
    throw std::invalid_argument("Invalid exact scoped source authority");
  }
  return openScopedS3SourceReader(selected, storage, tenant);
}

struct ScopedScalarIndexReaders::Session {
  std::shared_ptr<const protocol::v2::ObjectStoreExecutionBinding> binding;
  std::string root;
  std::string scope;
  S3IndexStorage s3{nullptr, pangrova_fs_s3_close};
#ifdef PANGROVA_LINK_OSS_READER
  std::shared_ptr<const OssProviderSession> oss;
#endif
};

ScopedScalarIndexReaders::ScopedScalarIndexReaders(
    const split::ExactSourceReadContext& context, std::string tenant)
    : context_(context), tenant_(std::move(tenant)) {}

ScopedScalarIndexReaders::~ScopedScalarIndexReaders() = default;

std::unique_ptr<ScopedObjectVersionReader> ScopedScalarIndexReaders::open(int ordinal) {
  const auto& selected = context_.split;
  const auto& detail = selected.file_detail();
  if (!context_.storage || ordinal < 0 || ordinal >= detail.index_eval_hints_size()) {
    throw std::invalid_argument("Scalar index requires its original split and storage owner");
  }
  const auto& storage = *context_.storage;
  const auto source = split::requireExactSourceIdentity(selected);
  const auto& hint = detail.index_eval_hints(ordinal);
  const auto& revision = hint.original_revision();
  if (revision.provider() != source.provider || hint.data_file_path() != source.uri ||
      revision.size_bytes() != hint.index_size_bytes()) {
    throw std::invalid_argument("Scalar index differs from its original source");
  }
  (void)split::requireExactSourceStorageRoute(source, storage, tenant_);
  auto route = requireRetainedExactObjectRoute(revision, hint.index_file_path(), selected.catalog(),
      hint.index_root_uri(), ExactObjectRouteProfile::ScalarIndex, storage, tenant_);
  // Pin the original binding, never a textual endpoint or a tenant-wide cache.
  // The Java and Native contracts require one index root and scope per split.
  if (!session_) {
    auto next = std::make_unique<Session>();
    next->binding = context_.storage;
    next->root = hint.index_root_uri();
    next->scope = revision.scope_sha256();
    if (source.provider == protocol::v2::ExactObjectRevisionRef::PROVIDER_S3) {
      next->s3 = openScopedS3IndexStorage(storage);
#ifdef PANGROVA_LINK_OSS_READER
    } else if (source.provider == protocol::v2::ExactObjectRevisionRef::PROVIDER_OSS) {
      next->oss = std::make_shared<const OssProviderSession>(std::move(route), storage);
#endif
    } else {
      throw std::invalid_argument("No qualified provider for the original scalar index member");
    }
    session_ = std::move(next);
  } else if (session_->binding != context_.storage || session_->root != hint.index_root_uri() ||
             session_->scope != revision.scope_sha256()) {
    throw std::invalid_argument("Scalar index changed its original storage binding or scope");
  }
  if (session_->s3) {
    return openScopedS3VersionReader(session_->s3.get(), hint.index_file_path(),
        revision.version_id(), revision.size_bytes());
  }
#ifdef PANGROVA_LINK_OSS_READER
  if (session_->oss) {
    return session_->oss->openVersion(hint.index_file_path(), revision.version_id(), revision.size_bytes());
  }
#endif
  throw std::logic_error("Scalar index has no original provider session");
}

namespace {
std::unique_ptr<ScopedObjectVersionReader> openOriginalGroupMember(
    const split::ExactSourceIdentity& source, const protocol::v2::ObjectStoreExecutionBinding& storage) {
  const auto& tenant = storage.tenant_id();
  (void)split::requireExactSourceStorageRoute(source, storage, tenant);
  if (source.provider == protocol::v2::ExactObjectRevisionRef::PROVIDER_S3) {
    return openScopedS3SourceReader(source, storage, tenant);
  }
#ifdef PANGROVA_LINK_OSS_READER
  if (source.provider == protocol::v2::ExactObjectRevisionRef::PROVIDER_OSS) {
    return openPrivateOssSourceReader(source, storage, tenant);
  }
#endif
  throw std::invalid_argument("Native retained group member provider is unavailable");
}
}  // namespace

std::unique_ptr<ScopedObjectVersionReader> openScopedPaimonMorSourceReader(
    const split::ExactPaimonMorReadContext& group, size_t ordinal) {
  return openOriginalGroupMember(group.member(ordinal), group.storage());
}

std::unique_ptr<ScopedObjectVersionReader> openScopedPaimonMorVector(
    const split::ExactPaimonMorReadContext& group, size_t ordinal,
    const protocol::v2::DeletionVectorReference& reference) {
  return openOriginalGroupMember(*group.vectorFor(ordinal, &reference), group.storage());
}

std::unique_ptr<ScopedObjectVersionReader> openScopedIcebergEqualityMember(
    const split::ExactIcebergEqualityReadContext& group, std::optional<size_t> dependency) {
  return openOriginalGroupMember(dependency ? group.dependency(*dependency) : group.data(), group.storage());
}

std::unique_ptr<ScopedObjectVersionReader> openScopedPaimonManifestReader(
    const split::ExactSourceReadContext& context) {
  if (!context.storage) throw std::invalid_argument("Paimon manifest requires its original storage owner");
  return openOriginalGroupMember(split::requirePaimonManifestIdentity(context.split), *context.storage);
}

std::unique_ptr<ScopedObjectVersionReader> openScopedPaimonDeletionVectorReader(
    const split::ExactSourceReadContext& context) {
  if (!context.storage) throw std::invalid_argument("Exact Paimon vector requires its original storage owner");
  const auto source = split::requirePaimonExactDeletionVectorIdentity(context.split);
  const auto& storage = *context.storage;
  const auto& tenant = storage.tenant_id();
  (void)split::requireExactSourceStorageRoute(source, storage, tenant);
  if (source.provider == protocol::v2::ExactObjectRevisionRef::PROVIDER_S3) {
    return openScopedS3SourceReader(source, storage, tenant);
  }
#ifdef PANGROVA_LINK_OSS_READER
  if (source.provider == protocol::v2::ExactObjectRevisionRef::PROVIDER_OSS &&
      storage.has_qualified_paimon_oss_logical_read() &&
      storage.qualified_paimon_oss_logical_read().scope_sha256() == source.scope_sha256) {
    return openPrivateOssSourceReader(source, storage, tenant);
  }
#endif
  throw std::invalid_argument("Retained Paimon MOW vector provider is not qualified");
}

ScopedLanceOssReaderFactory makeScopedLanceOssScalarReader(
    const protocol::v2::AcceptedSourceSnapshotRef& accepted, const protocol::v2::LanceReadObjectReceipt& manifest,
    std::shared_ptr<const protocol::v2::ObjectStoreExecutionBinding> storage, bool metadata) {
#ifdef PANGROVA_LINK_OSS_READER
  if (!storage || manifest.relative_path() != accepted.manifest_relative_path() ||
      manifest.revision().size_bytes() != accepted.size_bytes()) {
    throw std::invalid_argument("Original OSS BTree read requires the accepted manifest");
  }
  const auto& marker = storage->qualified_lance_scalar_read();
  const auto& admission = metadata ? marker.metadata_request_sha256() : marker.task_sha256();
  auto route = requireQualifiedOssScalarReadRoute(accepted, manifest, *storage, storage->tenant_id(), admission, metadata);
  auto session = std::make_shared<const OssProviderSession>(std::move(route), *storage);
  const auto mode = marker.server_side_encryption() == protocol::v2::OrdinaryOssWritePolicy::AES256
      ? "AES256" : "KMS";
  const OssEncryptionPolicy policy(mode, marker.kms_key_id());
  return [session = std::move(session), storage, accepted, policy, admission, metadata](
      const protocol::v2::LanceReadObjectReceipt& receipt) {
    (void)requireQualifiedOssScalarReadRoute(accepted, receipt, *storage, storage->tenant_id(), admission, metadata);
    return session->openVersion(accepted.dataset_uri() + "/" + receipt.relative_path(),
        receipt.revision().version_id(), receipt.revision().size_bytes(), policy);
  };
#else
  throw std::invalid_argument("Native OSS scalar index provider is unavailable");
#endif
}

ScopedLanceOssReaderFactory makeScopedLanceOssSelectedReader(
    const protocol::v2::ScanPartitionDetail& partition,
    std::shared_ptr<const protocol::v2::ObjectStoreExecutionBinding> storage) {
#ifdef PANGROVA_LINK_OSS_READER
  if (storage && partition.has_external_lance() && !partition.has_accepted_snapshot()) {
    const auto& observed = partition.external_lance();
    const auto route = requireExternalLanceReadRoute(observed, partition.exact_read_receipts().manifest(),
        *storage, storage->tenant_id(), storage->qualified_external_lance_read().task_sha256());
    auto session = std::make_shared<const OssProviderSession>(route, *storage);
    return [session = std::move(session), storage, observed](const protocol::v2::LanceReadObjectReceipt& receipt) {
      (void)requireExternalLanceReadRoute(observed, receipt, *storage, storage->tenant_id(),
          storage->qualified_external_lance_read().task_sha256());
      return session->openVersion(observed.dataset_uri() + "/" + receipt.relative_path(),
          receipt.revision().version_id(), receipt.revision().size_bytes());
    };
  }
  if (!storage || !partition.has_accepted_snapshot() || !partition.has_exact_read_receipts()
      || !partition.exact_read_receipts().has_manifest()) {
    throw std::invalid_argument("Original OSS Dataset has no admitted exact object roster");
  }
  const auto& marker = storage->qualified_lance_oss_selected_read();
  const auto& accepted = partition.accepted_snapshot();
  const auto& manifest = partition.exact_read_receipts().manifest();
  const auto& root = accepted.dataset_uri();
  const auto route = requireQualifiedOssSelectedReadRoute(manifest.revision(), root + "/" + manifest.relative_path(),
      accepted.catalog(), root, *storage, storage->tenant_id(), marker.task_sha256(), false);
  const auto mode = marker.server_side_encryption() == protocol::v2::OrdinaryOssWritePolicy::AES256
      ? "AES256" : "KMS";
  auto session = std::make_shared<const OssProviderSession>(route, *storage);
  const OssEncryptionPolicy policy(mode, marker.kms_key_id());
  return [session = std::move(session), storage, root, catalog = accepted.catalog(), policy](
      const protocol::v2::LanceReadObjectReceipt& receipt) {
    const auto uri = root + "/" + receipt.relative_path();
    const auto& revision = receipt.revision();
    (void)requireQualifiedOssSelectedReadRoute(revision, uri, catalog, root, *storage, storage->tenant_id(),
        storage->qualified_lance_oss_selected_read().task_sha256(), false);
    return session->openVersion(uri, revision.version_id(), revision.size_bytes(), policy);
  };
#else
  (void)partition;
  (void)storage;
  throw std::invalid_argument("Native original OSS Dataset provider is unavailable");
#endif
}

}  // namespace pangrova::resource
