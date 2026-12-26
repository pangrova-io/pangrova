#pragma once

#include <algorithm>
#include <cstdint>
#include <exception>
#include <functional>
#include <memory>
#include <mutex>
#include <span>
#include <stdexcept>
#include <string>
#include <vector>

#include "engine/resource/ExactObjectRoute.h"
#include "engine/resource/ExactRangePlan.h"
#include "engine/resource/storage/lease/ScopedVersionReadLease.h"
#include "lance_c_ffi.h"

namespace pangrova::lance {

// The governing Worker has already admitted these immutable receipts and one
// task-owned storage lease. Only physical callback ownership is shared by
// selected read and ordinary maintenance; neither role can borrow the other's
// original catalog/selection authority.
class LanceOriginalReadOwners final {
 public:
  using Lease = resource::StorageReadLease;
  using Factory = std::function<std::unique_ptr<resource::ScopedObjectVersionReader>(
      const protocol::v2::LanceReadObjectReceipt&)>;
  enum class OriginalRead { S3, OssScalarPlan, OssScalarSelection };

  LanceOriginalReadOwners(const protocol::v2::AcceptedSourceSnapshotRef& accepted,
      std::span<const protocol::v2::LanceReadObjectReceipt* const> members,
      const protocol::v2::ObjectStoreExecutionBinding& storage, const std::string& originalTenant,
      std::shared_ptr<Lease> originalLease, uint64_t originalDeadlineEpochMs, Lease::Deadline until,
      Factory originalFactory, OriginalRead route = OriginalRead::S3) {
    using namespace protocol::v2;
    if (!originalLease || !originalFactory || !originalDeadlineEpochMs || members.empty() ||
        members.size() > 257 || (route == OriginalRead::OssScalarPlan && members.size() != 1) ||
        std::any_of(members.begin(), members.end(), [](auto* receipt) { return !receipt; }) ||
        accepted.tenant_id() != originalTenant || !accepted.has_catalog() ||
        accepted.exact_revision_scope_sha256().size() != 32 ||
        members.front()->relative_path() != accepted.manifest_relative_path() ||
        !members.front()->has_revision() || members.front()->revision().size_bytes() != accepted.size_bytes()) {
      throw std::invalid_argument("Original Lance physical receipts require their admitted owner");
    }
    initialize(members, originalLease, originalDeadlineEpochMs, until, std::move(originalFactory),
        [&](const LanceReadObjectReceipt& receipt) {
          if (route != OriginalRead::S3) {
            const auto& marker = storage.qualified_lance_scalar_read();
            const bool metadata = route == OriginalRead::OssScalarPlan;
            (void)resource::requireQualifiedOssScalarReadRoute(accepted, receipt, storage, originalTenant,
                metadata ? marker.metadata_request_sha256() : marker.task_sha256(), metadata);
            return;
          }
          if (!receipt.has_revision() || receipt.revision().provider() != ExactObjectRevisionRef::PROVIDER_S3 ||
              receipt.revision().scope_sha256() != accepted.exact_revision_scope_sha256()) {
            throw std::invalid_argument("Original Lance read differs from its qualified original source scope");
          }
          (void)resource::requireRetainedExactObjectRoute(receipt.revision(),
              accepted.dataset_uri() + "/" + receipt.relative_path(), accepted.catalog(), accepted.dataset_uri(),
              resource::ExactObjectRouteProfile::ManagedSource, storage, originalTenant);
        });
  }

  // A separate private original accepted Blob read. It uses the same physical
  // callback owner but cannot inherit the ordinary writer's SSE projection.
  struct OssBlobReadTag {};
  LanceOriginalReadOwners(OssBlobReadTag, const protocol::v2::AcceptedSourceSnapshotRef& accepted,
      std::span<const protocol::v2::LanceReadObjectReceipt* const> members,
      const protocol::v2::ObjectStoreExecutionBinding& storage, const std::string& originalTenant,
      std::shared_ptr<Lease> originalLease, uint64_t originalDeadlineEpochMs, Lease::Deadline until,
      Factory originalFactory) {
    using namespace protocol::v2;
    if (!originalLease || !originalFactory || !originalDeadlineEpochMs || members.empty()
        || members.size() > 5 || std::any_of(members.begin(), members.end(), [](auto* receipt) { return !receipt; })
        || accepted.tenant_id() != originalTenant || !accepted.has_catalog()
        || !accepted.dataset_uri().starts_with("oss://") || accepted.exact_revision_scope_sha256().size() != 32
        || members.front()->relative_path() != accepted.manifest_relative_path()
        || !members.front()->has_revision() || members.front()->revision().size_bytes() != accepted.size_bytes()
        || !storage.has_qualified_lance_oss_blob_read() || storage.has_ordinary_oss_write_policy()
        || storage.qualified_lance_oss_blob_read().scope_sha256() != accepted.exact_revision_scope_sha256()) {
      throw std::invalid_argument("Original OSS Blob read requires its own admitted accepted source");
    }
    initialize(members, originalLease, originalDeadlineEpochMs, until, std::move(originalFactory),
        [&](const LanceReadObjectReceipt& receipt) {
          if (!receipt.has_revision() || receipt.revision().provider() != ExactObjectRevisionRef::PROVIDER_OSS
              || receipt.revision().scope_sha256() != accepted.exact_revision_scope_sha256()) {
            throw std::invalid_argument("Original OSS Blob member differs from its accepted scope");
          }
          (void)resource::requireQualifiedOssBlobReadRoute(receipt.revision(),
              accepted.dataset_uri() + "/" + receipt.relative_path(), accepted.catalog(), accepted.dataset_uri(),
              storage, originalTenant);
        });
  }

  // Explicit typed proof reads only original immutable pack metadata, never
  // arbitrary DATA/MEDIA. The same qualified OSS read lease validates each
  // exact historical provider receipt and opens it only when entered by Rust.
  struct OssExtentProofTag {};
  LanceOriginalReadOwners(OssExtentProofTag, const protocol::v2::AcceptedSourceSnapshotRef& accepted,
      std::span<const protocol::v2::LanceReadObjectReceipt* const> members,
      const protocol::v2::ObjectStoreExecutionBinding& storage, const std::string& originalTenant,
      std::shared_ptr<Lease> originalLease, uint64_t originalDeadlineEpochMs, Lease::Deadline until,
      Factory originalFactory) {
    using namespace protocol::v2;
    if (!originalLease || !originalFactory || !originalDeadlineEpochMs || members.empty() || members.size() > 129 ||
        accepted.closure_profile() != LANCE_SOURCE_CLOSURE_PROFILE_EXTENT_PACK ||
        accepted.tenant_id() != originalTenant || !accepted.has_catalog() ||
        !accepted.dataset_uri().starts_with("oss://") || accepted.exact_revision_scope_sha256().size() != 32 ||
        !storage.has_qualified_lance_oss_blob_read() || storage.has_ordinary_oss_write_policy() ||
        storage.qualified_lance_oss_blob_read().scope_sha256() != accepted.exact_revision_scope_sha256() ||
        std::any_of(members.begin(), members.end(), [](auto* r) { return !r; })) {
      throw std::invalid_argument("Original extent proof requires its exact qualified OSS pack cohort");
    }
    uint64_t bytes = 0;
    for (const auto* member : members) {
      if (!member->has_revision() || !member->relative_path().starts_with("_pangrova/blob-extents/") ||
          !member->revision().has_size_bytes() || member->revision().size_bytes() == 0 ||
          member->revision().size_bytes() > 1024 * 1024 ||
          member->revision().size_bytes() > 8 * 1024 * 1024 - bytes) {
        throw std::invalid_argument("Original extent proof pack grant differs");
      }
      bytes += member->revision().size_bytes();
    }
    initialize(members, originalLease, originalDeadlineEpochMs, until, std::move(originalFactory),
        [&](const LanceReadObjectReceipt& receipt) {
          if (!receipt.has_revision() || receipt.revision().provider() != ExactObjectRevisionRef::PROVIDER_OSS ||
              receipt.revision().scope_sha256() != accepted.exact_revision_scope_sha256()) {
            throw std::invalid_argument("Original extent proof pack differs from its exact OSS scope");
          }
          (void)resource::requireQualifiedOssBlobReadRoute(receipt.revision(),
              accepted.dataset_uri() + "/" + receipt.relative_path(), accepted.catalog(), accepted.dataset_uri(),
              storage, originalTenant);
        });
  }

  // Public retained result uses the same callbacks but its own exact read-only proof.
  struct OssBlobResultTag {};
  LanceOriginalReadOwners(OssBlobResultTag, const protocol::v2::AcceptedSourceSnapshotRef& accepted,
      std::span<const protocol::v2::LanceReadObjectReceipt* const> members,
      const protocol::v2::ObjectStoreExecutionBinding& storage, const std::string& originalTenant,
      std::shared_ptr<Lease> originalLease, uint64_t originalDeadlineEpochMs, Lease::Deadline until,
      Factory originalFactory) {
    using namespace protocol::v2;
    if (!originalLease || !originalFactory || !originalDeadlineEpochMs || members.empty()
        || members.size() > 5 || std::any_of(members.begin(), members.end(), [](auto* receipt) { return !receipt; })
        || accepted.tenant_id() != originalTenant || !accepted.has_catalog()
        || !accepted.dataset_uri().starts_with("oss://") || accepted.exact_revision_scope_sha256().size() != 32
        || members.front()->relative_path() != accepted.manifest_relative_path()
        || !members.front()->has_revision() || members.front()->revision().size_bytes() != accepted.size_bytes()
        || !storage.has_qualified_lance_retained_blob_result() || storage.has_ordinary_oss_write_policy()
        || storage.qualified_lance_retained_blob_result().exact_revision_scope_sha256() != accepted.exact_revision_scope_sha256()) {
      throw std::invalid_argument("Original OSS Blob read requires its own admitted accepted source");
    }
    initialize(members, originalLease, originalDeadlineEpochMs, until, std::move(originalFactory),
        [&](const LanceReadObjectReceipt& receipt) {
          if (!receipt.has_revision() || receipt.revision().provider() != ExactObjectRevisionRef::PROVIDER_OSS
              || receipt.revision().scope_sha256() != accepted.exact_revision_scope_sha256()) {
            throw std::invalid_argument("Original OSS Blob member differs from its accepted scope");
          }
          (void)resource::requireQualifiedOssBlobResultRoute(receipt.revision(),
              accepted.dataset_uri() + "/" + receipt.relative_path(), accepted.catalog(), accepted.dataset_uri(),
              storage, originalTenant);
        });
  }

  LanceOriginalReadOwners(const protocol::v2::ExternalLanceReadRegistration& observed,
      std::span<const protocol::v2::LanceReadObjectReceipt* const> members,
      const protocol::v2::ObjectStoreExecutionBinding& storage, const std::string& tenant,
      std::shared_ptr<Lease> lease, uint64_t deadlineEpochMs, Lease::Deadline until, Factory factory) {
    if (!lease || !factory || !deadlineEpochMs || members.size() != 2 || !members.front() || !members.back()) {
      throw std::invalid_argument("External Lance requires one exact manifest and one DATA owner");
    }
    initialize(members, lease, deadlineEpochMs, until, std::move(factory), [&](const auto& receipt) {
      (void)resource::requireExternalLanceReadRoute(observed, receipt, storage, tenant,
          storage.qualified_external_lance_read().task_sha256());
    });
  }

  // Separate selected Dataset read owner; metadata can contain only the manifest.
  struct OssSelectedReadTag {};
  LanceOriginalReadOwners(OssSelectedReadTag, const protocol::v2::AcceptedSourceSnapshotRef& accepted,
      std::span<const protocol::v2::LanceReadObjectReceipt* const> members,
      const protocol::v2::ObjectStoreExecutionBinding& storage, const std::string& tenant,
      std::shared_ptr<Lease> lease, uint64_t deadlineEpochMs, Lease::Deadline until,
      Factory factory, std::string_view admissionSha256, bool metadata, bool rowDelete = false) {
    using namespace protocol::v2;
    if (!lease || !factory || deadlineEpochMs == 0 || members.empty()
        || (rowDelete ? (!metadata || members.size() > 259) : (metadata && members.size() != 1))
        || std::any_of(members.begin(), members.end(), [](auto* receipt) { return !receipt; })
        || accepted.tenant_id() != tenant || !accepted.has_catalog()
        || !accepted.dataset_uri().starts_with("oss://") || accepted.exact_revision_scope_sha256().size() != 32
        || members.front()->relative_path() != accepted.manifest_relative_path()
        || !members.front()->has_revision() || members.front()->revision().size_bytes() != accepted.size_bytes()) {
      throw std::invalid_argument("Original OSS Dataset read requires its admitted immutable manifest");
    }
    initialize(members, lease, deadlineEpochMs, until, std::move(factory),
        [&](const LanceReadObjectReceipt& receipt) {
          if (!receipt.has_revision() || receipt.revision().scope_sha256() != accepted.exact_revision_scope_sha256()) {
            throw std::invalid_argument("Original OSS Dataset member differs from its accepted scope");
          }
          (void)resource::requireQualifiedOssSelectedReadRoute(receipt.revision(),
              accepted.dataset_uri() + "/" + receipt.relative_path(), accepted.catalog(), accepted.dataset_uri(),
              storage, tenant, admissionSha256, metadata);
        });
  }

  // Independent original retired Blob candidate, before V191/CAS acceptance.
  // A candidate is not an accepted snapshot and must never construct one to read its receipts.
  struct OssBlobCandidateTag {};
  LanceOriginalReadOwners(OssBlobCandidateTag, const protocol::v2::CatalogExecutionBinding& catalog,
      const resource::OriginalOssBlobRoute& original, const std::string& scope,
      std::span<const protocol::v2::LanceReadObjectReceipt* const> members,
      const protocol::v2::ObjectStoreExecutionBinding& storage, const std::string& originalTenant,
      std::shared_ptr<Lease> originalLease, uint64_t originalDeadlineEpochMs, Lease::Deadline until,
      Factory originalFactory, bool extent = false) {
    using namespace protocol::v2;
    const auto segmentCount = static_cast<size_t>(std::count_if(members.begin(), members.end(), [](auto* receipt) {
      return receipt && receipt->relative_path().starts_with("_pangrova/blob-segments/");
    }));
    const auto packCount = static_cast<size_t>(std::count_if(members.begin(), members.end(), [](auto* receipt) {
      return receipt && receipt->relative_path().starts_with("_pangrova/blob-extents/");
    }));
    if (!originalLease || !originalFactory || !originalDeadlineEpochMs || members.size() < 3
        || (extent ? packCount != 1 || segmentCount != 0 : packCount != 0 || segmentCount > 1)
        || members.size() - segmentCount - packCount > 258
        || scope.size() != 32 || original.role != QualifiedLanceOssBlobWrite::CANDIDATE_OBSERVER || original.input
        || !storage.has_qualified_lance_oss_blob_write() || storage.has_ordinary_oss_write_policy()
        || storage.has_qualified_lance_oss_blob_read() || storage.tenant_id() != originalTenant
        || catalog.SerializeAsString() != storage.catalog().SerializeAsString()
        || storage.qualified_lance_oss_blob_write().scope_sha256() != scope
        || std::any_of(members.begin(), members.end(), [](auto* receipt) { return !receipt; })) {
      throw std::invalid_argument("Original OSS Blob candidate requires its independent read-only owner");
    }
    initialize(members, originalLease, originalDeadlineEpochMs, until, std::move(originalFactory),
        [&](const LanceReadObjectReceipt& receipt) {
          const auto& revision = receipt.revision();
          const auto uri = original.datasetUri + "/" + receipt.relative_path();
          const auto [bucket, key] = resource::requireExactObjectLocation(ExactObjectRevisionRef::PROVIDER_OSS, uri, false);
          (void)bucket;
          if (!receipt.has_revision() || revision.provider() != ExactObjectRevisionRef::PROVIDER_OSS
              || revision.scope_sha256() != scope || revision.object_key() != key
              || !resource::validExactObjectRevisionEnvelope(revision)) {
            throw std::invalid_argument("Original OSS Blob candidate differs from its verified member receipt");
          }
          (void)resource::requireOriginalOssBlobRoute(original, uri, storage, originalTenant);
        });
  }

  // Only the actual original APPEND PREPARE or independent observer may
  // reopen the complete already accepted parent. This creates read callbacks,
  // never a generic provider or a PUT-capable storage object.
  struct OssBlobAppendParentTag {};
  LanceOriginalReadOwners(OssBlobAppendParentTag, const protocol::v2::AcceptedSourceSnapshotRef& accepted,
      const resource::OriginalOssBlobRoute& original,
      std::span<const protocol::v2::LanceReadObjectReceipt* const> members,
      const protocol::v2::ObjectStoreExecutionBinding& storage, const std::string& originalTenant,
      std::shared_ptr<Lease> originalLease, uint64_t originalDeadlineEpochMs, Lease::Deadline until,
      Factory originalFactory, bool typedSuccessor = false) {
    using namespace protocol::v2;
    const auto segmentCount = static_cast<size_t>(std::count_if(members.begin(), members.end(), [](auto* receipt) {
      return receipt && receipt->relative_path().starts_with("_pangrova/blob-segments/");
    }));
    if (!originalLease || !originalFactory || !originalDeadlineEpochMs || members.size() < 2
        || (typedSuccessor ? segmentCount != 0 || members.size() > 642 ||
                accepted.closure_profile() != LANCE_SOURCE_CLOSURE_PROFILE_EXTENT_PACK
            : segmentCount > 1 || members.size() - segmentCount > 256 ||
                accepted.closure_profile() != LANCE_SOURCE_CLOSURE_PROFILE_LEGACY)
        || std::any_of(members.begin(), members.end(), [](auto* receipt) { return !receipt; })
        || accepted.version() == 0 || accepted.tenant_id() != originalTenant || !accepted.has_catalog()
        || accepted.dataset_uri() != original.datasetUri || !accepted.dataset_uri().starts_with("oss://")
        || accepted.exact_revision_scope_sha256().size() != 32
        || members.front()->relative_path() != accepted.manifest_relative_path()
        || !members.front()->has_revision() || members.front()->revision().size_bytes() != accepted.size_bytes()
        || (original.role != QualifiedLanceOssBlobWrite::STAGE_PRODUCER
            && original.role != QualifiedLanceOssBlobWrite::CANDIDATE_OBSERVER) || original.input
        || !storage.has_qualified_lance_oss_blob_write() || storage.has_ordinary_oss_write_policy()
        || storage.has_qualified_lance_oss_blob_read() || storage.tenant_id() != originalTenant
        || accepted.catalog().SerializeAsString() != storage.catalog().SerializeAsString()
        || storage.qualified_lance_oss_blob_write().scope_sha256() != accepted.exact_revision_scope_sha256()) {
      throw std::invalid_argument("Original OSS Blob APPEND requires its exact already accepted parent owner");
    }
    initialize(members, originalLease, originalDeadlineEpochMs, until, std::move(originalFactory),
        [&](const LanceReadObjectReceipt& receipt) {
          const auto& revision = receipt.revision();
          const auto uri = accepted.dataset_uri() + "/" + receipt.relative_path();
          const auto [bucket, key] = resource::requireExactObjectLocation(ExactObjectRevisionRef::PROVIDER_OSS, uri, false);
          (void)bucket;
          if (!receipt.has_revision() || revision.provider() != ExactObjectRevisionRef::PROVIDER_OSS
              || revision.scope_sha256() != accepted.exact_revision_scope_sha256() || revision.object_key() != key
              || !resource::validExactObjectRevisionEnvelope(revision)) {
            throw std::invalid_argument("Original OSS Blob APPEND parent member differs from its exact receipt");
          }
          (void)resource::requireOriginalOssBlobRoute(original, uri, storage, originalTenant);
        });
  }

  // Initial ordinary publication has no accepted manifest. Its existing
  // original finalizer is the governing scope (not a fabricated accepted
  // source or borrow of the maintenance authority).
  // Caller and SDK independently require ordered DATA slots followed by one
  // TRANSACTION, or one EMPTY_TRANSACTION per winner; no dummy read slots.
  LanceOriginalReadOwners(const protocol::v2::CatalogExecutionBinding& catalog, const std::string& root,
      const std::string& scope, std::span<const protocol::v2::LanceReadObjectReceipt* const> members,
      const protocol::v2::ObjectStoreExecutionBinding& storage, const std::string& originalTenant,
      std::shared_ptr<Lease> originalLease, uint64_t originalDeadlineEpochMs, Lease::Deadline until,
      Factory originalFactory) {
    using namespace protocol::v2;
    if (!originalLease || !originalFactory || !originalDeadlineEpochMs || members.empty() ||
        members.size() > 512 || scope.size() != 32 ||
        storage.tenant_id() != originalTenant || catalog.SerializeAsString() != storage.catalog().SerializeAsString() ||
        std::any_of(members.begin(), members.end(), [](auto* receipt) { return !receipt; })) {
      throw std::invalid_argument("Original initial publication requires its exact joined receipt cohort");
    }
    const auto provider = resource::ordinaryFileProvider(storage);
    const auto originalCatalog = catalog.SerializeAsString();
    initialize(members, originalLease, originalDeadlineEpochMs, until, std::move(originalFactory),
        [&](const LanceReadObjectReceipt& receipt) {
          const auto& revision = receipt.revision();
          if (!receipt.has_revision() || revision.provider() != provider ||
              revision.scope_sha256() != scope || !resource::validExactObjectRevisionEnvelope(revision)) {
            throw std::invalid_argument("Original ordinary receipt differs from its exact managed write scope");
          }
          const auto uri = root + "/" + receipt.relative_path();
          (void)resource::requireOrdinaryFileRoute({revision.provider(), uri, revision.object_key(),
              scope, originalCatalog, root, resource::ExactObjectRouteProfile::ManagedSource}, storage, originalTenant);
        });
  }

  ~LanceOriginalReadOwners() {
    // The original Rust ABI clears each transferred slot even on a failed
    // cursor open. Release only those which never transferred.
    for (auto& slot : slots_) {
      if (slot.owner) slot.close(slot.owner);
    }
  }
  LanceOriginalReadOwners(const LanceOriginalReadOwners&) = delete;
  LanceOriginalReadOwners& operator=(const LanceOriginalReadOwners&) = delete;

  std::span<LanceCJoinedReadOwner> slots() noexcept { return slots_; }

 private:
  using Validator = std::function<void(const protocol::v2::LanceReadObjectReceipt&)>;
  void initialize(std::span<const protocol::v2::LanceReadObjectReceipt* const> members,
      const std::shared_ptr<Lease>& originalLease, uint64_t originalDeadlineEpochMs, Lease::Deadline until,
      Factory originalFactory, const Validator& validate) {
    const auto deadline = originalLease->exactReadDeadline(originalDeadlineEpochMs);
    if (!deadline) throw resource::ScopedRangeReadError(resource::RangeStatus::DEADLINE);
    originalLease->requireReadActive(*deadline, until);
    const auto factory = std::make_shared<const Factory>(std::move(originalFactory));
    // Local-only owner allocation. Open each physical reader lazily after
    // the SDK consumes the original exact selection, not at cohort assembly.
    std::vector<std::unique_ptr<Object>> contexts;
    contexts.reserve(members.size());
    for (const auto* receipt : members) {
      validate(*receipt);
      contexts.push_back(std::make_unique<Object>(*receipt, originalLease, originalDeadlineEpochMs, until, factory));
    }
    slots_.reserve(contexts.size());
    for (const auto& context : contexts) {
      slots_.push_back({context.get(), &stat, &read, &cancel, &close});
    }
    for (auto& context : contexts) (void)context.release();
  }

  using Status = resource::RangeStatus;
  static int32_t code(Status status) noexcept { return -static_cast<int32_t>(status); }

  class Object final {
   public:
    Object(const protocol::v2::LanceReadObjectReceipt& receipt, std::shared_ptr<Lease> lease,
        uint64_t epoch, Lease::Deadline until, std::shared_ptr<const Factory> factory)
        : receipt_(receipt), lease_(std::move(lease)), epoch_(epoch), until_(until),
          factory_(std::move(factory)) {}

    const resource::ScopedVersionReadLease& reader() {
      // An object owns only its scoped reader, not the overall task. Every
      // callback enters the actual original credential/task drain fences.
      std::call_once(opened_, [&] {
        try {
          reader_.reset(new resource::ScopedVersionReadLease(
              resource::ScopedVersionReadLease::openRetained(receipt_.revision(), lease_, epoch_, until_,
                  [&](const auto& version) {
                    if (&version != &receipt_.revision() &&
                        version.SerializeAsString() != receipt_.revision().SerializeAsString()) {
                      throw std::invalid_argument("Retained reader requires its original full member");
                    }
                    return (*factory_)(receipt_);
                  })));
        } catch (...) {
          // A failed original open is terminal for this owner, not a retry
          // with a newly resolved provider or credential.
          failure_ = std::current_exception();
        }
      });
      if (failure_) std::rethrow_exception(failure_);
      if (!reader_) throw std::logic_error("Original retained reader did not open");
      return *reader_;
    }
    Lease::Deadline until() const noexcept { return until_; }
    void cancelTask() const noexcept { lease_->requestTaskCancel(); }

   private:
    const protocol::v2::LanceReadObjectReceipt receipt_;
    const std::shared_ptr<Lease> lease_;
    const uint64_t epoch_;
    const Lease::Deadline until_;
    const std::shared_ptr<const Factory> factory_;
    std::once_flag opened_;
    std::unique_ptr<resource::ScopedVersionReadLease> reader_;
    std::exception_ptr failure_;
  };

  static int32_t stat(void* opaque, LanceCObjectStat* out) noexcept {
    if (!out) return code(Status::INVALID_RANGE);
    *out = {};
    if (!opaque) return code(Status::INVALID_RANGE);
    try {
      auto& object = *static_cast<Object*>(opaque);
      const auto observed = object.reader().statExact(object.until());
      if (observed.version.empty() || observed.version.size() > sizeof(out->version) ||
          (observed.etag && observed.etag->size() > sizeof(out->etag))) return code(Status::RESPONSE);
      LanceCObjectStat result{};
      result.size = observed.size;
      result.last_modified_seconds = observed.lastModified.time_since_epoch().count();
      result.version_len = static_cast<uint32_t>(observed.version.size());
      std::copy(observed.version.begin(), observed.version.end(), result.version);
      if (observed.etag) {
        result.etag_len = static_cast<uint32_t>(observed.etag->size());
        std::copy(observed.etag->begin(), observed.etag->end(), result.etag);
      }
      *out = result;
      return 0;
    } catch (const resource::ScopedRangeReadError& failure) {
      return code(failure.status());
    } catch (...) {
      return code(Status::TRANSPORT);
    }
  }

  static int32_t read(void* opaque, uint64_t offset, uint8_t* output, size_t count) noexcept {
    if (!opaque || !output || count == 0 || count > resource::kExactReadRangeBytes) {
      return code(Status::INVALID_RANGE);
    }
    std::span<uint8_t> destination(output, count);
    try {
      auto& object = *static_cast<Object*>(opaque);
      auto status = object.reader().readAt(offset, destination, object.until());
      if (status != Status::OK) std::fill(destination.begin(), destination.end(), uint8_t{0});
      return code(status);
    } catch (const resource::ScopedRangeReadError& failure) {
      std::fill(destination.begin(), destination.end(), uint8_t{0});
      return code(failure.status());
    } catch (...) {
      std::fill(destination.begin(), destination.end(), uint8_t{0});
      return code(Status::TRANSPORT);
    }
  }

  static void cancel(void* opaque) noexcept {
    if (opaque) static_cast<Object*>(opaque)->cancelTask();
  }

  static void close(void* opaque) noexcept {
    // The original outer task joins and retires the shared lease. One
    // partition/reader closing must never revoke its sibling's read owner.
    delete static_cast<Object*>(opaque);
  }

  std::vector<LanceCJoinedReadOwner> slots_;
};

}  // namespace pangrova::lance
