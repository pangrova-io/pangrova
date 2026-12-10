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
#include "engine/resource/ScopedVersionReadLease.h"
#include "lance_c_ffi.h"

namespace pangrova::lance {

// A private, already admitted selected read cohort. It receives the original
// Worker task lease and a retained-object factory from its original source
// authority. It cannot create a task grant, resolve credentials, discover
// storage objects, substitute the factory or change ordinary READ admission.
// This candidate is consumed by the separate SDK qualification fixture.
class LanceSelectedReadOwners final {
 public:
  using Lease = resource::StorageReadLease;
  using Factory = std::function<std::unique_ptr<resource::ScopedObjectVersionReader>(
      const protocol::v2::LanceReadObjectReceipt&)>;

  LanceSelectedReadOwners(const protocol::v2::ScanPartitionDetail& partition,
      const protocol::v2::ObjectStoreExecutionBinding& storage, const std::string& originalTenant,
      std::shared_ptr<Lease> originalLease, uint64_t originalDeadlineEpochMs, Lease::Deadline until,
      Factory originalFactory) {
    using namespace protocol::v2;
    if (!originalLease || !originalFactory || !originalDeadlineEpochMs ||
        !partition.has_accepted_snapshot() || !partition.has_exact_read_receipts()) {
      throw std::invalid_argument("Selected Lance read requires its original admitted owner");
    }
    const auto& accepted = partition.accepted_snapshot();
    const auto& receipts = partition.exact_read_receipts();
    if (accepted.tenant_id() != originalTenant || !accepted.has_catalog() ||
        !receipts.has_manifest() || receipts.objects_size() > 256 ||
        receipts.physical_projection_size() == 0 || accepted.exact_revision_scope_sha256().size() != 32 ||
        receipts.manifest().relative_path() != accepted.manifest_relative_path() ||
        !receipts.manifest().has_revision() ||
        receipts.manifest().revision().size_bytes() != accepted.size_bytes()) {
      throw std::invalid_argument("Selected Lance read requires its original snapshot and receipt cohort");
    }
    const auto deadline = originalLease->exactReadDeadline(originalDeadlineEpochMs);
    if (!deadline) throw resource::ScopedRangeReadError(resource::RangeStatus::DEADLINE);
    originalLease->requireReadActive(*deadline, until);
    const auto factory = std::make_shared<const Factory>(std::move(originalFactory));
    // Local-only owner allocation. The provider reader is opened lazily by the
    // first actual callback, only after the SDK validates its exact selection.
    // No data-object transport is entered while assembling the cohort.
    std::vector<std::unique_ptr<Object>> contexts;
    contexts.reserve(static_cast<size_t>(receipts.objects_size()) + 1);
    auto add = [&](const LanceReadObjectReceipt& receipt) {
      if (!receipt.has_revision() || receipt.revision().provider() != ExactObjectRevisionRef::PROVIDER_S3 ||
          receipt.revision().scope_sha256() != accepted.exact_revision_scope_sha256()) {
        throw std::invalid_argument("Selected Lance read differs from its qualified original source scope");
      }
      (void)resource::requireRetainedExactObjectRoute(receipt.revision(),
          accepted.dataset_uri() + "/" + receipt.relative_path(), accepted.catalog(), accepted.dataset_uri(),
          resource::ExactObjectRouteProfile::ManagedSource, storage, originalTenant);
      contexts.push_back(std::make_unique<Object>(receipt, originalLease,
          originalDeadlineEpochMs, until, factory));
    };
    add(receipts.manifest());
    for (const auto& receipt : receipts.objects()) add(receipt);
    // Until the complete table has been allocated, unique_ptr owns every
    // context, including exceptional construction. Then the slots own them.
    slots_.reserve(contexts.size());
    for (const auto& context : contexts) {
      slots_.push_back({context.get(), &stat, &read, &cancel, &close});
    }
    for (auto& context : contexts) (void)context.release();
  }

  ~LanceSelectedReadOwners() {
    // The selected Rust ABI clears each transferred slot even on a failed
    // cursor open. Release only those which never transferred.
    for (auto& slot : slots_) {
      if (slot.owner) slot.close(slot.owner);
    }
  }
  LanceSelectedReadOwners(const LanceSelectedReadOwners&) = delete;
  LanceSelectedReadOwners& operator=(const LanceSelectedReadOwners&) = delete;

  std::span<LanceCJoinedReadOwner> slots() noexcept { return slots_; }

 private:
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
