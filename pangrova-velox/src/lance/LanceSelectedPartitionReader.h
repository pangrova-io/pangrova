#pragma once
#include "lance/LanceSqlReadPurpose.h"

#include <cstdint>
#include <memory>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include <google/protobuf/io/zero_copy_stream_impl_lite.h>
#include <google/protobuf/io/coded_stream.h>

#include "lance/LanceSelectedReadOwners.h"
#include "lance_c_ffi.h"

namespace pangrova::lance {

class LanceSelectedPartitionReader;

// The selected SDK task is subordinate to the already admitted Worker task.
// One instance is shared by that task's selected partition readers. It does
// not admit a read, resolve credentials, own the outer drain or alter the
// separate ordinary READ gate.
class LanceSelectedReadTask final {
 public:
  using Lease = resource::StorageReadLease;

  LanceSelectedReadTask(std::shared_ptr<Lease> originalLease, uint64_t originalDeadlineEpochMs,
      Lease::Deadline until, uint64_t rowBound, uint64_t metadataBytes, uint64_t decodedBytes)
      : lease_(std::move(originalLease)), epoch_(originalDeadlineEpochMs), until_(until) {
    if (!lease_) throw std::invalid_argument("Selected read requires the original Worker task lease");
    deadline_ = lease_->exactReadDeadline(epoch_);
    requireActive();
    if (lance_ffi_abi_version() != PANGROVA_LANCE_C_FFI_ABI_VERSION) {
      throw std::runtime_error("Selected Lance C FFI ABI version mismatch");
    }
    handle_.reset(lance_ffi_selected_read_task_open(epoch_, rowBound, metadataBytes, decodedBytes));
    if (!handle_) throw failure("Cannot open original selected Lance task");
    requireActive();
  }

  // Each cursor retains this task. Thus the SDK close joins after the last
  // cursor releases its object owners and cannot race with a cursor call.
  // The outer Worker task still owns its distinct StorageReadLease retirement.
  LanceSelectedReadTask(const LanceSelectedReadTask&) = delete;
  LanceSelectedReadTask& operator=(const LanceSelectedReadTask&) = delete;

  void requireActive() const {
    if (!deadline_) throw resource::ScopedRangeReadError(resource::RangeStatus::DEADLINE);
    lease_->requireReadActive(*deadline_, until_);
  }

 private:
  friend class LanceSelectedPartitionReader;
  struct Deleter {
    void operator()(LanceCSelectedReadTask* handle) const noexcept {
      (void)lance_ffi_selected_read_task_close(handle);
    }
  };
  static std::runtime_error failure(const char* operation) {
    const auto* error = lance_ffi_last_error();
    return std::runtime_error(std::string(operation) + (error ? std::string(": ") + error : ""));
  }

  const std::shared_ptr<Lease> lease_;
  const uint64_t epoch_;
  const Lease::Deadline until_;
  std::shared_ptr<const resource::ScopedTaskReadDeadline> deadline_;
  std::unique_ptr<LanceCSelectedReadTask, Deleter> handle_;
};

// One non-concurrent scan-driver cursor. After successful SDK consumption,
// the caller owns its returned Arrow C Data, including on a subsequent host
// checkpoint or import failure. The original typed receipt and provider
// factory are the same ones already selected by the Worker task owner.
class LanceSelectedPartitionReader final {
 public:
  LanceSelectedPartitionReader(std::shared_ptr<const LanceSelectedReadTask> task,
      const protocol::v2::ScanPartitionDetail& partition,
      const protocol::v2::ObjectStoreExecutionBinding& storage, const std::string& originalTenant,
      LanceSelectedReadOwners::Factory originalFactory,
      std::shared_ptr<const void> cursorWindow = {})
      : cursor_window_(std::move(cursorWindow)), task_(std::move(task)) {
    if (!task_) throw std::invalid_argument("Selected partition requires its original SDK task");
    task_->requireActive();
    // The SDK's existing wire bound, checked before allocating/serializing.
    const auto size = partition.ByteSizeLong();
    if (!size || size > 2 * 1024 * 1024) {
      throw std::invalid_argument("Selected partition exceeds its original wire bound");
    }
    std::string canonical(size, '\0');
    {
      google::protobuf::io::ArrayOutputStream output(canonical.data(), static_cast<int>(size));
      google::protobuf::io::CodedOutputStream coded(&output);
      coded.SetSerializationDeterministic(true);
      if (!partition.SerializeToCodedStream(&coded) || coded.HadError()) {
        throw std::runtime_error("Cannot encode original selected partition");
      }
    }
    LanceSelectedReadOwners owners(partition, storage, originalTenant, task_->lease_, task_->epoch_,
        task_->until_, std::move(originalFactory));
    auto slots = owners.slots();
    const auto open = storage.has_qualified_lance_oss_selected_read() || storage.has_qualified_external_lance_read()
        ? lance_ffi_selected_oss_partition_open : lance_ffi_selected_partition_open;
    handle_.reset(open(task_->handle_.get(),
        reinterpret_cast<const uint8_t*>(canonical.data()), canonical.size(), slots.data(), slots.size()));
    if (!handle_) throw LanceSelectedReadTask::failure("Cannot open original selected Lance partition");
    task_->requireActive();
    const auto& columns = hasSqlRead(partition)
        ? visitSqlRead(partition,[](const auto& proof)->const auto& {return proof.physical_projection();}) : partition.exact_read_receipts().physical_projection();
    projection_.assign(columns.begin(), columns.end());
  }

  // Official scalar selection is a distinct typed whole-snapshot cursor,
  // subordinate to the same already admitted original task owner. It has
  // no generic FileDetail, public route or independent storage authority.
  LanceSelectedPartitionReader(std::shared_ptr<const LanceSelectedReadTask> task,
      const protocol::v2::LanceScalarIndexReadSelection& selection,
      const protocol::v2::ObjectStoreExecutionBinding& storage, const std::string& originalTenant,
      LanceSelectedReadOwners::Factory originalFactory,
      std::shared_ptr<const void> cursorWindow = {})
      : cursor_window_(std::move(cursorWindow)), task_(std::move(task)) {
    if (!task_ || !selection.has_accepted_snapshot() || !selection.has_exact_read_receipts()) {
      throw std::invalid_argument("Selected scalar requires its original admitted SDK task");
    }
    task_->requireActive();
    const auto size = selection.ByteSizeLong();
    if (!size || size > 2 * 1024 * 1024) {
      throw std::invalid_argument("Selected scalar exceeds its original wire bound");
    }
    std::string canonical(size, '\0');
    {
      google::protobuf::io::ArrayOutputStream output(canonical.data(), static_cast<int>(size));
      google::protobuf::io::CodedOutputStream coded(&output);
      coded.SetSerializationDeterministic(true);
      if (!selection.SerializeToCodedStream(&coded) || coded.HadError()) {
        throw std::runtime_error("Cannot encode original selected scalar query");
      }
    }
    const auto& receipts = selection.exact_read_receipts();
    if (!receipts.has_manifest() || receipts.objects_size() == 0 || receipts.objects_size() >= 256 ||
        receipts.physical_projection_size() == 0) {
      throw std::invalid_argument("Selected scalar lacks its bounded original receipt cohort");
    }
    const bool multi = !selection.contributor_uuids().empty();
    const bool exactResidual = !selection.residual_coverage_sha256().empty();
    if ((exactResidual && (selection.contributor_uuids_size() != 2 ||
        selection.residual_coverage_sha256().size() != 32)) ||
        exactResidual != storage.qualified_lance_scalar_read().exact_residual()) {
      throw std::invalid_argument("Selected residual scalar differs from its original Worker-local qualification");
    }
    if (multi && ((selection.contributor_uuids_size() != 2 && selection.contributor_uuids_size() != 3) ||
        storage.qualified_lance_scalar_read().exact_contributors() !=
            static_cast<uint32_t>(selection.contributor_uuids_size()) ||
        !storage.has_qualified_lance_scalar_read() ||
        !storage.qualified_lance_scalar_read().metadata_request_sha256().empty())) {
      throw std::invalid_argument("Selected multi-contributor scalar requires its original physical task qualification");
    }
    std::vector<const protocol::v2::LanceReadObjectReceipt*> members{&receipts.manifest()};
    members.reserve(static_cast<size_t>(receipts.objects_size()) + 1);
    for (const auto& receipt : receipts.objects()) members.push_back(&receipt);
    LanceOriginalReadOwners owners(selection.accepted_snapshot(), members, storage, originalTenant,
        task_->lease_, task_->epoch_, task_->until_, std::move(originalFactory),
        storage.has_oss() ? LanceOriginalReadOwners::OriginalRead::OssScalarSelection
                          : LanceOriginalReadOwners::OriginalRead::S3);
    auto slots = owners.slots();
    const auto openScalar = exactResidual ? lance_ffi_selected_exact_residual_scalar_open
        : selection.contributor_uuids_size() == 3 ? lance_ffi_selected_exact_three_scalar_open
        : multi ? lance_ffi_selected_exact_two_scalar_open : lance_ffi_selected_scalar_open;
    handle_.reset(openScalar(task_->handle_.get(),
        reinterpret_cast<const uint8_t*>(canonical.data()), canonical.size(), slots.data(), slots.size()));
    if (!handle_) throw LanceSelectedReadTask::failure("Cannot open original selected scalar query");
    task_->requireActive();
    projection_.assign(receipts.physical_projection().begin(), receipts.physical_projection().end());
  }

  // Official ranked selection is a distinct typed whole-snapshot cursor,
  // subordinate to the same already admitted original task owner. It has
  // no generic FileDetail, public route or independent storage authority.
  LanceSelectedPartitionReader(std::shared_ptr<const LanceSelectedReadTask> task,
      const protocol::v2::LanceOfficialIndexReadSelection& selection,
      const protocol::v2::ObjectStoreExecutionBinding& storage, const std::string& originalTenant,
      LanceSelectedReadOwners::Factory originalFactory,
      std::shared_ptr<const void> cursorWindow = {})
      : cursor_window_(std::move(cursorWindow)), task_(std::move(task)) {
    if (!task_ || !selection.has_accepted_snapshot() || !selection.has_exact_read_receipts()) {
      throw std::invalid_argument("Selected official index requires its original admitted SDK task");
    }
    task_->requireActive();
    const auto size = selection.ByteSizeLong();
    if (!size || size > 2 * 1024 * 1024) {
      throw std::invalid_argument("Selected official index exceeds its original wire bound");
    }
    std::string canonical(size, '\0');
    {
      google::protobuf::io::ArrayOutputStream output(canonical.data(), static_cast<int>(size));
      google::protobuf::io::CodedOutputStream coded(&output);
      coded.SetSerializationDeterministic(true);
      if (!selection.SerializeToCodedStream(&coded) || coded.HadError()) {
        throw std::runtime_error("Cannot encode original selected official index query");
      }
    }
    const auto& receipts = selection.exact_read_receipts();
    if (!receipts.has_manifest() || receipts.objects_size() == 0 || receipts.objects_size() >= 256 ||
        receipts.physical_projection_size() == 0) {
      throw std::invalid_argument("Selected official index lacks its bounded original receipt cohort");
    }
    std::vector<const protocol::v2::LanceReadObjectReceipt*> members{&receipts.manifest()};
    members.reserve(static_cast<size_t>(receipts.objects_size()) + 1);
    for (const auto& receipt : receipts.objects()) members.push_back(&receipt);
    LanceOriginalReadOwners owners(selection.accepted_snapshot(), members, storage, originalTenant,
        task_->lease_, task_->epoch_, task_->until_, std::move(originalFactory));
    auto slots = owners.slots();
    handle_.reset(lance_ffi_selected_official_index_open(task_->handle_.get(),
        reinterpret_cast<const uint8_t*>(canonical.data()), canonical.size(), slots.data(), slots.size()));
    if (!handle_) throw LanceSelectedReadTask::failure("Cannot open original selected official index query");
    task_->requireActive();
    projection_.assign(receipts.physical_projection().begin(), receipts.physical_projection().end());
    projection_.push_back(selection.spec().has_vector() ? "_distance" : "_score");
  }

  // Original immutable Dataset event stage; data arrives through the same
  // SDK task/cursor and synchronous Arrow C Data as every selected read.
  LanceSelectedPartitionReader(std::shared_ptr<const LanceSelectedReadTask> task,
      const protocol::v2::LanceRealtimeHistoryReadSelection& selection,
      const protocol::v2::ObjectStoreExecutionBinding& storage, const std::string& originalTenant,
      LanceSelectedReadOwners::Factory originalFactory, uint64_t originalReadBytes,
      std::shared_ptr<const void> cursorWindow = {})
      : cursor_window_(std::move(cursorWindow)), task_(std::move(task)) {
    if (!task_ || !selection.has_stage() || !selection.stage().has_accepted_base() ||
        !selection.stage().has_staged_fragment() || !selection.has_manifest() ||
        !selection.has_physical_cohort_sha256() || selection.members_size() <= 0 ||
        selection.members_size() + 2 > 256 || selection.physical_projection_size() == 0 ||
        !storage.has_qualified_lance_realtime_history_read() || originalReadBytes == 0) {
      throw std::invalid_argument("Retained event history lacks its original Dataset read owner");
    }
    task_->requireActive();
    const auto size = selection.ByteSizeLong();
    if (!size || size > 2 * 1024 * 1024) {
      throw std::invalid_argument("Selected event stage exceeds its original wire bound");
    }
    std::string canonical(size, '\0');
    {
      google::protobuf::io::ArrayOutputStream output(canonical.data(), static_cast<int>(size));
      google::protobuf::io::CodedOutputStream coded(&output);
      coded.SetSerializationDeterministic(true);
      if (!selection.SerializeToCodedStream(&coded) || coded.HadError()) {
        throw std::runtime_error("Cannot encode original retained event selection");
      }
    }
    std::vector<const protocol::v2::LanceReadObjectReceipt*> members{
        &selection.manifest(), &selection.stage().staged_fragment()};
    members.reserve(static_cast<size_t>(selection.members_size()) + 2);
    for (const auto& member : selection.members()) {
      if (!member.has_receipt()) throw std::invalid_argument("Missing retained event physical receipt");
      members.push_back(&member.receipt());
    }
    LanceOriginalReadOwners owners(selection.stage().accepted_base(), members, storage,
        originalTenant, task_->lease_, task_->epoch_, task_->until_, std::move(originalFactory));
    auto slots = owners.slots();
    handle_.reset(lance_ffi_selected_realtime_history_open(task_->handle_.get(),
        reinterpret_cast<const uint8_t*>(canonical.data()), canonical.size(),
        slots.data(), slots.size(), originalReadBytes));
    if (!handle_) throw LanceSelectedReadTask::failure("Cannot open original retained event cursor");
    task_->requireActive();
    projection_.assign(selection.physical_projection().begin(), selection.physical_projection().end());
  }

  LanceSelectedPartitionReader(const LanceSelectedPartitionReader&) = delete;
  LanceSelectedPartitionReader& operator=(const LanceSelectedPartitionReader&) = delete;

  void requireActive() const { task_->requireActive(); }
  const std::vector<std::string>& projection() const noexcept { return projection_; }

  // Original full physical base schema. Caller supplies an empty C Data slot.
  void schema(struct ArrowSchema* out) const {
    requireActive();
    if (lance_ffi_selected_partition_schema(handle_.get(), out) != 0) {
      throw LanceSelectedReadTask::failure("Cannot read original selected Lance schema");
    }
    requireActive();
  }

  void projectStructChildren(const uint32_t (*pairs)[2], size_t count) {
    requireActive();
    if (lance_ffi_selected_partition_project_struct_children(handle_.get(), pairs, count) != 0) {
      throw LanceSelectedReadTask::failure("Cannot narrow original selected STRUCT columns");
    }
    requireActive();
  }

  // Successful output always retains the pre/post host check even if all
  // bytes came from SDK caches. Caller must close this cursor after any
  // terminal failure including a downstream Arrow import failure.
  int32_t next(uint64_t maxRows, struct ArrowArray* outArray, struct ArrowSchema* outSchema) {
    requireActive();
    const auto status = lance_ffi_selected_partition_next(handle_.get(), maxRows, outArray, outSchema);
    if (status < 0) throw LanceSelectedReadTask::failure("Cannot read original selected Lance partition");
    requireActive();
    return status;
  }

 private:
  struct Deleter {
    void operator()(LanceCSelectedPartition* cursor) const noexcept {
      lance_ffi_selected_partition_close(cursor);
    }
  };
  // Reverse destruction order: cursor first, then its SDK task reference.
  // The aggregate window is released last, so zero live windows proves that
  // task retirement no longer races with any cursor's retained SDK reference.
  const std::shared_ptr<const void> cursor_window_;
  const std::shared_ptr<const LanceSelectedReadTask> task_;
  std::unique_ptr<LanceCSelectedPartition, Deleter> handle_;
  std::vector<std::string> projection_;
};

}  // namespace pangrova::lance
