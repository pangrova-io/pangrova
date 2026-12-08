// Copyright (c) Pangrova contributors. Licensed under the Apache License, Version 2.0.
#pragma once

#include <array>
#include <memory>
#include <vector>
#include "engine/resource/ScopedArtifactStorage.h"
#include "lance_c_ffi.h"
#include "pangrova/protocol/v2/result.pb.h"

namespace arrow { class Schema; class MemoryPool; }

namespace pangrova::lance {
class LanceBlobInputSchema;
struct RetainedBlobInputMember;

// Bound by the original publisher, never inferred from observing an SDK
// filename. The provider key and the SDK-relative member are separate facts.
struct SealedBlobMember {
  uint32_t role;
  std::string relativePath;
  resource::FileContentIdentity content;
};

struct BlobMemberIntent {
  std::array<uint8_t, 32> intent;
  std::array<uint8_t, 32> inventory;
  uint32_t ordinal;
  uint32_t role;
  std::string relativePath;
  std::string datasetUri;
  std::string originalUri;
  resource::FileContentIdentity content;
};

// The host implementing this contract owns the persisted, fenced reservation.
// start() is one-shot, not a retry; record() must retain a successful PUT even
// if the live task was cancelled in flight. Failures never erase a queued or
// ambiguous write. No default implementation impersonates this authority.
class OriginalBlobMember {
 public:
  virtual ~OriginalBlobMember() = default;
  virtual const BlobMemberIntent& intent() const = 0;
  virtual void requireCurrent() const = 0;
  virtual void start() = 0;
  virtual void record(const resource::ArtifactObjectRevision& revision) = 0;
  virtual resource::ArtifactObjectRevision acknowledged() const = 0;
  virtual void confirm(const resource::ArtifactObjectRevision& revision) = 0;
};

// Convert actual, retained input receipts to the exact artifact representation
// consumed by the existing cache. Only the already admitted S3 typed route is
// supported here; Native OSS receipts require separate transport qualification.
std::vector<protocol::v2::ArtifactObject> retainedBlobInputObjects(
    const std::vector<RetainedBlobInputMember>& retained,
    const protocol::v2::ArtifactStorageAuthority& authority,
    const std::string& originalWorkUnit);

// Encode the original issued input receipt after the durable owner has
// recorded every member's actual provider acknowledgement.
protocol::v2::LanceOriginalArrowInputFragment retainedBlobInputFragment(
    const std::vector<RetainedBlobInputMember>& retained,
    const protocol::v2::OriginalArrowInputTaskBinding& issued);

// One task, one process. Never serialize a pointer or a private spill path.
class LanceBlobStageTransfer final {
 public:
  LanceBlobStageTransfer(ArrowArrayStream& input, const LanceCBlobStageOptions& options);
  // Only the original, already authorized Worker input receipts and logical
  // Arrow schema are accepted. The caller retains its task owner until the
  // SDK consumes the entire stream. No remote RPC takes local paths or payload.
  static std::unique_ptr<LanceBlobStageTransfer> fromRetainedArrowInput(
      const std::vector<protocol::v2::ArtifactObject>& originals,
      const protocol::v2::ArtifactStorageAuthority& authority,
      const std::string& workerStorageBinding,
      const LanceBlobInputSchema& logicalSchema,
      const LanceCBlobStageOptions& options,
      uint64_t expectedRows, uint64_t maximumInputObjectBytes,
      std::shared_ptr<arrow::MemoryPool> pool,
      std::shared_ptr<resource::TaskObjectReadBudget> readBudget,
      std::function<bool()> stopped);
  const LanceCBlobStageInfo& inventory() const noexcept { return info_; }
  // Canonical cross-process observation of the sealed SDK output. Independent
  // verification and the original issuer are both required before any storage operation.
  std::string describeSealedInventory() const;
  SealedBlobMember member(uint32_t ordinal) const;
  void transfer(OriginalBlobMember& original, resource::ScopedArtifactStorage& storage,
      facebook::velox::memory::MemoryPool& pool, resource::TaskObjectReadBudget& budget,
      std::span<char> scratch);
  // An already acknowledged PUT can be verified after restart without a
  // stage or a second PUT. Confirmation never publishes the dataset.
  static void verifyRecorded(OriginalBlobMember& original, resource::ScopedArtifactStorage& storage,
      resource::TaskObjectReadBudget& budget, std::span<char> scratch);
  // Success proves local retirement only. Failure permits retry.
  void retire();

 private:
  LanceCBlobStageInfo info_{};
  std::vector<SealedBlobMember> members_;
  std::array<uint8_t, 32> intent_{};
  std::array<uint8_t, 16> transaction_{};
  uint64_t timestampNanos_ = 0;
  std::unique_ptr<LanceCBlobStage, decltype(&lance_ffi_blob_stage_close)> stage_{nullptr, lance_ffi_blob_stage_close};
};

}  // namespace pangrova::lance
