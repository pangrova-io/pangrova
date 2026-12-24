// Copyright (c) Pangrova contributors. Licensed under the Apache License, Version 2.0.
#pragma once

#include <array>
#include <memory>
#include <optional>
#include <span>
#include <string_view>
#include <vector>
#include "engine/resource/ScopedArtifactStorage.h"
#include "lance_c_ffi.h"
#include "pangrova/protocol/v2/result.pb.h"

namespace arrow { class Schema; class MemoryPool; }
namespace pangrova::protocol::v2 { class LanceBlobStageInputRequest; class LanceBlobExtentFinalizeInput; class LanceBlobExtentSuccessorWitness; }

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
  bool operator==(const BlobMemberIntent&) const = default;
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
    const protocol::v2::OriginalArrowInputTaskIssuance& issued);

// One task, one process. Never serialize a pointer or a private spill path.
class LanceBlobStageTransfer final {
 public:
  LanceBlobStageTransfer(ArrowArrayStream& input, const LanceCBlobStageOptions& options,
      const LanceCStorage* parentStorage = nullptr, std::string_view parentProof = {}, uint64_t deadlineEpochMs = 0,
      std::string_view retainedMediaProof = {}, std::span<LanceCJoinedReadOwner> joinedParent = {},
      bool extentMigration = false, std::optional<std::string_view> extentSuccessor = std::nullopt,
      std::optional<std::string_view> extentCreate = std::nullopt, std::string_view extentCatalog = {},
      const char* extentDatasetUri = nullptr);
  // Read the exact ordered V269 cohort reopened by the publisher. Each
  // producer retains its independent immutable storage scope. The Worker
  // host supplies its own catalog, tenant, resource grant and private spill
  // directory; the request contains neither credentials nor local paths.
  static std::unique_ptr<LanceBlobStageTransfer> fromElectedArrowInput(
      const protocol::v2::LanceBlobStageInputRequest& request,
      const protocol::v2::CatalogExecutionBinding& catalog,
      const std::string& tenant,
      const google::protobuf::RepeatedPtrField<protocol::v2::ObjectStoreExecutionBinding>& workerStorage,
      const LanceCBlobStageOptions& localGrant,
      std::shared_ptr<arrow::MemoryPool> pool,
      std::shared_ptr<resource::TaskObjectReadBudget> readBudget,
      std::function<bool()> stopped, uint64_t deadlineEpochMs,
      const std::string& datasetUri, const std::string& ownerSha256,
      const protocol::v2::LanceBlobExtentSuccessorWitness* successor = nullptr);
  // Metadata and schema preflight of the complete bounded elected cohort.
  // Does not open objects, resolve storage credentials or grant a stage.
  static LanceBlobInputSchema requireElectedInput(
      const protocol::v2::LanceBlobStageInputRequest& request,
      const protocol::v2::CatalogExecutionBinding& catalog, arrow::MemoryPool* pool);
  const LanceCBlobStageInfo& inventory() const noexcept { return info_; }
  // Canonical cross-process observation of the sealed SDK output. Independent
  // verification and the original issuer are both required before any storage operation.
  std::string describeSealedInventory() const;
  SealedBlobMember member(uint32_t ordinal) const;
  std::optional<std::string> finalizeExtent(const protocol::v2::LanceBlobExtentFinalizeInput& input,
      const std::string& datasetUri, const std::string& scope, bool observe);
  void requireCompleteExtent() const;
  void transfer(OriginalBlobMember& original, resource::ScopedArtifactStorage& storage,
      facebook::velox::memory::MemoryPool& pool, resource::TaskObjectReadBudget& budget,
      std::span<char> scratch);
  // Direct Worker provider PUT after the Coordinator's durable original START.
  // The actual returned version is retained locally before any further I/O;
  // the separate control-plane ACK must persist it before verification.
  resource::ArtifactObjectRevision upload(const BlobMemberIntent& original, resource::ScopedArtifactStorage& storage,
      facebook::velox::memory::MemoryPool& pool, std::span<char> scratch, const std::function<void()>& requireCurrent);
  std::optional<resource::ArtifactObjectRevision> observeUpload(const BlobMemberIntent& original) const;
  static void verifyUploaded(const BlobMemberIntent& original, resource::ScopedArtifactStorage& storage,
      const resource::ArtifactObjectRevision& receipt, resource::TaskObjectReadBudget& budget,
      std::span<char> scratch, const std::function<void()>& requireCurrent);
  // An already acknowledged PUT can be verified after restart without a
  // stage or a second PUT. Confirmation never publishes the dataset.
  static void verifyRecorded(OriginalBlobMember& original, resource::ScopedArtifactStorage& storage,
      resource::TaskObjectReadBudget& budget, std::span<char> scratch);
  // Success proves local retirement only. Failure permits retry.
  void retire();

 private:
  void requireMemberIntent(const BlobMemberIntent& original) const;
  struct Upload {
    std::optional<BlobMemberIntent> original;
    std::unique_ptr<resource::ArtifactObjectRevision> receipt;
  };
  LanceCBlobStageInfo info_{};
  std::vector<int32_t> blobFieldIds_;
  std::vector<SealedBlobMember> members_;
  std::vector<Upload> uploads_;
  std::array<uint8_t, 32> intent_{};
  std::array<uint8_t, 16> transaction_{};
  uint64_t timestampNanos_ = 0;
  bool extentMigration_ = false;
  std::optional<std::string> extentFinalInventory_;
  std::string extentFinalDigest_;
  std::unique_ptr<LanceCBlobStage, decltype(&lance_ffi_blob_stage_close)> stage_{nullptr, lance_ffi_blob_stage_close};
};

}  // namespace pangrova::lance
