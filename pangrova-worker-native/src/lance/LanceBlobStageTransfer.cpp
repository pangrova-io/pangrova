// Copyright (c) Pangrova contributors. Licensed under the Apache License, Version 2.0.
#include "lance/LanceBlobStageTransfer.h"
#include "lance/LanceBlobStageAdmission.h"

#include "pangrova/protocol/v2/runtime.pb.h"

#include <algorithm>
#include <istream>
#include <streambuf>

namespace pangrova::lance {
namespace {
constexpr size_t kWindow = 64 * 1024;
void checkInputs(const BlobMemberIntent& target, const resource::ScopedArtifactStorage& storage,
    std::span<char> scratch) {
  detail::requireMemberPath(target.relativePath);
  if (scratch.empty() || scratch.size() > kWindow || target.content.sha256.size() != 32 ||
      !target.content.size || target.datasetUri.empty() || target.datasetUri.back() == '/' ||
      target.originalUri != target.datasetUri + "/" + target.relativePath ||
      resource::artifactObjectProviderForUri(target.originalUri) != storage.provider()) {
    throw std::invalid_argument("Invalid original Blob member destination or verification window");
  }
}

std::runtime_error sdkFailure(const char* operation) {
  const auto* detail = lance_ffi_last_error();
  return std::runtime_error(std::string(operation) + ": " + (detail ? detail : "no SDK diagnostic"));
}

// Rust exposes a live ordinal, never an open-by-path source. No whole-member
// allocation: even the provider's large read is served in bounded windows.
class MemberInput final : public std::streambuf {
 public:
  MemberInput(const LanceCBlobStage* stage, uint32_t ordinal, uint64_t size, OriginalBlobMember& owner)
      : stage_(stage), ordinal_(ordinal), size_(size), owner_(owner) {}

 protected:
  std::streamsize xsgetn(char* data, std::streamsize requested) override {
    std::streamsize copied = 0;
    while (copied < requested && pos_ < size_) {
      auto part = std::min<uint64_t>({kWindow, size_ - pos_, static_cast<uint64_t>(requested - copied)});
      read(data + copied, part);
      pos_ += part;
      copied += static_cast<std::streamsize>(part);
    }
    return copied;
  }

  int_type underflow() override {
    if (pos_ == size_) return traits_type::eof();
    char value;
    read(&value, 1);
    return traits_type::to_int_type(value);
  }
  int_type uflow() override {
    auto value = underflow();
    if (!traits_type::eq_int_type(value, traits_type::eof())) ++pos_;
    return value;
  }

  pos_type seekoff(off_type offset, std::ios_base::seekdir way, std::ios_base::openmode mode) override {
    if (offset != 0 || way != std::ios_base::beg || mode != std::ios_base::in) return pos_type(-1);
    pos_ = 0;
    return pos_type(0);
  }
  pos_type seekpos(pos_type position, std::ios_base::openmode mode) override {
    return seekoff(off_type(position), std::ios_base::beg, mode);
  }

 private:
  void read(char* dst, size_t count) {
    owner_.requireCurrent();
    if (lance_ffi_blob_stage_read(stage_, ordinal_, pos_, reinterpret_cast<uint8_t*>(dst), count) != 0) {
      throw sdkFailure("Reading original managed Blob member");
    }
  }
  const LanceCBlobStage* stage_;
  uint32_t ordinal_;
  uint64_t size_;
  OriginalBlobMember& owner_;
  uint64_t pos_ = 0;
};

void verify(OriginalBlobMember& original, resource::ScopedArtifactStorage& storage,
    const resource::ArtifactObjectRevision& revision, resource::TaskObjectReadBudget& budget, std::span<char> scratch) {
  const auto& target = original.intent();
  if (revision.provider() != storage.provider() || revision.uri() != target.originalUri ||
      revision.size() != target.content.size || revision.sha256() != target.content.sha256) {
    throw std::runtime_error("Original acknowledged revision differs from the issued Blob member");
  }
  storage.copyVersionedFile(revision, scratch, budget, [](std::string_view) {}, [&] { original.requireCurrent(); });
  original.requireCurrent();
  original.confirm(revision);
}
}  // namespace

LanceBlobStageTransfer::LanceBlobStageTransfer(ArrowArrayStream& input, const LanceCBlobStageOptions& options) {
  std::copy_n(options.intent_sha256, intent_.size(), intent_.begin());
  std::copy_n(options.transaction_uuid, transaction_.size(), transaction_.begin());
  timestampNanos_ = options.timestamp_nanos;
  stage_.reset(lance_ffi_blob_stage_create(&input, &options, &info_));
  if (!stage_) throw sdkFailure("Preparing original managed Blob stage");
  // Admit the entire sealed closure before its first member can consume START.
  // Neither issuing a partial inventory nor discovering an oversized later
  // member after an earlier provider PUT is safe. Only metadata is retained.
  if (!detail::validMemberCount(info_.member_count)) {
    throw std::runtime_error("Invalid original managed Blob stage member count");
  }
  members_.reserve(info_.member_count);
  for (uint32_t ordinal = 0; ordinal < info_.member_count; ++ordinal) {
    LanceCBlobStageMember value{};
    if (lance_ffi_blob_stage_member(stage_.get(), ordinal, &value) != 0) {
      throw sdkFailure("Getting sealed managed Blob member");
    }
    if (!value.path || !value.path_len || value.path_len > detail::kMaxMemberPathBytes) {
      throw std::runtime_error("Sealed managed Blob member exceeds original transfer contract");
    }
    std::string path(reinterpret_cast<const char*>(value.path), value.path_len);
    members_.push_back({value.role, std::move(path),
        {std::string(reinterpret_cast<const char*>(value.sha256), sizeof(value.sha256)), value.size}});
  }
  detail::requireTransferableInventory(members_, info_.total_bytes);
}

std::string LanceBlobStageTransfer::describeSealedInventory() const {
  if (!stage_) throw std::logic_error("Original managed Blob stage is retired");
  using Inventory = protocol::v2::LanceBlobStageInventory;
  Inventory result;
  result.set_publication_intent_sha256(intent_.data(), intent_.size());
  result.set_transaction_uuid(transaction_.data(), transaction_.size());
  result.set_timestamp_nanos(timestampNanos_);
  result.set_inventory_sha256(info_.inventory_sha256, sizeof(info_.inventory_sha256));
  result.set_physical_schema_sha256(info_.physical_schema_sha256, sizeof(info_.physical_schema_sha256));
  result.set_semantic_schema_sha256(info_.semantic_schema_sha256, sizeof(info_.semantic_schema_sha256));
  result.set_blob_field_id(info_.blob_field_id);
  result.set_version(info_.version);
  result.set_rows(info_.row_count);
  result.set_total_bytes(info_.total_bytes);
  for (const auto& fact : members_) {
    auto* value = result.add_members();
    value->set_role(static_cast<Inventory::Member::Role>(fact.role));
    value->set_relative_path(fact.relativePath);
    value->set_size_bytes(fact.content.size);
    value->set_sha256(fact.content.sha256);
  }
  return result.SerializeAsString();
}

SealedBlobMember LanceBlobStageTransfer::member(uint32_t ordinal) const {
  if (!stage_) throw std::logic_error("Original managed Blob stage is retired");
  return members_.at(ordinal);
}

void LanceBlobStageTransfer::transfer(OriginalBlobMember& original, resource::ScopedArtifactStorage& storage,
    facebook::velox::memory::MemoryPool& pool, resource::TaskObjectReadBudget& budget, std::span<char> scratch) {
  original.requireCurrent();
  const auto& intent = original.intent();
  checkInputs(intent, storage, scratch);
  const auto value = member(intent.ordinal);
  if (intent.intent != intent_ ||
      !std::equal(intent.inventory.begin(), intent.inventory.end(), info_.inventory_sha256) ||
      value.role != intent.role || value.relativePath != intent.relativePath ||
      value.content != intent.content) {
    throw std::invalid_argument("Original reservation does not describe this sealed SDK member");
  }
  MemberInput buffer(stage_.get(), intent.ordinal, value.content.size, original);
  std::istream input(&buffer);
  auto draft = resource::ArtifactObjectDraft::inspectReserved(input, intent.originalUri, intent.content, scratch,
      [&] { original.requireCurrent(); });
  original.start();
  const auto result = storage.putVersionedFile(input, draft, &pool);
  // No cancellation checkpoint or further I/O may precede the original ACK.
  original.record(result);
  const auto recorded = original.acknowledged();
  if (result.version() != recorded.version() || !draft.matches(recorded)) {
    throw std::runtime_error("Host did not retain the original Blob member acknowledgement");
  }
  verify(original, storage, recorded, budget, scratch);
}

void LanceBlobStageTransfer::verifyRecorded(OriginalBlobMember& original, resource::ScopedArtifactStorage& storage,
    resource::TaskObjectReadBudget& budget, std::span<char> scratch) {
  original.requireCurrent();
  checkInputs(original.intent(), storage, scratch);
  verify(original, storage, original.acknowledged(), budget, scratch);
}

void LanceBlobStageTransfer::retire() {
  if (stage_ && lance_ffi_blob_stage_retire(stage_.get()) != 0) throw sdkFailure("Retiring managed Blob spill");
  stage_.reset();
}
}  // namespace pangrova::lance
