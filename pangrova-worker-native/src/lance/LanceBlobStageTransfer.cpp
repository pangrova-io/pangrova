// Copyright (c) Pangrova contributors. Licensed under the Apache License, Version 2.0.
#include "lance/LanceBlobStageTransfer.h"
#include "lance/LanceBlobStageAdmission.h"
#include "lance/LanceBlobInputReader.h"
#include "lance/LanceBlobInputLimits.h"
#include "lance/LanceBlobInputSchema.h"
#include "lance/LanceBlobInputRetention.h"
#include "capabilities/artifact/ImmutableArtifactCache.h"
#include "engine/resource/ExactObjectRoute.h"
#include <arrow/c/bridge.h>
#include <arrow/c/abi.h>

#include "pangrova/protocol/v2/runtime.pb.h"

#include <algorithm>
#include <istream>
#include <streambuf>
#include <unordered_set>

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

std::vector<protocol::v2::ArtifactObject> retainedBlobInputObjects(
    const std::vector<RetainedBlobInputMember>& retained,
    const protocol::v2::ArtifactStorageAuthority& authority,
    const std::string& originalWorkUnit) {
  using namespace protocol::v2;
  if (retained.empty() || retained.size() > blob_input::kMaxInputs || originalWorkUnit.empty()) {
    throw std::invalid_argument("Original Blob retained cohort requires its allocated work unit");
  }
  std::vector<ArtifactObject> objects;
  objects.reserve(retained.size());
  for (size_t ordinal = 0; ordinal < retained.size(); ++ordinal) {
    const auto& member = retained[ordinal];
    const auto& revision = member.revision;
    if (member.ordinal != ordinal || member.rows == 0 || member.objectId.empty() ||
        revision.provider() != resource::ArtifactObjectProvider::S3) {
      throw std::invalid_argument("Original Blob receipt differs from its admitted artifact route");
    }
    ArtifactObject object;
    object.set_object_id(member.objectId);
    object.set_opaque_uri(revision.uri());
    object.set_size_bytes(revision.size());
    object.mutable_checksum()->set_algorithm(Checksum::ALGORITHM_SHA256);
    object.mutable_checksum()->set_digest(revision.sha256());
    object.set_object_role("TABULAR_DATA");
    object.set_source_object_id(originalWorkUnit);
    object.set_row_count(member.rows);
    object.set_ordinal(member.ordinal);
    object.set_scope(ARTIFACT_OBJECT_SCOPE_WORK_UNIT);
    object.set_s3_version_id(revision.version());
    auto* typed = object.mutable_exact_revision();
    typed->set_provider(ExactObjectRevisionRef::PROVIDER_S3);
    typed->set_scope_sha256(authority.exact_revision_scope_sha256());
    const auto location = resource::requireExactObjectLocation(typed->provider(), revision.uri(), false);
    typed->set_object_key(std::string(location.second));
    typed->set_version_id(revision.version());
    typed->set_size_bytes(revision.size());
    resource::requireTypedArtifactRevision(authority, object);
    objects.emplace_back(std::move(object));
  }
  return objects;
}

protocol::v2::LanceOriginalArrowInputFragment retainedBlobInputFragment(
    const std::vector<RetainedBlobInputMember>& retained,
    const protocol::v2::OriginalArrowInputTaskBinding& issued) {
  using namespace protocol::v2;
  if (issued.task_attempt().task_id().empty() || retained.size() > static_cast<size_t>(issued.object_uris_size())) {
    throw std::invalid_argument("Original Blob input receipt requires its issued slot inventory");
  }
  auto objects = retainedBlobInputObjects(retained, issued.storage_authority(), issued.task_attempt().task_id());
  resource::FileContentDigest digest;
  digest.append(issued.SerializeAsString());
  LanceOriginalArrowInputFragment result;
  result.set_contract_version(1);
  *result.mutable_task_attempt() = issued.task_attempt();
  *result.mutable_issued_task() = issued;
  result.mutable_allocation_sha256()->set_algorithm(Checksum::ALGORITHM_SHA256);
  result.mutable_allocation_sha256()->set_digest(digest.finish().sha256);
  uint64_t rows = 0, bytes = 0;
  for (size_t ordinal = 0; ordinal < objects.size(); ++ordinal) {
    auto& object = objects[ordinal];
    if (object.opaque_uri() != issued.object_uris(static_cast<int>(ordinal)) ||
        object.row_count() > blob_input::kMaxRows - rows ||
        object.size_bytes() > blob_input::kMaxInputBytes - bytes) {
      throw std::invalid_argument("Original Blob input receipt differs from issued ordinal or cohort bound");
    }
    rows += object.row_count();
    bytes += object.size_bytes();
    *result.add_objects() = std::move(object);
  }
  result.set_rows_written(rows);
  result.set_input_bytes(bytes);
  return result;
}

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

std::unique_ptr<LanceBlobStageTransfer> LanceBlobStageTransfer::fromRetainedArrowInput(
    const std::vector<protocol::v2::ArtifactObject>& originals,
    const protocol::v2::ArtifactStorageAuthority& authority,
    const std::string& workerStorageBinding,
    const LanceBlobInputSchema& logicalSchema,
    const LanceCBlobStageOptions& options,
    uint64_t expectedRows, uint64_t maximumInputObjectBytes,
    std::shared_ptr<arrow::MemoryPool> pool,
    std::shared_ptr<resource::TaskObjectReadBudget> readBudget,
    std::function<bool()> stopped) {
  if (originals.empty() || originals.size() > blob_input::kMaxInputs || !pool || !readBudget ||
      !stopped || workerStorageBinding.empty() || maximumInputObjectBytes == 0 ||
      maximumInputObjectBytes > blob_input::kMaxInputBytes || expectedRows == 0 || expectedRows > blob_input::kMaxRows ||
      options.input_bytes == 0 || options.input_bytes > blob_input::kMaxInputBytes) {
    throw std::invalid_argument("Managed Blob requires its original bounded Arrow input and task grant");
  }
  // Admit the entire ordered cohort before touching storage. The already
  // authorized exact object route owns S3/OSS qualification, not this reader.
  uint64_t rows = 0;
  uint64_t bytes = 0;
  std::unordered_set<std::string> identifiers;
  std::unordered_set<std::string> locations;
  for (const auto& input : originals) {
    if (!input.has_exact_revision() || input.object_id().empty() ||
        !identifiers.insert(input.object_id()).second || !locations.insert(input.opaque_uri()).second ||
        input.row_count() == 0 || input.row_count() > expectedRows - rows ||
        input.size_bytes() == 0 || input.size_bytes() > maximumInputObjectBytes - bytes ||
        input.checksum().algorithm() != protocol::v2::Checksum::ALGORITHM_SHA256 ||
        input.checksum().digest().size() != 32 || !input.encryption_key_ref().empty()) {
      throw std::invalid_argument("Managed Blob input exceeds the original immutable cohort");
    }
    resource::requireTypedArtifactRevision(authority, input);
    rows += input.row_count();
    bytes += input.size_bytes();
  }
  if (rows != expectedRows) throw std::invalid_argument("Managed Blob input row closure differs");
  std::vector<artifact::MaterializedArtifact> leases;
  std::vector<artifact::TabularRangeFile> files;
  leases.reserve(originals.size());
  files.reserve(originals.size());
  uint64_t remaining = maximumInputObjectBytes;
  const auto cancelled = [&] { return readBudget->stopped() || stopped(); };
  const auto originalAuthority = authority.SerializeAsString();
  for (const auto& input : originals) {
    auto lease = artifact::ImmutableArtifactCache::instance().materialize(input, remaining, readBudget,
        workerStorageBinding, originalAuthority, cancelled);
    files.push_back({lease.local_path, lease.size_bytes, input.checksum().digest(),
        input.row_count(), 0, input.row_count()});
    remaining -= input.size_bytes();
    leases.push_back(std::move(lease));
  }
  auto reader = LanceBlobInputReader::open(std::move(files), logicalSchema.schema(),
      expectedRows, maximumInputObjectBytes, std::move(pool), cancelled);
  if (!reader.ok()) throw std::runtime_error("Managed Blob input verification failed: " + reader.status().ToString());
  ArrowArrayStream stream{};
  auto status = arrow::ExportRecordBatchReader(std::move(*reader), &stream);
  if (!status.ok()) throw std::runtime_error("Managed Blob Arrow stream export failed: " + status.ToString());
  struct StreamGuard {
    ArrowArrayStream& stream;
    ~StreamGuard() { if (stream.release) stream.release(&stream); }
  } guard{stream};
  return std::make_unique<LanceBlobStageTransfer>(stream, options);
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
