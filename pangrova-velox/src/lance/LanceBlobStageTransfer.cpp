// Copyright (c) Pangrova contributors. Licensed under the Apache License, Version 2.0.
#include "lance/LanceBlobStageTransfer.h"
#include "lance/LanceClosureProfile.h"
#include "lance/LanceStorageContext.h"
#include "lance/LanceBlobStageAdmission.h"
#include "lance/LanceOssBlobRead.h"
#include "lance/LanceBlobStageFields.h"
#include "lance/LanceBlobInputReader.h"
#include "lance/LanceBlobInputLimits.h"
#include "lance/LanceBlobInputSchema.h"
#include "lance/LanceBlobInputRetention.h"
#include "engine/resource/artifact/cache/ImmutableArtifactCache.h"
#include "engine/memory/ArrowMemoryResource.h"
#include "engine/resource/ExactObjectRoute.h"
#include "engine/resource/WorkerStorageAuthority.h"
#include <arrow/c/bridge.h>
#include <arrow/c/abi.h>
#include <arrow/type.h>

#include "pangrova/protocol/v2/runtime.pb.h"

#include <algorithm>
#include <istream>
#include <optional>
#include <string_view>
#include <utility>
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
  MemberInput(const LanceCBlobStage* stage, uint32_t ordinal, uint64_t size, std::function<void()> current)
      : stage_(stage), ordinal_(ordinal), size_(size), current_(std::move(current)) {}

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
    current_();
    if (lance_ffi_blob_stage_read(stage_, ordinal_, pos_, reinterpret_cast<uint8_t*>(dst), count) != 0) {
      throw sdkFailure("Reading original managed Blob member");
    }
  }
  const LanceCBlobStage* stage_;
  uint32_t ordinal_;
  uint64_t size_;
  std::function<void()> current_;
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
  const auto provider = resource::qualifiedArtifactProvider(authority);
  const bool oss = provider == ExactObjectRevisionRef::PROVIDER_OSS;
  for (size_t ordinal = 0; ordinal < retained.size(); ++ordinal) {
    const auto& member = retained[ordinal];
    const auto& revision = member.revision;
    if (member.ordinal != ordinal || member.rows == 0 || member.objectId.empty() ||
        revision.provider() != (oss ? resource::ArtifactObjectProvider::OSS : resource::ArtifactObjectProvider::S3)) {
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
    if (!oss) object.set_s3_version_id(revision.version());
    auto* typed = object.mutable_exact_revision();
    typed->set_provider(provider);
    typed->set_scope_sha256(authority.exact_revision_scope_sha256());
    const auto location = resource::requireExactObjectLocation(typed->provider(), revision.uri(), false);
    typed->set_object_key(std::string(location.second));
    typed->set_version_id(revision.version());
    typed->set_size_bytes(revision.size());
    resource::requireQualifiedArtifactRevision(authority, object);
    objects.emplace_back(std::move(object));
  }
  return objects;
}

protocol::v2::LanceOriginalArrowInputFragment retainedBlobInputFragment(
    const std::vector<RetainedBlobInputMember>& retained,
    const protocol::v2::OriginalArrowInputTaskIssuance& issued) {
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

LanceBlobStageTransfer::LanceBlobStageTransfer(ArrowArrayStream& input, const LanceCBlobStageOptions& options,
    const LanceCStorage* parentStorage, std::string_view parentProof, uint64_t deadlineEpochMs,
    std::string_view retainedMediaProof, std::span<LanceCJoinedReadOwner> joinedParent, bool extentMigration,
    std::optional<std::string_view> extentSuccessor, std::optional<std::string_view> extentCreate,
    std::string_view extentCatalog, const char* extentDatasetUri) {
  extentMigration_ = extentMigration || extentSuccessor.has_value() || extentCreate.has_value();
  if (static_cast<int>(extentMigration) + static_cast<int>(extentSuccessor.has_value()) +
      static_cast<int>(extentCreate.has_value()) > 1) throw std::invalid_argument("Blob extent profiles are exclusive");
  if (extentCreate && (!parentProof.empty() || parentStorage || !joinedParent.empty() || extentCatalog.empty() ||
      !extentDatasetUri || !*extentDatasetUri)) throw std::invalid_argument("Extent CREATE requires its original parentless source");
  if (extentMigration_ && ((!extentCreate && parentProof.empty()) ||
      (!extentSuccessor && !retainedMediaProof.empty()))) {
    throw std::invalid_argument("Original extent conversion requires a complete legacy parent");
  }
  std::copy_n(options.intent_sha256, intent_.size(), intent_.begin());
  std::copy_n(options.transaction_uuid, transaction_.size(), transaction_.begin());
  timestampNanos_ = options.timestamp_nanos;
  if (lance_ffi_abi_version() != PANGROVA_LANCE_C_FFI_ABI_VERSION) {
    throw std::runtime_error("Managed Blob stage requires the matching Lance C ABI");
  }
  if (!joinedParent.empty()) {
    if (parentStorage || parentProof.empty() || deadlineEpochMs == 0) {
      throw std::invalid_argument("Original OSS Blob APPEND requires only its exact joined parent");
    }
    if (extentSuccessor) {
      if (!retainedMediaProof.empty()) {
        stage_.reset(lance_ffi_blob_stage_append_extent_successor_retained_from_joined(&input, &options,
            reinterpret_cast<const uint8_t*>(parentProof.data()), parentProof.size(),
            reinterpret_cast<const uint8_t*>(extentSuccessor->data()), extentSuccessor->size(),
            reinterpret_cast<const uint8_t*>(retainedMediaProof.data()), retainedMediaProof.size(),
            joinedParent.data(), joinedParent.size(), deadlineEpochMs, &info_));
      } else {
        stage_.reset(lance_ffi_blob_stage_append_extent_successor_from_joined(&input, &options,
            reinterpret_cast<const uint8_t*>(parentProof.data()), parentProof.size(),
            reinterpret_cast<const uint8_t*>(extentSuccessor->data()), extentSuccessor->size(),
            joinedParent.data(), joinedParent.size(), deadlineEpochMs, &info_));
      }
    } else if (extentMigration_) {
      stage_.reset(lance_ffi_blob_stage_append_extent_migration_from_joined(&input, &options,
          reinterpret_cast<const uint8_t*>(parentProof.data()), parentProof.size(),
          joinedParent.data(), joinedParent.size(), deadlineEpochMs, &info_));
    } else if (retainedMediaProof.empty()) {
      stage_.reset(lance_ffi_blob_stage_append_from_joined(&input, &options,
          reinterpret_cast<const uint8_t*>(parentProof.data()), parentProof.size(),
          joinedParent.data(), joinedParent.size(), deadlineEpochMs, &info_));
    } else {
      stage_.reset(lance_ffi_blob_stage_append_retained_from_joined(&input, &options,
          reinterpret_cast<const uint8_t*>(parentProof.data()), parentProof.size(),
          reinterpret_cast<const uint8_t*>(retainedMediaProof.data()), retainedMediaProof.size(),
          joinedParent.data(), joinedParent.size(), deadlineEpochMs, &info_));
    }
  } else if (parentProof.empty()) {
    if (!retainedMediaProof.empty()) throw std::invalid_argument("Retained media requires its original parent");
    if (extentCreate) {
      stage_.reset(lance_ffi_blob_stage_create_extent(&input, &options,
          reinterpret_cast<const uint8_t*>(extentCreate->data()), extentCreate->size(),
          reinterpret_cast<const uint8_t*>(extentCatalog.data()), extentCatalog.size(), extentDatasetUri, &info_));
    } else {
      stage_.reset(lance_ffi_blob_stage_create(&input, &options, &info_));
    }
  } else {
    if (!parentStorage || deadlineEpochMs == 0) {
      throw std::invalid_argument("Managed Blob APPEND requires its original retained parent lease");
    }
    if (extentSuccessor) {
      if (!retainedMediaProof.empty()) {
        stage_.reset(lance_ffi_blob_stage_append_extent_successor_retained(&input, &options, parentStorage,
            reinterpret_cast<const uint8_t*>(parentProof.data()), parentProof.size(),
            reinterpret_cast<const uint8_t*>(extentSuccessor->data()), extentSuccessor->size(),
            reinterpret_cast<const uint8_t*>(retainedMediaProof.data()), retainedMediaProof.size(), deadlineEpochMs, &info_));
      } else {
        stage_.reset(lance_ffi_blob_stage_append_extent_successor(&input, &options, parentStorage,
            reinterpret_cast<const uint8_t*>(parentProof.data()), parentProof.size(),
            reinterpret_cast<const uint8_t*>(extentSuccessor->data()), extentSuccessor->size(), deadlineEpochMs, &info_));
      }
    } else if (extentMigration_) {
      stage_.reset(lance_ffi_blob_stage_append_extent_migration(&input, &options, parentStorage,
          reinterpret_cast<const uint8_t*>(parentProof.data()), parentProof.size(), deadlineEpochMs, &info_));
    } else if (retainedMediaProof.empty()) {
      stage_.reset(lance_ffi_blob_stage_append(&input, &options, parentStorage,
          reinterpret_cast<const uint8_t*>(parentProof.data()), parentProof.size(), deadlineEpochMs, &info_));
    } else {
      stage_.reset(lance_ffi_blob_stage_append_retained(&input, &options, parentStorage,
          reinterpret_cast<const uint8_t*>(parentProof.data()), parentProof.size(),
          reinterpret_cast<const uint8_t*>(retainedMediaProof.data()), retainedMediaProof.size(),
          deadlineEpochMs, &info_));
    }
  }
  if (!stage_) throw sdkFailure("Preparing original managed Blob stage");
  // The qualified original source publisher remains singleton.
  if (info_.blob_field_count != 1) {
    throw std::runtime_error("Managed Blob publication requires one qualified SDK field");
  }
  blobFieldIds_ = detail::freezeBlobStageFieldIds(info_, [&](uint32_t ordinal) {
    int32_t fieldId = -1;
    if (lance_ffi_blob_stage_field_id(stage_.get(), ordinal, &fieldId) != 0) {
      throw sdkFailure("Getting stable managed Blob field ID");
    }
    return fieldId;
  });
  // Admit the entire sealed closure before its first member can consume START.
  // Neither issuing a partial inventory nor discovering an oversized later
  // member after an earlier provider PUT is safe. Only metadata is retained.
  if (!detail::validMemberCount(info_.member_count)) {
    throw std::runtime_error("Invalid original managed Blob stage member count");
  }
  members_.reserve(info_.member_count + (extentMigration_ ? 1 : 0));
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
  uploads_.reserve(members_.capacity());
  uploads_.resize(members_.size());
}

LanceBlobInputSchema LanceBlobStageTransfer::requireElectedInput(
    const protocol::v2::LanceBlobStageInputRequest& request,
    const protocol::v2::CatalogExecutionBinding& catalog, arrow::MemoryPool* pool) {
  using namespace protocol::v2;
  constexpr uint64_t kMaxWire = 16ULL * 1024 * 1024;
  constexpr uint64_t kMaxObject = 64ULL * 1024 * 1024 - kWindow;
  constexpr uint64_t kMaxMetadata = 8ULL * 1024 * 1024;
  const auto& allocation = request.allocation();
  if ((!pangrova::lance::closure_profile::legacy(request) &&
       !pangrova::lance::closure_profile::firstExtentMigration(request) &&
       !pangrova::lance::closure_profile::extentSuccessor(request) &&
       !pangrova::lance::closure_profile::extentCreate(request)) || !pool || request.ByteSizeLong() > kMaxWire || request.publication_intent_sha256().size() != 32 ||
      request.transaction_uuid().size() != 16 || request.transaction_uuid() == std::string(16, '\0') ||
      request.timestamp_nanos() == 0 || request.stage_bytes() == 0 ||
      request.stage_bytes() > blob_input::kMaxInputBytes || request.metadata_bytes() < kWindow ||
      request.metadata_bytes() > kMaxMetadata || allocation.write_id().empty() || allocation.generation().empty() ||
      allocation.dataset_schema_fence_sha256().algorithm() != Checksum::ALGORITHM_SHA256 ||
      allocation.dataset_schema_fence_sha256().digest().size() != 32 ||
      allocation.logical_schema_sha256().algorithm() != Checksum::ALGORITHM_SHA256 ||
      allocation.maximum_rows() == 0 || allocation.maximum_rows() > blob_input::kMaxRows ||
      allocation.maximum_object_bytes() == 0 || allocation.maximum_object_bytes() > kMaxObject ||
      allocation.maximum_total_bytes() < allocation.maximum_object_bytes() ||
      allocation.maximum_total_bytes() > blob_input::kMaxInputBytes || allocation.maximum_objects() == 0 ||
      allocation.maximum_objects() > blob_input::kMaxInputs || request.winners_size() == 0 ||
      static_cast<uint32_t>(request.winners_size()) > allocation.maximum_objects() || request.rows() == 0 ||
      request.rows() > allocation.maximum_rows() || request.input_object_bytes() == 0 ||
      request.input_object_bytes() > allocation.maximum_total_bytes()) {
    throw std::invalid_argument("Managed Blob requires its bounded original elected input request");
  }
  auto logicalSchema = LanceBlobInputSchema::fromAllocation(allocation.logical_schema_ipc(),
      allocation.logical_schema_sha256().digest(), pool);
  const auto names = logicalSchema.schema()->field_names();
  if (names.size() != static_cast<size_t>(allocation.write_column_names_size()) ||
      !std::equal(names.begin(), names.end(), allocation.write_column_names().begin())) {
    throw std::invalid_argument("Managed Blob input differs from its frozen column order");
  }
  auto sha256 = [](const auto& message) {
    resource::FileContentDigest hash;
    hash.append(message.SerializeAsString());
    return hash.finish().sha256;
  };
  auto sameDigest = [](const Checksum& checksum, const std::string& digest) {
    return checksum.algorithm() == Checksum::ALGORITHM_SHA256 && checksum.digest() == digest;
  };
  const auto allocationSha = sha256(allocation);
  // The original journal restores (stage, partition) order regardless of
  // report arrival. Preserve each winner's exact ordered prefix of slots.
  std::optional<std::pair<int32_t, int32_t>> previous;
  std::unordered_set<std::string> tasks, scopes, identifiers, locations;
  const auto catalogBytes = catalog.SerializeAsString();
  const auto& queryId = request.winners(0).task_attempt().query_or_job_id();
  if (allocation.has_retained_media()) {
    const auto& media = allocation.retained_media();
    if (!request.has_append_base() || request.rows() != 1 || request.winners_size() != 1 ||
        allocation.maximum_rows() != 1 || media.execution_id() != queryId ||
        media.source_hold_id() != "original-blob-write:" + queryId + ":generation:0:attempt:retained-media" ||
        media.selection().accepted_snapshot().SerializeAsString() !=
            request.append_base().snapshot().SerializeAsString() ||
        media.destination_column() != media.selection().field_name() ||
        media.range_length() == 0 || media.range_length() > kMaxObject ||
        media.range_sha256().algorithm() != Checksum::ALGORITHM_SHA256 || media.range_sha256().digest().size() != 32 ||
        media.range_length() > request.stage_bytes() ||
        request.input_object_bytes() > request.stage_bytes() - media.range_length()) {
      throw std::invalid_argument("Retained media differs from the original exact elected single-row input");
    }
  }
  uint64_t rows = 0, bytes = 0;
  for (const auto& winner : request.winners()) {
    const auto& issued = winner.issued_task();
    const auto& attempt = winner.task_attempt();
    const auto& authority = issued.storage_authority();
    const auto key = std::pair{attempt.stage_id(), attempt.partition_id()};
    if (winner.contract_version() != 1 || !winner.has_issued_task() ||
        attempt.SerializeAsString() != issued.task_attempt().SerializeAsString() ||
        queryId.empty() || attempt.query_or_job_id() != queryId || attempt.task_id().empty() ||
        attempt.plan_epoch() == 0 || attempt.fencing_token() == 0 || attempt.control_epoch() == 0 ||
        !attempt.has_execution_owner() || !tasks.insert(attempt.task_id()).second ||
        (previous && key <= *previous) || !sameDigest(issued.logical_allocation_sha256(), allocationSha) ||
        !sameDigest(winner.allocation_sha256(), sha256(issued)) ||
        authority.catalog().SerializeAsString() != catalogBytes ||
        (!resource::isQualifiedOssArtifact(authority) && !authority.require_s3_version()) ||
        authority.exact_revision_scope_sha256().size() != 32 ||
        !scopes.insert(authority.root_uri()).second ||
        static_cast<uint32_t>(issued.object_uris_size()) != allocation.maximum_objects() ||
        winner.objects_size() == 0 || winner.objects_size() > issued.object_uris_size()) {
      throw std::invalid_argument("Managed Blob input differs from its original ordered winner");
    }
    previous = key;
    for (int ordinal = 0; ordinal < issued.object_uris_size(); ++ordinal) {
      if (issued.object_uris(ordinal) != authority.root_uri() + "/segment-" + std::to_string(ordinal) + ".arrow") {
        throw std::invalid_argument("Managed Blob input differs from its originally reserved slots");
      }
    }
    uint64_t winnerRows = 0, winnerBytes = 0;
    for (int ordinal = 0; ordinal < winner.objects_size(); ++ordinal) {
      const auto& input = winner.objects(ordinal);
      if (!input.has_exact_revision() || input.object_id().empty() ||
          !identifiers.insert(input.object_id()).second || !locations.insert(input.opaque_uri()).second ||
          locations.size() > allocation.maximum_objects() || input.opaque_uri() != issued.object_uris(ordinal) ||
          input.ordinal() != static_cast<uint32_t>(ordinal) || input.object_role() != "TABULAR_DATA" ||
          input.source_object_id() != attempt.task_id() || input.scope() != ARTIFACT_OBJECT_SCOPE_WORK_UNIT ||
          input.row_count() == 0 || input.row_count() > request.rows() - rows ||
          input.size_bytes() == 0 || input.size_bytes() > allocation.maximum_object_bytes() ||
          input.size_bytes() > request.input_object_bytes() - bytes ||
          input.checksum().algorithm() != Checksum::ALGORITHM_SHA256 ||
          input.checksum().digest().size() != 32 || !input.encryption_key_ref().empty()) {
        throw std::invalid_argument("Managed Blob input differs from its complete immutable cohort");
      }
      resource::requireQualifiedArtifactRevision(authority, input);
      rows += input.row_count();
      bytes += input.size_bytes();
      winnerRows += input.row_count();
      winnerBytes += input.size_bytes();
    }
    if (winnerRows != winner.rows_written() || winnerBytes != winner.input_bytes()) {
      throw std::invalid_argument("Managed Blob winner input closure differs");
    }
  }
  if (rows != request.rows() || bytes != request.input_object_bytes()) {
    throw std::invalid_argument("Managed Blob elected input closure differs");
  }
  return logicalSchema;
}

std::unique_ptr<LanceBlobStageTransfer> LanceBlobStageTransfer::fromElectedArrowInput(
    const protocol::v2::LanceBlobStageInputRequest& request,
    const protocol::v2::CatalogExecutionBinding& catalog, const std::string& tenant,
    const google::protobuf::RepeatedPtrField<protocol::v2::ObjectStoreExecutionBinding>& workerStorage,
    const LanceCBlobStageOptions& localGrant, std::shared_ptr<arrow::MemoryPool> pool,
    std::shared_ptr<resource::TaskObjectReadBudget> readBudget, std::function<bool()> stopped,
    uint64_t deadlineEpochMs, const std::string& datasetUri, const std::string& ownerSha256,
    const protocol::v2::LanceBlobExtentSuccessorWitness* successor) {
  if (!pool || !readBudget || !stopped || !localGrant.spill_directory || !*localGrant.spill_directory) {
    throw std::invalid_argument("Managed Blob stage requires its local execution grant");
  }
  if ((successor != nullptr) != closure_profile::extentSuccessor(request) ||
      (successor && !closure_profile::successorWitness(request.append_base(), *successor))) {
    throw std::invalid_argument("Original typed successor witness differs from elected profile");
  }
  const auto logicalSchema = requireElectedInput(request, catalog, pool.get());
  if (tenant.empty() || readBudget->tenantId() != tenant ||
      request.allocation().maximum_total_bytes() > localGrant.input_bytes ||
      request.stage_bytes() > localGrant.stage_bytes || request.metadata_bytes() > localGrant.metadata_bytes ||
      request.publication_intent_sha256() != std::string_view(
          reinterpret_cast<const char*>(localGrant.intent_sha256), sizeof(localGrant.intent_sha256)) ||
      request.transaction_uuid() != std::string_view(
          reinterpret_cast<const char*>(localGrant.transaction_uuid), sizeof(localGrant.transaction_uuid)) ||
      request.timestamp_nanos() != localGrant.timestamp_nanos) {
    throw std::invalid_argument("Managed Blob stage differs from its original execution owner");
  }
  // Preflight all independently admitted scopes before the first object
  // read. Resolve credentials only from the actual local catalog deployment.
  const std::string noObjectUri;
  const auto& local = resource::requireWorkerLocalStorage(workerStorage, catalog, tenant, noObjectUri);
  const bool oss = datasetUri.starts_with("oss://");
  for (const auto& winner : request.winners()) {
    const auto& authority = winner.issued_task().storage_authority();
    if (resource::isQualifiedOssArtifact(authority) != oss) {
      throw std::invalid_argument("Original Blob input differs from its actual output provider");
    }
    resource::validateStorageLocation(local, authority.root_uri());
    for (const auto& object : winner.objects()) {
      resource::validateStorageLocation(local, object.opaque_uri());
      if (oss) {
        const resource::OriginalOssBlobRoute route{datasetUri, ownerSha256,
            protocol::v2::QualifiedLanceOssBlobWrite::STAGE_PRODUCER, authority};
        (void)resource::requireOriginalOssBlobRoute(route, object.opaque_uri(), local, tenant);
      } else {
        resource::requireRetainedExactObjectRoute(object.exact_revision(), object.opaque_uri(), catalog,
            authority.root_uri(), resource::ExactObjectRouteProfile::ArtifactGeneration, local, tenant);
      }
    }
  }
  const auto storage = local.SerializeAsString();
  auto options = localGrant;
  options.input_bytes = request.allocation().maximum_total_bytes();
  options.stage_bytes = request.stage_bytes();
  options.metadata_bytes = request.metadata_bytes();
  std::vector<resource::MaterializedArtifact> leases;
  std::vector<resource::TabularRangeFile> files;
  leases.reserve(request.allocation().maximum_objects());
  files.reserve(request.allocation().maximum_objects());
  uint64_t remaining = request.input_object_bytes();
  const auto cancelled = [&] { return readBudget->stopped() || stopped(); };
  memory::ArrowMemoryResource scratch(*pool);
  for (int group = 0; group < request.winners_size(); ++group) {
    const auto& winner = request.winners(group);
    const auto& authorityWire = winner.issued_task().storage_authority();
    const auto authority = authorityWire.SerializeAsString();
    const resource::OriginalOssBlobRoute route{datasetUri, ownerSha256,
        protocol::v2::QualifiedLanceOssBlobWrite::STAGE_PRODUCER, authorityWire};
    for (const auto& input : winner.objects()) {
      auto lease = resource::ImmutableArtifactCache::instance().materialize(input, remaining, readBudget,
          storage, authority, cancelled, &scratch, oss ? &route : nullptr);
      files.push_back({lease.local_path, lease.size_bytes, input.checksum().digest(),
          input.row_count(), 0, input.row_count()});
      remaining -= input.size_bytes();
      leases.push_back(std::move(lease));
    }
  }
  auto reader = LanceBlobInputReader::open(std::move(files), logicalSchema.schema(),
      request.rows(), request.input_object_bytes(), std::move(pool), cancelled);
  if (!reader.ok()) throw std::runtime_error("Managed Blob input verification failed: " + reader.status().ToString());
  ArrowArrayStream stream{};
  auto status = arrow::ExportRecordBatchReader(std::move(*reader), &stream);
  if (!status.ok()) throw std::runtime_error("Managed Blob Arrow stream export failed: " + status.ToString());
  struct StreamGuard {
    ArrowArrayStream& stream;
    ~StreamGuard() { if (stream.release) stream.release(&stream); }
  } guard{stream};
  // Every immutable cache lease remains live until the official SDK has
  // consumed the complete bounded input and sealed this original stage.
  std::unique_ptr<LanceBlobStageTransfer> stage;
  uint64_t totalRows = request.rows();
  if (request.has_append_base()) {
    const auto& parent = request.append_base();
    const uint64_t maxRows = successor ? (1ULL << 32) : blob_input::kMaxRows;
    if (parent.rows() == 0 || parent.rows() >= maxRows ||
        request.rows() > maxRows - parent.rows() || !parent.has_snapshot() ||
        deadlineEpochMs == 0) {
      throw std::invalid_argument("Managed Blob APPEND exceeds its original total row grant");
    }
    totalRows += parent.rows();
    const auto witnessBytes = successor ? successor->SerializeAsString() : std::string{};
    const auto witness = successor ? std::optional<std::string_view>(witnessBytes) : std::nullopt;
    if (oss) {
      const auto bytes = parent.SerializeAsString();
      auto admittedParent = parent;
      if (closure_profile::firstExtentMigration(request)) admittedParent.clear_legacy_origins();
      withQualifiedOssBlobAppendParent(admittedParent, catalog, tenant, datasetUri, ownerSha256, deadlineEpochMs,
          storage, [&](std::span<LanceCJoinedReadOwner> joined) {
            stage = std::make_unique<LanceBlobStageTransfer>(stream, options, nullptr, bytes,
                deadlineEpochMs, request.allocation().has_retained_media()
                    ? request.allocation().retained_media().SerializeAsString() : std::string{}, joined,
                closure_profile::firstExtentMigration(request), witness);
          }, successor, successor && request.allocation().has_retained_media()
              ? &request.allocation().retained_media() : nullptr);
    } else {
      LanceStorageContext retainedStorage(storage);
      stage = std::make_unique<LanceBlobStageTransfer>(stream, options,
          retainedStorage.get(), parent.SerializeAsString(), deadlineEpochMs,
          request.allocation().has_retained_media() ? request.allocation().retained_media().SerializeAsString()
                                                    : std::string{}, std::span<LanceCJoinedReadOwner>{},
          closure_profile::firstExtentMigration(request), witness);
    }
  } else {
    if (closure_profile::extentCreate(request)) {
      const auto inputBytes = request.SerializeAsString();
      const auto catalogBytes = catalog.SerializeAsString();
      stage = std::make_unique<LanceBlobStageTransfer>(stream, options, nullptr, std::string_view{},
          deadlineEpochMs, std::string_view{}, std::span<LanceCJoinedReadOwner>{}, false, std::nullopt,
          std::optional<std::string_view>(inputBytes), catalogBytes, datasetUri.c_str());
    } else {
      stage = std::make_unique<LanceBlobStageTransfer>(stream, options);
    }
  }
  if (stage->inventory().row_count != totalRows) {
    throw std::runtime_error("Managed Blob SDK stage differs from the original elected row closure");
  }
  return stage;
}

std::string LanceBlobStageTransfer::describeSealedInventory() const {
  if (!stage_) throw std::logic_error("Original managed Blob stage is retired");
  if (extentMigration_) {
    struct Returned {
      LanceCBuffer value{};
      ~Returned() { lance_ffi_buffer_free(value); }
    } raw;
    if (lance_ffi_blob_stage_extent_inventory(stage_.get(), &raw.value) != 0 ||
        !raw.value.data || raw.value.len == 0) {
      throw sdkFailure("Getting original extent initial inventory");
    }
    return std::string(reinterpret_cast<const char*>(raw.value.data), raw.value.len);
  }
  using Inventory = protocol::v2::LanceBlobStageInventory;
  Inventory result;
  result.set_publication_intent_sha256(intent_.data(), intent_.size());
  result.set_transaction_uuid(transaction_.data(), transaction_.size());
  result.set_timestamp_nanos(timestampNanos_);
  result.set_inventory_sha256(info_.inventory_sha256, sizeof(info_.inventory_sha256));
  result.set_physical_schema_sha256(info_.physical_schema_sha256, sizeof(info_.physical_schema_sha256));
  result.set_semantic_schema_sha256(info_.semantic_schema_sha256, sizeof(info_.semantic_schema_sha256));
  // IDs were frozen from the actual SDK stage before the first member.
  for (int32_t fieldId : blobFieldIds_) result.add_blob_field_ids(fieldId);
  // The original admitted producer remains singleton. The retained observer
  // must independently reproduce this root from provider-qualified payloads.
  uint32_t segmentCount = 0;
  uint8_t rootSha256[32]{};
  if (lance_ffi_blob_stage_field_segment_seal(stage_.get(), 0, &segmentCount, rootSha256) != 0) {
    throw sdkFailure("Getting original managed Blob producer segment seal");
  }
  auto* seal = result.mutable_producer_segment_seal();
  seal->set_format_version(2);
  seal->set_segment_count(segmentCount);
  seal->set_root_sha256(rootSha256, sizeof(rootSha256));
  uint32_t peakCount = 0;
  uint8_t treeRootSha256[32]{};
  if (lance_ffi_blob_stage_field_tree_seal(stage_.get(), 0, &peakCount, treeRootSha256) != 0) {
    throw sdkFailure("Getting original managed Blob producer tree seal");
  }
  auto* tree = result.mutable_producer_tree_seal();
  tree->set_format_version(3);
  tree->set_peak_count(peakCount);
  tree->set_root_sha256(treeRootSha256, sizeof(treeRootSha256));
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

std::optional<std::string> LanceBlobStageTransfer::finalizeExtent(
    const protocol::v2::LanceBlobExtentFinalizeInput& input, const std::string& root,
    const std::string& scope, bool observe) {
  using namespace protocol::v2;
  if (!stage_ || !extentMigration_ || scope.size() != 32 ||
      input.verified_prefix_size() != static_cast<int>(info_.member_count) ||
      input.ByteSizeLong() > 1024 * 1024) {
    throw std::invalid_argument("Original extent requires its same live frozen prefix");
  }
  const auto initial = describeSealedInventory();
  resource::FileContentDigest prefixHash;
  prefixHash.append(initial);
  if (input.initial_inventory_sha256() != prefixHash.finish().sha256) {
    throw std::invalid_argument("Original extent prefix digest differs");
  }
  for (uint32_t ordinal = 0; ordinal < info_.member_count; ++ordinal) {
    const auto& verified = input.verified_prefix(ordinal);
    const auto& revision = verified.revision();
    const auto& fact = members_.at(ordinal);
    const auto& local = uploads_.at(ordinal);
    const auto provider = root.starts_with("oss://") ? ExactObjectRevisionRef::PROVIDER_OSS
        : ExactObjectRevisionRef::PROVIDER_S3;
    const auto uri = root + "/" + fact.relativePath;
    const auto [bucket,key] = resource::requireExactObjectLocation(provider, uri, false);
    (void)bucket;
    if (!local.original || !local.receipt || !verified.has_revision() ||
        !resource::validExactObjectRevisionEnvelope(revision) ||
        verified.relative_path() != fact.relativePath || revision.provider() != provider ||
        revision.scope_sha256() != scope || revision.object_key() != key ||
        revision.version_id() != local.receipt->version() || revision.size_bytes() != fact.content.size ||
        local.receipt->uri() != uri || local.receipt->size() != fact.content.size ||
        local.receipt->sha256() != fact.content.sha256 ||
        verified.content_sha256().algorithm() != Checksum::ALGORITHM_SHA256 ||
        verified.content_sha256().digest() != fact.content.sha256 ||
        !verified.GetReflection()->GetUnknownFields(verified).empty()) {
      throw std::invalid_argument("Extent finalization differs from its actual original provider acknowledgement");
    }
  }
  const auto request = input.SerializeAsString();
  struct Returned {
    LanceCBuffer value{};
    ~Returned() { lance_ffi_buffer_free(value); }
  } response;
  const auto* data = reinterpret_cast<const uint8_t*>(request.data());
  const auto status = observe
      ? lance_ffi_blob_stage_observe_extent(stage_.get(),data,request.size(),&response.value)
      : lance_ffi_blob_stage_finalize_extent(stage_.get(),data,request.size(),&response.value);
  if (observe && status == 1) return std::nullopt;
  if (status != 0 || !response.value.data || response.value.len == 0) {
    throw sdkFailure("Finalizing original extent stage");
  }
  std::string raw(reinterpret_cast<const char*>(response.value.data), response.value.len);
  if (extentFinalInventory_) {
    if (*extentFinalInventory_ != raw) throw std::runtime_error("Original extent replay changed its final inventory");
    return raw;
  }
  LanceBlobStageInventory final;
  if (!final.ParseFromString(raw) || final.SerializeAsString() != raw ||
      final.closure_profile() != LANCE_SOURCE_CLOSURE_PROFILE_EXTENT_PACK ||
      !final.has_producer_extent_root() || final.members_size() != static_cast<int>(info_.member_count + 1) ||
      final.original_initial_inventory_sha256() != input.initial_inventory_sha256() ||
      final.inventory_sha256().size() != 32 || final.members(final.members_size()-1).role() !=
          LanceBlobStageInventory::Member::EXTENT_PACK) {
    throw std::runtime_error("Original extent final inventory is not the one terminal pack");
  }
  for (uint32_t i=0;i<info_.member_count;++i) {
    const auto& actual=final.members(i);const auto& previous=members_.at(i);
    if (actual.relative_path()!=previous.relativePath || actual.role()!=static_cast<int>(previous.role) ||
        actual.size_bytes()!=previous.content.size || actual.sha256()!=previous.content.sha256) {
      throw std::runtime_error("Original extent changed a frozen prefix ordinal");
    }
  }
  const auto& pack=final.members(final.members_size()-1);
  LanceCBlobStageMember actual{};
  if (lance_ffi_blob_stage_member(stage_.get(),info_.member_count,&actual)!=0 ||
      !actual.path || actual.path_len!=pack.relative_path().size() ||
      std::string_view(reinterpret_cast<const char*>(actual.path),actual.path_len)!=pack.relative_path() ||
      actual.role!=static_cast<uint32_t>(pack.role()) || actual.size!=pack.size_bytes() ||
      std::string_view(reinterpret_cast<const char*>(actual.sha256),sizeof(actual.sha256))!=pack.sha256()) {
    throw sdkFailure("Original terminal extent member differs from its local SDK bytes");
  }
  auto digest=final.inventory_sha256();
  SealedBlobMember terminal{actual.role,pack.relative_path(),{pack.sha256(),pack.size_bytes()}};
  std::string frozen=raw;
  members_.push_back(std::move(terminal));uploads_.emplace_back();
  extentFinalDigest_=std::move(digest);extentFinalInventory_=std::move(frozen);
  return raw;
}

void LanceBlobStageTransfer::requireCompleteExtent() const {
  if (extentMigration_ && (!extentFinalInventory_ || uploads_.size()!=info_.member_count+1 ||
                          !uploads_.back().receipt)) {
    throw std::invalid_argument("Original extent cannot retire without the actual terminal provider acknowledgement");
  }
}

void LanceBlobStageTransfer::transfer(OriginalBlobMember& original, resource::ScopedArtifactStorage& storage,
    facebook::velox::memory::MemoryPool& pool, resource::TaskObjectReadBudget& budget, std::span<char> scratch) {
  original.requireCurrent();
  const auto& intent = original.intent();
  checkInputs(intent, storage, scratch);
  requireMemberIntent(intent);
  MemberInput buffer(stage_.get(), intent.ordinal, intent.content.size, [&] { original.requireCurrent(); });
  std::istream input(&buffer);
  auto draft = resource::ArtifactObjectDraft::inspectReserved(input, intent.originalUri, intent.content, scratch,
      [&] { original.requireCurrent(); });
  original.start();
  const auto result = storage.putVersionedFile(input, draft, &pool, [&] { original.requireCurrent(); });
  // No cancellation checkpoint or further I/O may precede the original ACK.
  original.record(result);
  const auto recorded = original.acknowledged();
  if (result.version() != recorded.version() || !draft.matches(recorded)) {
    throw std::runtime_error("Host did not retain the original Blob member acknowledgement");
  }
  verify(original, storage, recorded, budget, scratch);
}

void LanceBlobStageTransfer::requireMemberIntent(const BlobMemberIntent& intent) const {
  const auto value = member(intent.ordinal);
  const bool digestMatches = intent.ordinal < info_.member_count
      ? std::equal(intent.inventory.begin(), intent.inventory.end(), info_.inventory_sha256)
      : extentMigration_ && extentFinalInventory_ && extentFinalDigest_.size()==32 &&
          std::equal(intent.inventory.begin(), intent.inventory.end(), extentFinalDigest_.begin(),
                     [](uint8_t a,char b){return a==static_cast<uint8_t>(b);});
  if (intent.intent != intent_ || !digestMatches ||
      value.role != intent.role || value.relativePath != intent.relativePath ||
      value.content != intent.content) {
    throw std::invalid_argument("Original reservation does not describe this sealed SDK member");
  }
}

resource::ArtifactObjectRevision LanceBlobStageTransfer::upload(const BlobMemberIntent& original,
    resource::ScopedArtifactStorage& storage, facebook::velox::memory::MemoryPool& pool,
    std::span<char> scratch, const std::function<void()>& requireCurrent) {
  requireCurrent();
  checkInputs(original, storage, scratch);
  requireMemberIntent(original);
  auto& upload = uploads_.at(original.ordinal);
  if (upload.original) throw std::logic_error("Original Blob member PUT was already entered");
  upload.original.emplace(original);
  MemberInput buffer(stage_.get(), original.ordinal, original.content.size, requireCurrent);
  std::istream input(&buffer);
  auto draft = resource::ArtifactObjectDraft::inspectReserved(input, original.originalUri, original.content,
      scratch, requireCurrent);
  // Allocate the durable-in-process receipt slot before PUT. Guaranteed copy
  // elision constructs the actual provider result directly in that slot.
  upload.receipt.reset(new resource::ArtifactObjectRevision(
      storage.putVersionedFile(input, draft, &pool, requireCurrent)));
  // No cancellation checkpoint, verification read or further provider call
  // before the original actual ACK can be sent to the durable Coordinator.
  return *upload.receipt;
}

std::optional<resource::ArtifactObjectRevision> LanceBlobStageTransfer::observeUpload(
    const BlobMemberIntent& original) const {
  requireMemberIntent(original);
  const auto& upload = uploads_.at(original.ordinal);
  if (!upload.original) return std::nullopt;
  if (*upload.original != original) throw std::invalid_argument("Blob member observation differs from original PUT");
  return upload.receipt ? std::optional<resource::ArtifactObjectRevision>(*upload.receipt) : std::nullopt;
}

void LanceBlobStageTransfer::verifyUploaded(const BlobMemberIntent& original,
    resource::ScopedArtifactStorage& storage, const resource::ArtifactObjectRevision& receipt,
    resource::TaskObjectReadBudget& budget, std::span<char> scratch, const std::function<void()>& requireCurrent) {
  requireCurrent();
  checkInputs(original, storage, scratch);
  if (receipt.provider() != storage.provider() || receipt.uri() != original.originalUri ||
      receipt.size() != original.content.size || receipt.sha256() != original.content.sha256) {
    throw std::invalid_argument("Original Blob verification differs from its durable provider revision");
  }
  storage.copyVersionedFile(receipt, scratch, budget, [](std::string_view) {}, requireCurrent);
  requireCurrent();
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
