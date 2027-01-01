// Copyright (c) Pangrova contributors. All rights reserved.
// Licensed under the Apache License, Version 2.0.

#include "engine/velox/plan/ArtifactBuildOperator.h"

#include <openssl/evp.h>
#include <arrow/util/utf8.h>
#include <optional>
#include <mutex>
#include <arrow/type.h>
#include <arrow/record_batch.h>
#include "engine/columnar/StorageLogicalTypeContract.h"
#include "engine/result/FlightResultServer.h"

#include <algorithm>
#include <array>
#include <chrono>
#include <cmath>
#include <filesystem>
#include <limits>
#include <stdexcept>

#include "capabilities/artifact/GeneratedValueSegment.h"
#include "capabilities/capability/NativeCapabilityCatalog.h"
#include "engine/resource/artifact/cache/ImmutableArtifactCache.h"
#include "capabilities/artifact/ImmutableArtifactWriter.h"
#include "capabilities/artifact/RowLocatorSidecar.h"
#include "capabilities/artifact/TabularExportWriter.h"
#include "engine/resource/NativeMultipartTransfer.h"
#include "engine/resource/OrderedTabularChunkWriter.h"
#include "engine/resource/TabularSchemaStream.h"
#include "engine/velox/serde/CanonicalArrowSchema.h"
#include "engine/memory/ColumnarMemoryPool.h"
#include "engine/resource/ExactObjectRoute.h"
#include "engine/resource/TaskObjectReadBudget.h"
#include "engine/velox/serde/CanonicalArrowBatchBridge.h"
#include "engine/velox/plan/CanonicalPlanSchema.h"
#include "engine/velox/type/CanonicalPhysicalTypes.h"
#include "capabilities/capability/FunctionContractEncoding.h"

#include "indexing/text/bm25/Bm25CorpusStats.h"
#include "vector/ann/RawVectorSidecar.h"
#include "vector/diskann/DiskAnnBuilder.h"
#include "engine/velox/plan/OperatorMemoryResource.h"
#include "vector/hnsw/HnswIndex.h"
#include "vector/ivfpq/IvfPqIndex.h"
#include "velox/common/base/Exceptions.h"
#include "velox/vector/ComplexVector.h"
#include "velox/vector/DecodedVector.h"
#include "velox/vector/LazyVector.h"
#include "velox/vector/SelectivityVector.h"

namespace pangrova::velox {
namespace {

std::string sha256(std::string_view input) {
  std::array<unsigned char, EVP_MAX_MD_SIZE> digest{};
  unsigned int size = 0;
  if (EVP_Digest(input.data(), input.size(), digest.data(), &size, EVP_sha256(),
                 nullptr) != 1 ||
      size != 32) {
    throw std::runtime_error("Failed to compute artifact report SHA-256");
  }
  return {reinterpret_cast<const char*>(digest.data()), size};
}

std::string toHex(std::string_view bytes) {
  constexpr char digits[] = "0123456789abcdef";
  std::string result;
  result.reserve(bytes.size() * 2);
  for (unsigned char value : bytes) {
    result.push_back(digits[value >> 4]);
    result.push_back(digits[value & 0x0f]);
  }
  return result;
}

class ScratchDirectory final {
 public:
  explicit ScratchDirectory(std::filesystem::path path)
      : path_(std::move(path)) {
    std::filesystem::create_directories(path_);
  }
  ~ScratchDirectory() {
    std::error_code ignored;
    std::filesystem::remove_all(path_, ignored);
  }
  const std::filesystem::path& path() const { return path_; }

 private:
  std::filesystem::path path_;
};

bool requiresVersionedIndexOutput(const protocol::v2::ArtifactWriteBinding& binding) {
  return binding.artifact_type() == "TEXT_INDEX" || binding.artifact_type() == "VECTOR_INDEX";
}

bool requiresVersionedGeneratedOutput(const protocol::v2::ArtifactWriteBinding& binding) {
  return binding.artifact_type() == "GENERATED_COLUMN_VALUES" && binding.has_storage_authority();
}

void populateObject(protocol::v2::ArtifactObject* output,
                    const protocol::v2::ArtifactWriteBinding& binding,
                    const artifact::ImmutableArtifactObject& stored,
                    const std::string& role, const std::string& scope_id,
                    protocol::v2::ArtifactObjectScope scope, uint32_t ordinal,
                    uint64_t rows) {
  std::string identity = "artifact-object-v1:";
  const auto append_identity_field = [&identity](std::string_view field) {
    identity.append(std::to_string(field.size()));
    identity.push_back(':');
    identity.append(field);
  };
  append_identity_field(binding.artifact_id());
  append_identity_field(binding.generation());
  append_identity_field(scope_id);
  append_identity_field(role);
  if (binding.tabular_output_cohort() == protocol::v2::TABULAR_OUTPUT_COHORT_ORDERED_CHUNKS_V1) {
    append_identity_field("ordered-chunks-v1");
    append_identity_field(std::to_string(ordinal));
  }
  append_identity_field(stored.sha256());
  output->set_object_id("artifact-object-sha256:" + toHex(sha256(identity)));
  output->set_opaque_uri(stored.uri());
  output->set_size_bytes(stored.sizeBytes());
  output->mutable_checksum()->set_algorithm(
      protocol::v2::Checksum::ALGORITHM_SHA256);
  output->mutable_checksum()->set_digest(stored.sha256());
  output->set_encryption_key_ref(binding.encryption_key_ref());
  output->set_object_role(role);
  output->set_source_object_id(scope_id);
  output->set_row_count(rows);
  output->set_ordinal(ordinal);
  output->set_scope(scope);
  const bool versioned_build = requiresVersionedIndexOutput(binding) || requiresVersionedGeneratedOutput(binding);
  if (const auto* original = stored.revision()) {
    resource::projectArtifactOriginalRevision(binding.storage_authority(), *original,
        versioned_build ||
        binding.tabular_output_cohort() == protocol::v2::TABULAR_OUTPUT_COHORT_ORDERED_CHUNKS_V1, *output);
  } else {
    VELOX_USER_CHECK(!versioned_build, "Qualified Native build output has no original storage version");
    output->clear_s3_version_id();
  }
}

}  // namespace

ArtifactBuildOperator::ArtifactBuildOperator(
    int32_t operator_id, facebook::velox::exec::DriverCtx* driver_ctx,
    const std::shared_ptr<const ArtifactBuildNode>& node)
    : Operator(driver_ctx, node->outputType(), operator_id, node->id(),
               "ArtifactBuild"),
      config_(node->config()),
      export_input_type_(node->sources().at(0)->outputType()),
      input_owner_(pool()),
      input_memory_(input_owner_, config_.task.max_input_bytes),
      row_positions_(resource::OwnerAllocator<uint64_t>(&input_memory_)),
      vectors_(resource::OwnerAllocator<float>(&input_memory_)),
      generated_validity_(resource::OwnerAllocator<uint8_t>(&input_memory_)),
      generated_inputs_(resource::OwnerAllocator<artifact::GeneratedValueInputWitness>(&input_memory_)),
      bm25_memory_(input_memory_, config_.task.max_input_bytes),
      bm25_(bm25_memory_),
      unique_row_positions_(resource::OwnerAllocator<uint64_t>(&input_memory_)) {}

ArtifactBuildOperator::~ArtifactBuildOperator() {
  export_writer_.reset();
  export_cohort_writer_.reset();
  export_logical_wire_schema_.reset();
  export_cohort_pool_.reset();
  if (!export_scratch_path_.empty()) {
    std::error_code ignored;
    std::filesystem::remove_all(export_scratch_path_, ignored);
  }
}

bool ArtifactBuildOperator::needsInput() const { return !noMoreInput_; }

void ArtifactBuildOperator::addInput(facebook::velox::RowVectorPtr input) {
  VELOX_USER_CHECK(!noMoreInput_, "ArtifactBuild received input after EOS");
  if (!input || input->size() == 0) {
    return;
  }
  VELOX_USER_CHECK(
      config_.kind != ArtifactBuildKind::BM25_REDUCE &&
          config_.kind != ArtifactBuildKind::BM25_FINALIZE,
      "Artifact statistics reduction must not receive source rows");
  VELOX_USER_CHECK_LE(
      static_cast<uint64_t>(input->size()),
      config_.max_rows -
          std::min<uint64_t>(config_.max_rows, row_positions_.size()),
      "ArtifactBuild row limit exceeded");
  const uint64_t batch_bytes = input->estimateFlatSize();
  const auto available_input = orderedCohort() ? config_.task.max_input_bytes :
      config_.task.max_input_bytes - std::min(config_.task.max_input_bytes, input_bytes_);
  VELOX_USER_CHECK_LE(batch_bytes, available_input, "ArtifactBuild input byte grant exceeded");
  if (config_.kind == ArtifactBuildKind::DISKANN) {
    const auto nextRows = row_positions_.size() + static_cast<uint64_t>(input->size());
    // Includes the projected source/locator capacity and hash metadata.
    // Actual retained capacities are checked again before graph construction.
    const auto valuesBytes = nextRows *
        static_cast<uint64_t>(config_.diskann.dimension) * sizeof(float);
    const auto locatorBytes = nextRows * 128;
    // Batch reservation may retain up to 2x logical values. Reallocation
    // briefly owns old and new buffers, so separately admit that peak.
    if (3 * valuesBytes + locatorBytes > config_.task.max_input_bytes ||
        vector::diskann::VamanaIndex::estimatePeakBuildBytes(
            static_cast<int64_t>(nextRows), config_.diskann.dimension,
            config_.diskann, 2 * valuesBytes + locatorBytes) > config_.task.max_input_bytes) {
      throw std::runtime_error(
          "RESOURCE_EXHAUSTED: DiskANN estimated peak exceeds memory grant");
    }
  }
  if (config_.kind == ArtifactBuildKind::HNSW) {
    const uint64_t next_rows =
        row_positions_.size() + static_cast<uint64_t>(input->size());
    if (vector::hnsw::HnswIndex::estimatePeakBuildBytes(
            static_cast<int64_t>(next_rows), config_.hnsw.dimension,
            config_.hnsw.max_connections, config_.hnsw.ef_construction) >
            config_.task.max_input_bytes) {
      throw std::runtime_error(
          "RESOURCE_EXHAUSTED: HNSW estimated peak exceeds memory grant");
    }
  }

  facebook::velox::LazyVector::ensureLoadedRows(
      input, facebook::velox::SelectivityVector(input->size()));
  if (config_.kind == ArtifactBuildKind::TABULAR_EXPORT) {
    VELOX_USER_CHECK_LE(
        static_cast<uint64_t>(input->size()),
        config_.max_rows - std::min(config_.max_rows, export_rows_),
        "Tabular export row limit exceeded");
    openExportWriter();
    if (orderedCohort()) {
      VELOX_USER_CHECK(!taskStopped(), "Tabular export cohort cancelled");
      velox::validateArrowExportTypes(input);
      auto batch = velox::exportArrowRecordBatch(input, operatorCtx_->pool());
      if (export_logical_wire_schema_) {
        // Validate every actual row through the canonical field/nullability
        // contract before writing any immutable bytes for this batch.
        auto typed = velox::bindCanonicalArrowSchema(batch, export_logical_wire_schema_);
        for (const auto& column : config_.output.tabular_output_logical_types()) {
          capability::validateVectorResultArray(column.logical_type(), *typed->column(column.column_index()));
        }
      }
      export_cohort_writer_->append(batch);
    } else {
      export_writer_->write(input);
    }
    export_rows_ += static_cast<uint64_t>(input->size());
    VELOX_USER_CHECK_LE(batch_bytes, std::numeric_limits<uint64_t>::max() - input_bytes_,
                        "Tabular export input byte count overflow");
    input_bytes_ += batch_bytes;
    export_peak_batch_bytes_ = std::max(export_peak_batch_bytes_, batch_bytes);
    if (!orderedCohort()) {
      VELOX_USER_CHECK_LE(input_bytes_, config_.task.max_input_bytes,
                          "Tabular export input byte grant exceeded");
    }
    return;
  }
  facebook::velox::DecodedVector row_positions(
      *input->childAt(config_.row_position_channel));
  if (config_.kind == ArtifactBuildKind::BM25) {
    facebook::velox::DecodedVector texts(*input->childAt(config_.text_channel));
    const auto checkpoint = [this] {
      if (taskStopped()) throw std::runtime_error("BM25 build cancelled or deadline expired");
    };
    for (facebook::velox::vector_size_t row = 0; row < input->size(); ++row) {
      VELOX_USER_CHECK(!row_positions.isNullAt(row) && !texts.isNullAt(row),
                       "ArtifactBuild row position and text must be non-null");
      const int64_t signed_position = row_positions.valueAt<int64_t>(row);
      VELOX_USER_CHECK(
          signed_position >= 0,
          "ArtifactBuild physical row position must not be negative");
      const uint64_t row_position = static_cast<uint64_t>(signed_position);
      VELOX_USER_CHECK(unique_row_positions_.emplace(row_position).second,
                       "ArtifactBuild physical row position must be unique "
                       "within a source object");
      const auto value = texts.valueAt<facebook::velox::StringView>(row);
      bm25_.addDocument(std::string_view(value.data(), value.size()), checkpoint);
      row_positions_.push_back(row_position);
    }
    input_bytes_ += batch_bytes;
    // Keep the original conservative estimate check against the grant
    // not occupied by other source/locator allocations. The builder's real
    // persistent and transient requests are now independently charged too.
    VELOX_USER_CHECK_LE(
        bm25_.estimatedMemoryBytes(), input_memory_.availableBytes() + bm25_memory_.liveBytes(),
        "ArtifactBuild BM25 materialized input exceeds memory grant");
    return;
  }
  appendVectors(input);
  input_bytes_ += batch_bytes;
  VELOX_USER_CHECK_LE(input_memory_.liveBytes(), config_.task.max_input_bytes,
                      "ArtifactBuild materialized input exceeds memory grant");
}

void ArtifactBuildOperator::appendVectors(
    const facebook::velox::RowVectorPtr& input) {
  facebook::velox::DecodedVector row_positions(
      *input->childAt(config_.row_position_channel));
  const bool generated = config_.kind == ArtifactBuildKind::GENERATED_VALUES;
  std::optional<facebook::velox::DecodedVector> model_input;
  if (generated) {
    VELOX_USER_CHECK(config_.output.format().SerializeAsString() ==
        capability::generatedValuesArtifactFormat().SerializeAsString(),
        "Generated-value build requires current witnessed artifact format");
    model_input.emplace(*input->childAt(config_.generated_input_channel));
    VELOX_USER_CHECK_GT(config_.generated_value_dimension, 0);
    VELOX_USER_CHECK_LE(config_.generated_value_dimension,
                        artifact::GeneratedValueSegment::kMaxDimension);
    dimension_ = config_.generated_value_dimension;
    const uint64_t row_bytes =
        static_cast<uint64_t>(dimension_) * sizeof(float) + sizeof(uint64_t) +
        1 + sizeof(artifact::GeneratedValueInputWitness);
    VELOX_USER_CHECK_LE(
        static_cast<uint64_t>(input->size()) + row_positions_.size(),
        config_.task.max_input_bytes / row_bytes,
        "Generated-value dense materialization exceeds memory grant");
  }
  const size_t value_channel =
      config_.kind == ArtifactBuildKind::GENERATED_VALUES
          ? config_.generated_value_channel
          : config_.vector_channel;
  facebook::velox::DecodedVector arrays(*input->childAt(value_channel));
  auto* array_base = arrays.base()->as<facebook::velox::ArrayVector>();
  VELOX_USER_CHECK_NOT_NULL(
      array_base, "ArtifactBuild vector input must decode to ARRAY(REAL)");
  facebook::velox::DecodedVector elements(*array_base->elements());

  const int64_t expected_dimension =
      config_.kind == ArtifactBuildKind::DISKANN ? config_.diskann.dimension
      : config_.kind == ArtifactBuildKind::HNSW  ? config_.hnsw.dimension
      : config_.kind == ArtifactBuildKind::IVF_PQ ? config_.ivf_pq.dimension
                                                  : config_.generated_value_dimension;
  VELOX_USER_CHECK_GT(expected_dimension, 0, "ArtifactBuild vector dimension must be positive");
  // All algorithms use the same bounded batch reservation, including the
  // canonical zero payload for generated NULL rows. Optional geometric
  // spare capacity never displaces the exact required batch.
  const uint64_t next_rows = row_positions_.size() + static_cast<uint64_t>(input->size());
  if (generated) {
    const auto locator_headroom = artifactLocatorHeadroom(next_rows);
    // next_rows and dimension were bounded by the admitted byte grant above.
    const auto vector_headroom = next_rows * static_cast<uint64_t>(expected_dimension) * sizeof(float);
    const auto witness_headroom = locator_headroom > std::numeric_limits<uint64_t>::max() - vector_headroom
        ? std::numeric_limits<uint64_t>::max() : locator_headroom + vector_headroom;
    input_memory_.reserveDenseRows(generated_inputs_, static_cast<size_t>(input->size()), 1,
        witness_headroom);
  }
  input_memory_.reserveDenseRows(vectors_, static_cast<size_t>(input->size()),
      static_cast<size_t>(expected_dimension), artifactLocatorHeadroom(next_rows));
  for (facebook::velox::vector_size_t row = 0; row < input->size(); ++row) {
    VELOX_USER_CHECK(!row_positions.isNullAt(row),
                     "ArtifactBuild row position must be non-null");
    VELOX_USER_CHECK(generated || !arrays.isNullAt(row),
                     "ArtifactBuild index vector must be non-null");
    const int64_t signed_position = row_positions.valueAt<int64_t>(row);
    VELOX_USER_CHECK(
        signed_position >= 0,
        "ArtifactBuild physical row position must not be negative");
    const uint64_t row_position = static_cast<uint64_t>(signed_position);
    VELOX_USER_CHECK(unique_row_positions_.emplace(row_position).second,
                     "ArtifactBuild physical row position must be unique "
                     "within a source object");

    if (generated) {
      artifact::GeneratedValueInputWitness witness;
      if (!model_input->isNullAt(row)) {
        const auto observed = model_input->valueAt<facebook::velox::StringView>(row);
        std::string_view bytes(observed.data(), observed.size());
        static std::once_flag initialized;
        std::call_once(initialized, arrow::util::InitializeUTF8);
        VELOX_USER_CHECK(arrow::util::ValidateUTF8(bytes),
                         "Generated-value model input is not exact UTF-8");
        unsigned int digest_size = 0;
        VELOX_USER_CHECK(EVP_Digest(bytes.data(), bytes.size(), witness.sha256.data(),
                         &digest_size, EVP_sha256(), nullptr) == 1 && digest_size == witness.sha256.size(),
                         "Cannot bind exact model input SHA-256");
        witness.present = 1;
      }
      VELOX_USER_CHECK(witness.present || arrays.isNullAt(row),
                       "NULL model input cannot produce a non-NULL generated value");
      generated_inputs_.push_back(witness);
      generated_validity_.push_back(arrays.isNullAt(row) ? 0 : 1);
      if (arrays.isNullAt(row)) {
        row_positions_.push_back(row_position);
        vectors_.resize(vectors_.size() + static_cast<size_t>(dimension_),
                        0.0F);
        continue;
      }
    }

    const auto base_row = arrays.index(row);
    const auto offset = array_base->offsetAt(base_row);
    const auto size = array_base->sizeAt(base_row);
    VELOX_USER_CHECK_GT(size, 0, "ArtifactBuild vector must not be empty");
    if (dimension_ == 0) {
      dimension_ = size;
      VELOX_USER_CHECK_EQ(
          dimension_, expected_dimension,
          "ArtifactBuild vector dimension differs from binding");
    } else {
      VELOX_USER_CHECK_EQ(size, dimension_,
                          "ArtifactBuild vectors must have one dimension");
    }
    row_positions_.push_back(row_position);
    const size_t vector_start = vectors_.size();
    for (facebook::velox::vector_size_t index = 0; index < size; ++index) {
      const auto element = offset + index;
      VELOX_USER_CHECK(!elements.isNullAt(element),
                       "ArtifactBuild vector elements must be non-null");
      const float value = elements.valueAt<float>(element);
      VELOX_USER_CHECK(std::isfinite(value),
                       "ArtifactBuild vector elements must be finite");
      vectors_.push_back(value);
    }
    if (config_.task.generated_ann_consumption) {
      config_.task.generated_ann_consumption->consume(row_position,
          std::span<const float>(vectors_.data() + vector_start, static_cast<size_t>(size)));
    }
  }
}

bool ArtifactBuildOperator::orderedCohort() const {
  return config_.kind == ArtifactBuildKind::TABULAR_EXPORT &&
      config_.output.tabular_output_cohort() == protocol::v2::TABULAR_OUTPUT_COHORT_ORDERED_CHUNKS_V1;
}

bool ArtifactBuildOperator::taskStopped() const {
  const auto now = std::chrono::duration_cast<std::chrono::milliseconds>(
      std::chrono::system_clock::now().time_since_epoch()).count();
  return (config_.task.read_budget && config_.task.read_budget->stopped()) ||
      (config_.task.deadline_epoch_ms > 0 && now >= config_.task.deadline_epoch_ms);
}

artifact::ImmutableArtifactObject ArtifactBuildOperator::writeBuildArtifact(
    const std::string& path, const std::string& role) {
  const bool generated = requiresVersionedGeneratedOutput(config_.output);
  VELOX_USER_CHECK((requiresVersionedIndexOutput(config_.output) || generated) &&
      config_.output.has_storage_authority() &&
      !config_.task.storage_binding.empty() && !config_.task.tenant_id.empty() &&
      config_.task.read_budget && config_.task.fencing_token != 0,
      "Qualified Native build output requires its original versioned Worker storage");
  const auto& authority = config_.output.storage_authority();
  VELOX_USER_CHECK(config_.output.staging_uri() == authority.root_uri() &&
      config_.output.work_unit_id() == config_.task.page_id &&
      config_.output.publication_fencing_token() == config_.task.fencing_token &&
      authority.exact_revision_scope_sha256().size() == 32,
      "Qualified Native build output scope differs from its original Worker attempt");
  const auto provider = resource::qualifiedArtifactProvider(authority);
  VELOX_USER_CHECK(provider == protocol::v2::ExactObjectRevisionRef::PROVIDER_S3 ||
      provider == protocol::v2::ExactObjectRevisionRef::PROVIDER_OSS,
      "Qualified Native build requires a versioned provider");
  protocol::v2::ObjectStoreExecutionBinding storage;
  VELOX_USER_CHECK(storage.ParseFromString(config_.task.storage_binding) &&
      (generated ? storage.has_qualified_generated_value_output() && !storage.has_qualified_native_index_output()
                 : !storage.has_qualified_generated_value_output()) &&
      !storage.has_qualified_lance_oss_blob_read() && !storage.has_qualified_lance_oss_blob_write() &&
      !storage.has_qualified_lance_oss_selected_read(),
      "Qualified Native build cannot use an unrelated Worker storage authority");
  const auto staging = authority.root_uri() + "/attempt-" +
      toHex(sha256(config_.task.page_id + ":" + std::to_string(config_.task.fencing_token)));
  const auto location = resource::requireExactObjectLocation(provider, staging, false);
  const auto catalog = authority.catalog().SerializeAsString();
  (void)resource::requireExactObjectRoute({provider, staging, location.second,
      authority.exact_revision_scope_sha256(), catalog, authority.root_uri(),
      resource::ExactObjectRouteProfile::ArtifactGeneration}, storage, config_.task.tenant_id);
  const auto stored = artifact::ImmutableArtifactWriter::putFile(path, staging, role,
      config_.task.storage_binding, operatorCtx_->pool(), [this] {
        VELOX_USER_CHECK(!taskStopped(), "Versioned Native build cancelled before immutable output publication");
      });
  VELOX_USER_CHECK(stored.revision(), "Qualified Native build must return its original immutable version");
  return stored;
}

void ArtifactBuildOperator::openExportWriter() {
  if (export_writer_ || export_cohort_writer_) {
    return;
  }
  VELOX_USER_CHECK(
      config_.kind == ArtifactBuildKind::TABULAR_EXPORT && export_input_type_,
      "Tabular export requires an exact Native input schema");
  export_started_ = std::chrono::steady_clock::now();
  // A retry cannot share or clean the previous still-running attempt's scratch.
  const auto scratch_name = "artifact-" + toHex(sha256(config_.output.idempotency_key() +
      ":" + config_.task.page_id + ":" + std::to_string(config_.task.fencing_token)));
  const auto scratch = std::filesystem::path(config_.task.scratch_directory) / scratch_name;
  std::filesystem::create_directories(scratch.parent_path());
  if (!std::filesystem::create_directory(scratch)) {
    throw std::runtime_error("Tabular export attempt scratch already exists");
  }
  export_scratch_path_ = scratch;
  auto max_bytes = std::min(config_.task.max_spill_bytes,
      config_.task.max_object_store_write_bytes);
  VELOX_USER_CHECK(orderedCohort() || config_.output.tabular_output_logical_types_size() == 0,
      "Typed VECTOR export requires its original ordered cohort");
  if (orderedCohort()) {
    VELOX_USER_CHECK(config_.output.has_storage_authority() && !config_.task.storage_binding.empty(),
        "Tabular cohort requires exact scoped Worker storage");
    const auto& authority = config_.output.storage_authority();
    (void)resource::qualifiedArtifactProvider(authority);
    export_cohort_pool_ = std::make_shared<memory::ColumnarMemoryPool>(
        operatorCtx_->pool()->shared_from_this());
    VELOX_USER_CHECK(config_.output.has_tabular_output_schema(),
        "Tabular cohort requires exact frozen output schema");
    const auto canonical = capability::canonicalPhysicalSchema(config_.output.tabular_output_schema());
    const auto frozen = artifact::tabularExportPhysicalSchema(canonical, operatorCtx_->pool());
    const auto actual = artifact::tabularExportPhysicalSchema(export_input_type_, operatorCtx_->pool());
    VELOX_USER_CHECK(frozen->Equals(*actual, true),
        "Tabular export Arrow schema differs from frozen output schema");
    export_logical_types_sha256_ = capability::tabularVectorSchemaCommitment(
        config_.output.tabular_output_schema(), config_.output.tabular_output_logical_types());
    if (!export_logical_types_sha256_.empty()) {
      export_logical_wire_schema_ = canonicalArrowSchema(config_.output.tabular_output_schema(), operatorCtx_->pool());
      for (const auto& column : config_.output.tabular_output_logical_types()) {
        capability::validateVectorResultField(column.logical_type(),
            *export_logical_wire_schema_->field(column.column_index()));
      }
    }
    const auto fields = schema::fields(config_.output.tabular_output_schema());
    std::vector<int> required;
    for (size_t column = 0; column < fields.size(); ++column) {
      if (!schema::nullable(fields[column].type)) required.push_back(static_cast<int>(column));
    }
    export_cohort_writer_ = std::make_unique<resource::OrderedTabularChunkWriter>(
        export_scratch_path_, frozen,
        export_cohort_pool_.get(),
        std::min(resource::kTabularChunkMaximumBytes, config_.task.max_input_bytes / 2),
        max_bytes, resource::kTabularCohortMaximumObjects, [this] { return taskStopped(); },
        std::move(required));
    return;
  }
  if (config_.output.has_storage_authority()) {
    const auto provider = resource::qualifiedArtifactProvider(config_.output.storage_authority());
    VELOX_USER_CHECK(provider != protocol::v2::ExactObjectRevisionRef::PROVIDER_OSS,
        "Qualified OSS tabular publication requires an ordered cohort");
    if (provider == protocol::v2::ExactObjectRevisionRef::PROVIDER_S3) {
      max_bytes = std::min<uint64_t>(max_bytes, 64ULL << 20);
    }
  }
  export_writer_ = std::make_unique<artifact::TabularExportWriter>(
      (export_scratch_path_ / "segment.arrow").string(), operatorCtx_->pool(),
      export_input_type_, max_bytes);
}

facebook::velox::RowVectorPtr ArtifactBuildOperator::getOutput() {
  return nullptr;
}

void ArtifactBuildOperator::noMoreInput() {
  Operator::noMoreInput();
  buildAndPublish();
}

void ArtifactBuildOperator::buildAndPublish() {
  if (published_) {
    return;
  }
  VELOX_USER_CHECK_NOT_NULL(config_.task.report_state,
                            "ArtifactBuild report state is unavailable");
  if (config_.kind == ArtifactBuildKind::BM25_REDUCE ||
      config_.kind == ArtifactBuildKind::BM25_FINALIZE) {
    mergeBm25Statistics();
    return;
  }
  if (config_.kind == ArtifactBuildKind::TABULAR_EXPORT) {
    VELOX_USER_CHECK(
        config_.output.work_kind() ==
                protocol::v2::ARTIFACT_WORK_KIND_RELATIONAL_PARTITION &&
            !config_.output.work_unit_id().empty() &&
            config_.output.output_scope_id() == config_.output.work_unit_id() &&
            config_.output.expected_source_object_ids_size() == 0 &&
            !config_.output.has_row_locator(),
        "Tabular export requires an exact relational work-unit scope");
    openExportWriter();
    std::vector<resource::TabularChunk> chunks;
    if (orderedCohort()) {
      chunks = export_cohort_writer_->finish();
    } else {
      export_writer_->finish();
      const auto path = export_writer_->path();
      chunks.push_back({path, std::filesystem::file_size(path), export_rows_, 0});
    }
    uint64_t output_bytes = 0, output_rows = 0, maximum_object_bytes = 0;
    for (const auto& chunk : chunks) {
      VELOX_USER_CHECK_LE(chunk.size_bytes, config_.task.max_spill_bytes - output_bytes,
                          "Tabular export exceeds spill grant");
      VELOX_USER_CHECK_LE(chunk.size_bytes, config_.task.max_object_store_write_bytes - output_bytes,
                          "Tabular export exceeds object-store write grant");
      VELOX_USER_CHECK_LE(chunk.row_count, export_rows_ - output_rows,
                          "Tabular export chunk rows exceed exact input count");
      output_bytes += chunk.size_bytes;
      output_rows += chunk.row_count;
      maximum_object_bytes = std::max(maximum_object_bytes, chunk.size_bytes);
    }
    VELOX_USER_CHECK_EQ(output_rows, export_rows_, "Tabular export chunk row count differs");
    VELOX_USER_CHECK(!chunks.empty(), "Tabular export requires complete output");
    auto staging = config_.output.staging_uri();
    const auto provider = config_.output.has_storage_authority()
        ? resource::qualifiedArtifactProvider(config_.output.storage_authority())
        : protocol::v2::ExactObjectRevisionRef::PROVIDER_UNSPECIFIED;
    const bool versioned = provider != protocol::v2::ExactObjectRevisionRef::PROVIDER_UNSPECIFIED;
    const bool multipart = config_.output.has_verified_multipart();
    VELOX_USER_CHECK(multipart == static_cast<bool>(config_.task.multipart_journals),
        "Tabular export requires exactly its original multipart journal");
    resource::NativeMultipartWritePolicy policy;
    if (multipart) {
      const auto& frozen = config_.output.verified_multipart();
      VELOX_USER_CHECK(orderedCohort() && versioned && config_.task.read_budget &&
          config_.output.storage_authority().exact_revision_scope_sha256().size() == 32 &&
          !frozen.encryption().empty() &&
          (provider == protocol::v2::ExactObjectRevisionRef::PROVIDER_S3) ==
              !frozen.expected_bucket_owner().empty(),
          "Multipart export requires the original ordered provider, policy and readback grant");
      policy.encryption = frozen.encryption();
      policy.kmsKey = frozen.kms_key_id();
      if (!frozen.expected_bucket_owner().empty()) policy.expectedStorageOwner = frozen.expected_bucket_owner();
    }
    if (versioned || orderedCohort()) {
      VELOX_USER_CHECK(!config_.task.storage_binding.empty(),
          "Scoped TABULAR_EXPORT requires scoped Worker storage");
      if (!staging.ends_with('/')) staging += '/';
      staging += "attempt-" + toHex(sha256(config_.task.page_id + ":" +
          std::to_string(config_.task.fencing_token)));
    }
    if (provider == protocol::v2::ExactObjectRevisionRef::PROVIDER_OSS) {
      protocol::v2::ObjectStoreExecutionBinding storage;
      VELOX_USER_CHECK(orderedCohort() && storage.ParseFromString(config_.task.storage_binding),
          "Qualified OSS tabular publication requires exact scoped ordered storage");
      resource::requireQualifiedOssArtifactRoute(config_.output.storage_authority(),
          staging, storage, storage.tenant_id());
    }
    protocol::v2::ArtifactWorkReport report;
    report.set_job_id(config_.task.job_id);
    report.set_page_id(config_.task.page_id);
    report.set_fencing_token(config_.task.fencing_token);
    report.set_source_id(config_.output.source_id());
    report.set_source_snapshot(config_.output.source_snapshot());
    report.set_staging_generation(config_.output.generation());
    if (orderedCohort()) {
      // This is Flight's actual physical result schema, not a client-side mapping
      // of the logical Substrait declaration or an unqualified input IPC schema.
      const auto& declared = config_.output.tabular_output_schema();
      auto wire_schema = canonicalArrowSchema(declared, operatorCtx_->pool());
      if (!export_logical_types_sha256_.empty()) {
        // The representative receipt is the same schema that actual Flight
        // returns; immutable physical chunks retain the original wire layout.
        std::vector<result::ResultColumnVectorDimension> types;
        for (const auto& column : config_.output.tabular_output_logical_types()) {
          types.push_back({column.column_index(),
              capability::requireStorageVectorDimension(column.logical_type()), column.logical_type()});
        }
        auto typed = result::detail::withResultColumnTypes(wire_schema, types);
        VELOX_USER_CHECK(typed.ok(), "Cannot freeze the typed Arrow schema: {}", typed.status().ToString());
        wire_schema = *typed;
      }
      auto ipc = resource::tabularSchemaStream(wire_schema, export_cohort_pool_.get());
      VELOX_USER_CHECK(ipc.ok(), "Cannot freeze the ordered output Arrow schema: {}", ipc.status().ToString());
      const std::string_view bytes(reinterpret_cast<const char*>((*ipc)->data()), (*ipc)->size());
      report.set_tabular_output_schema_sha256(capability::functionContractDigest(declared));
      if (!export_logical_types_sha256_.empty()) {
        report.set_tabular_output_logical_types_sha256(export_logical_types_sha256_);
      }
      report.set_tabular_arrow_schema_ipc_sha256(sha256(bytes));
      if (config_.output.include_tabular_arrow_schema_ipc()) {
        report.set_tabular_arrow_schema_ipc(bytes.data(), bytes.size());
      }
      // Conservatively budget the maximum possible version strings and all
      // object identity/path metadata before any backend create is attempted.
      const auto fixed = report.ByteSizeLong() + 1024;
      VELOX_USER_CHECK_LT(fixed, resource::kTabularCohortMaximumReportBytes,
                          "Tabular export cohort metadata exceeds its bound");
      const auto per_object = (resource::kTabularCohortMaximumReportBytes - fixed) / chunks.size();
      // A typed receipt repeats the original bounded version and canonical key,
      // plus scope and protobuf framing. Include this before any backend create.
      constexpr size_t kOriginalMetadataAllowance = 2048;
      constexpr size_t kTypedReceiptAllowance = 1280;
      const auto receipt_allowance = config_.output.storage_authority().exact_revision_scope_sha256().empty()
          ? 0 : kTypedReceiptAllowance + staging.size();
      const auto allowance = kOriginalMetadataAllowance + receipt_allowance;
      VELOX_USER_CHECK(per_object >= allowance && staging.size() <= per_object - allowance &&
          config_.output.output_scope_id().size() <= per_object - allowance - staging.size(),
          "Tabular export cohort metadata exceeds its bound before upload");
    }
    const auto checkpoint = [this] {
      VELOX_USER_CHECK(!taskStopped(), "Tabular export cancelled during original artifact write");
    };
    const auto read_before = multipart ? config_.task.read_budget->completedReturnedBytes() : 0;
    for (size_t index = 0; index < chunks.size(); ++index) {
      const auto& chunk = chunks[index];
      VELOX_USER_CHECK(chunk.ordinal == index && (chunk.row_count > 0 || chunks.size() == 1),
          "Tabular export requires an ordered, complete chunk cohort");
      VELOX_USER_CHECK(!taskStopped(), "Tabular export cancelled before cohort publication");
      const auto object_scope = orderedCohort() ?
          staging + "/chunk-" + std::to_string(chunk.ordinal) : staging;
      const auto stored = multipart && chunk.size_bytes > resource::NativeMultipartTransfer::kPartBytes
          ? artifact::ImmutableArtifactWriter::putMultipartFile(
                chunk.path, object_scope, "TABULAR_DATA", config_.task.storage_binding,
                chunk.ordinal, operatorCtx_->pool(), *config_.task.multipart_journals,
                *config_.task.read_budget, policy, checkpoint)
          : artifact::ImmutableArtifactWriter::putFile(
                chunk.path, object_scope, "TABULAR_DATA", config_.task.storage_binding,
                operatorCtx_->pool(), checkpoint);
      VELOX_USER_CHECK(stored.sizeBytes() == chunk.size_bytes &&
          (!versioned || stored.revision() != nullptr), "Tabular export object receipt differs");
      populateObject(report.add_outputs(), config_.output, stored, "TABULAR_DATA",
                     config_.output.output_scope_id(),
                     protocol::v2::ARTIFACT_OBJECT_SCOPE_WORK_UNIT, chunk.ordinal,
                     chunk.row_count);
      if (orderedCohort()) {
        VELOX_USER_CHECK_LE(report.ByteSizeLong(), resource::kTabularCohortMaximumReportBytes,
                            "Tabular export cohort report exceeds its metadata bound");
      }
    }
    const auto elapsed = std::chrono::steady_clock::now() - export_started_;
    report.mutable_usage()->set_cpu_nanos(
        std::chrono::duration_cast<std::chrono::nanoseconds>(elapsed).count());
    report.mutable_usage()->set_peak_native_memory_bytes(
        versioned ? std::max(export_peak_batch_bytes_, maximum_object_bytes) :
            export_peak_batch_bytes_);
    if (multipart) {
      report.mutable_usage()->set_object_store_read_bytes(
          config_.task.read_budget->completedReturnedBytes() - read_before);
    }
    report.mutable_usage()->set_spill_bytes(output_bytes);
    report.mutable_usage()->set_object_store_write_bytes(output_bytes);
    auto checksum_input = report.SerializeAsString();
    report.mutable_report_checksum()->set_algorithm(
        protocol::v2::Checksum::ALGORITHM_SHA256);
    report.mutable_report_checksum()->set_digest(sha256(checksum_input));
    if (orderedCohort()) {
      VELOX_USER_CHECK_LE(report.ByteSizeLong(), resource::kTabularCohortMaximumReportBytes,
                          "Tabular export cohort report exceeds its metadata bound");
    }
    VELOX_USER_CHECK(!taskStopped(), "Tabular export cancelled before terminal receipt");
    // Only the exact full cohort is visible to the durable page-fencing path.
    // An ambiguous/failed PUT leaves prior uploaded objects unclaimed and held.
    config_.task.report_state->publish(report);
    published_ = true;
    export_writer_.reset();
    export_cohort_writer_.reset();
    export_logical_wire_schema_.reset();
    export_cohort_pool_.reset();
    std::error_code ignored;
    std::filesystem::remove_all(export_scratch_path_, ignored);
    export_scratch_path_.clear();
    return;
  }
  VELOX_USER_CHECK(!row_positions_.empty(),
                   "ArtifactBuild cannot publish an empty artifact segment");

  std::optional<artifact::GeneratedAnnConsumption::Digest> generatedAnnDigest;
  if (config_.task.generated_ann_consumption) {
    generatedAnnDigest = config_.task.generated_ann_consumption->seal(row_positions_.size());
  }
  const auto started = std::chrono::steady_clock::now();
  const auto scratch_name =
      "artifact-" + toHex(sha256(config_.output.idempotency_key()));
  ScratchDirectory scratch(
      std::filesystem::path(config_.task.scratch_directory) / scratch_name);
  const auto artifact_output_checkpoint = [this] {
    if (taskStopped()) throw std::runtime_error("Artifact local output cancelled or deadline expired");
  };
  if (config_.kind == ArtifactBuildKind::BM25) {
    const auto postings_path = (scratch.path() / "segment.bm25").string();
    const auto locators_path = (scratch.path() / "segment.locators").string();
    const auto statistics_path = (scratch.path() / "segment.stats").string();
    bm25_.write(postings_path, artifact_output_checkpoint);
    bm25_.writeStatistics(statistics_path, artifact_output_checkpoint);
    artifact::RowLocatorSidecar::writePhysicalRowPositions(
        locators_path, row_positions_, artifact_output_checkpoint);
    const uint64_t local_output_bytes =
        std::filesystem::file_size(postings_path) +
        std::filesystem::file_size(locators_path) +
        std::filesystem::file_size(statistics_path);
    VELOX_USER_CHECK_LE(local_output_bytes, config_.task.max_spill_bytes,
                        "ArtifactBuild local output exceeds spill grant");
    VELOX_USER_CHECK_LE(
        local_output_bytes, config_.task.max_object_store_write_bytes,
        "ArtifactBuild output exceeds object-store write grant");
    const auto postings = writeBuildArtifact(postings_path, "BM25_POSTINGS");
    const auto row_locators = writeBuildArtifact(locators_path, "ROW_LOCATORS");
    const auto statistics = writeBuildArtifact(statistics_path, "BM25_STATS_SHARD");
    protocol::v2::ArtifactWorkReport report;
    report.set_job_id(config_.task.job_id);
    report.set_page_id(config_.task.page_id);
    report.set_fencing_token(config_.task.fencing_token);
    report.set_source_id(config_.output.source_id());
    report.set_source_snapshot(config_.output.source_snapshot());
    report.set_staging_generation(config_.output.generation());
    populateObject(report.add_outputs(), config_.output, postings,
                   "BM25_POSTINGS",
                   config_.output.expected_source_object_ids(0),
                   protocol::v2::ARTIFACT_OBJECT_SCOPE_SOURCE_OBJECT, 0,
                   row_positions_.size());
    populateObject(report.add_outputs(), config_.output, row_locators,
                   "ROW_LOCATORS", config_.output.expected_source_object_ids(0),
                   protocol::v2::ARTIFACT_OBJECT_SCOPE_SOURCE_OBJECT, 1,
                   row_positions_.size());
    populateObject(report.add_outputs(), config_.output, statistics,
                   "BM25_STATS_SHARD", config_.task.page_id,
                   protocol::v2::ARTIFACT_OBJECT_SCOPE_WORK_UNIT, 2,
                   row_positions_.size());
    const auto elapsed = std::chrono::steady_clock::now() - started;
    report.mutable_usage()->set_cpu_nanos(
        std::chrono::duration_cast<std::chrono::nanoseconds>(elapsed).count());
    // Actual owner allocation-request peak includes the builder, staged
    // document terms, statistics sorting and shared source locators.
    report.mutable_usage()->set_peak_native_memory_bytes(input_memory_.peakBytes());
    report.mutable_usage()->set_spill_bytes(local_output_bytes);
    report.mutable_usage()->set_object_store_write_bytes(local_output_bytes);
    auto checksum_input = report.SerializeAsString();
    report.mutable_report_checksum()->set_algorithm(
        protocol::v2::Checksum::ALGORITHM_SHA256);
    report.mutable_report_checksum()->set_digest(sha256(checksum_input));
    VELOX_USER_CHECK(!taskStopped(), "Artifact build cancelled before terminal receipt");
    config_.task.report_state->publish(report);
    published_ = true;
    row_positions_.clear();
    unique_row_positions_.clear();
    return;
  }
  if (config_.kind == ArtifactBuildKind::GENERATED_VALUES) {
    VELOX_USER_CHECK_GT(dimension_, 0,
                        "Generated-value dimension is unavailable");
    const auto values_path =
        (scratch.path() / "segment.generated-values").string();
    const auto locators_path = (scratch.path() / "segment.locators").string();
    artifact::GeneratedValueSegment::writeWithInputWitnesses(
        values_path, vectors_, generated_validity_, row_positions_.size(),
        static_cast<uint32_t>(dimension_), generated_inputs_, artifact_output_checkpoint);
    artifact::RowLocatorSidecar::writePhysicalRowPositions(
        locators_path, row_positions_, artifact_output_checkpoint);
    const uint64_t local_output_bytes =
        std::filesystem::file_size(values_path) +
        std::filesystem::file_size(locators_path);
    VELOX_USER_CHECK_LE(local_output_bytes, config_.task.max_spill_bytes,
                        "Generated-value output exceeds spill grant");
    VELOX_USER_CHECK_LE(
        local_output_bytes, config_.task.max_object_store_write_bytes,
        "Generated-value output exceeds object-store write grant");
    // The generated-value owner is separate from the Native index artifact capability.
    const auto checkpoint = [this] {
      VELOX_USER_CHECK(!taskStopped(), "Generated values cancelled before immutable output publication");
    };
    const auto generated_values = requiresVersionedGeneratedOutput(config_.output)
        ? writeBuildArtifact(values_path, "GENERATED_VALUES")
        : artifact::ImmutableArtifactWriter::putFile(
            values_path, config_.output.staging_uri(), "GENERATED_VALUES", {}, operatorCtx_->pool(), checkpoint);
    const auto row_locators = requiresVersionedGeneratedOutput(config_.output)
        ? writeBuildArtifact(locators_path, "ROW_LOCATORS")
        : artifact::ImmutableArtifactWriter::putFile(
            locators_path, config_.output.staging_uri(), "ROW_LOCATORS", {}, operatorCtx_->pool(), checkpoint);

    protocol::v2::ArtifactWorkReport report;
    report.set_job_id(config_.task.job_id);
    report.set_page_id(config_.task.page_id);
    report.set_fencing_token(config_.task.fencing_token);
    report.set_source_id(config_.output.source_id());
    report.set_source_snapshot(config_.output.source_snapshot());
    report.set_staging_generation(config_.output.generation());
    const auto& source_object = config_.output.expected_source_object_ids(0);
    populateObject(report.add_outputs(), config_.output, generated_values,
                   "GENERATED_VALUES", source_object,
                   protocol::v2::ARTIFACT_OBJECT_SCOPE_SOURCE_OBJECT, 0,
                   row_positions_.size());
    populateObject(report.add_outputs(), config_.output, row_locators,
                   "ROW_LOCATORS", source_object,
                   protocol::v2::ARTIFACT_OBJECT_SCOPE_SOURCE_OBJECT, 1,
                   row_positions_.size());
    const auto elapsed = std::chrono::steady_clock::now() - started;
    report.mutable_usage()->set_cpu_nanos(
        std::chrono::duration_cast<std::chrono::nanoseconds>(elapsed).count());
    report.mutable_usage()->set_peak_native_memory_bytes(input_memory_.peakBytes());
    report.mutable_usage()->set_spill_bytes(local_output_bytes);
    report.mutable_usage()->set_object_store_write_bytes(local_output_bytes);
    const auto checksum_input = report.SerializeAsString();
    report.mutable_report_checksum()->set_algorithm(
        protocol::v2::Checksum::ALGORITHM_SHA256);
    report.mutable_report_checksum()->set_digest(sha256(checksum_input));
    VELOX_USER_CHECK(!taskStopped(), "Artifact build cancelled before terminal receipt");
    config_.task.report_state->publish(report);
    published_ = true;
    row_positions_.clear();
    vectors_.clear();
    generated_validity_.clear();
    generated_inputs_.clear();
    unique_row_positions_.clear();
    return;
  }
  VELOX_USER_CHECK_GT(dimension_, 0,
                      "ArtifactBuild ANN dimension is unavailable");
  const std::string algorithm =
      config_.kind == ArtifactBuildKind::DISKANN ? "diskann"
      : config_.kind == ArtifactBuildKind::HNSW  ? "hnsw"
                                                 : "ivfpq";
  const std::string index_role =
      config_.kind == ArtifactBuildKind::DISKANN ? "DISKANN_GRAPH"
      : config_.kind == ArtifactBuildKind::HNSW  ? "HNSW_GRAPH"
                                                 : "IVF_PQ_INDEX";
  const auto graph_path = (scratch.path() / ("segment." + algorithm)).string();
  const auto vectors_path = graph_path + ".vecs";
  const auto locators_path = (scratch.path() / "segment.locators").string();

  if (config_.kind == ArtifactBuildKind::DISKANN) {
    OperatorMemoryResource scratchOwner(operatorCtx_->pool());
    const uint64_t retainedInput = std::max(input_memory_.liveBytes(),
        static_cast<uint64_t>(vectors_.capacity() * sizeof(float) +
            row_positions_.capacity() * sizeof(uint64_t) +
            unique_row_positions_.bucket_count() * sizeof(void*) +
            unique_row_positions_.size() * 64));
    vector::diskann::VamanaBuildContext context{scratchOwner, [this] {
      if (taskStopped()) throw std::runtime_error("DiskANN build cancelled or deadline expired");
    }, config_.task.max_input_bytes, retainedInput};
    vector::diskann::DiskAnnBuilder(config_.diskann)
        .buildFromVectors(vectors_.data(),
                          static_cast<int64_t>(row_positions_.size()),
                          dimension_, graph_path, context);
  } else if (config_.kind == ArtifactBuildKind::HNSW) {
    vector::hnsw::HnswIndex index(config_.hnsw, input_memory_);
    const uint64_t retained_input_bytes = std::max(input_memory_.liveBytes(),
        static_cast<uint64_t>(vectors_.capacity() * sizeof(float) +
            row_positions_.capacity() * sizeof(uint64_t) +
            unique_row_positions_.size() * 64));
    index.build(vectors_.data(), static_cast<int64_t>(row_positions_.size()),
                dimension_, config_.task.max_input_bytes, retained_input_bytes, artifact_output_checkpoint);
    VELOX_USER_CHECK(index.save(graph_path, artifact_output_checkpoint),
                     "Failed to save Native HNSW index");
    vector::ann::writeRawVectorSidecar(vectors_path, vectors_, artifact_output_checkpoint);
  } else {
    vector::ivfpq::IvfPqIndex index(config_.ivf_pq, input_memory_);
    const vector::ivfpq::IvfPqBuildContext context{
        [this] {
          if (taskStopped()) throw std::runtime_error("IVF-PQ build cancelled or deadline expired");
        }, config_.task.max_input_bytes, input_memory_.liveBytes(), config_.task.max_threads};
    index.build(vectors_.data(), static_cast<int64_t>(row_positions_.size()), dimension_, context);
    VELOX_USER_CHECK(index.save(graph_path, artifact_output_checkpoint),
                     "Failed to save Native IVF-PQ index");
    vector::ann::writeRawVectorSidecar(vectors_path, vectors_, artifact_output_checkpoint);
  }
  artifact::RowLocatorSidecar::writePhysicalRowPositions(
      locators_path, row_positions_, artifact_output_checkpoint);

  const uint64_t local_output_bytes = std::filesystem::file_size(graph_path) +
                                      std::filesystem::file_size(vectors_path) +
                                      std::filesystem::file_size(locators_path);
  VELOX_USER_CHECK_LE(local_output_bytes, config_.task.max_spill_bytes,
                      "ArtifactBuild local output exceeds spill grant");
  VELOX_USER_CHECK_LE(local_output_bytes,
                      config_.task.max_object_store_write_bytes,
                      "ArtifactBuild output exceeds object-store write grant");

  if (taskStopped()) {
    throw std::runtime_error(config_.kind == ArtifactBuildKind::DISKANN
        ? "DiskANN build cancelled before immutable output write"
        : config_.kind == ArtifactBuildKind::IVF_PQ
            ? "IVF-PQ build cancelled before immutable output write"
            : "HNSW build cancelled before immutable output write");
  }
  const auto graph = writeBuildArtifact(graph_path, index_role);
  const auto raw_vectors = writeBuildArtifact(vectors_path, "RAW_VECTORS");
  const auto row_locators = writeBuildArtifact(locators_path, "ROW_LOCATORS");

  protocol::v2::ArtifactWorkReport report;
  report.set_job_id(config_.task.job_id);
  report.set_page_id(config_.task.page_id);
  report.set_fencing_token(config_.task.fencing_token);
  report.set_source_id(config_.output.source_id());
  report.set_source_snapshot(config_.output.source_snapshot());
  report.set_staging_generation(config_.output.generation());
  populateObject(report.add_outputs(), config_.output, graph, index_role,
                 config_.output.expected_source_object_ids(0),
                 protocol::v2::ARTIFACT_OBJECT_SCOPE_SOURCE_OBJECT, 0,
                 row_positions_.size());
  populateObject(report.add_outputs(), config_.output, raw_vectors,
                 "RAW_VECTORS", config_.output.expected_source_object_ids(0),
                 protocol::v2::ARTIFACT_OBJECT_SCOPE_SOURCE_OBJECT, 1,
                 row_positions_.size());
  populateObject(report.add_outputs(), config_.output, row_locators,
                 "ROW_LOCATORS", config_.output.expected_source_object_ids(0),
                 protocol::v2::ARTIFACT_OBJECT_SCOPE_SOURCE_OBJECT, 2,
                 row_positions_.size());
  const auto elapsed = std::chrono::steady_clock::now() - started;
  report.mutable_usage()->set_cpu_nanos(
      std::chrono::duration_cast<std::chrono::nanoseconds>(elapsed).count());
  // Exact allocation-request peak includes HNSW and IVF-PQ resident or scratch
  // storage charged to this owner. DiskANN retains its separate graph admission.
  report.mutable_usage()->set_peak_native_memory_bytes(input_memory_.peakBytes());
  report.mutable_usage()->set_spill_bytes(local_output_bytes);
  report.mutable_usage()->set_object_store_write_bytes(local_output_bytes);
  if (generatedAnnDigest) {
    auto* proof = report.mutable_generated_ann_consumption();
    proof->set_source_object_id(config_.task.generated_ann_source_object);
    proof->set_input_manifest_sha256(config_.task.generated_ann_manifest);
    proof->set_input_binding_sha256(config_.task.generated_ann_input_binding);
    proof->set_consumed_rows_sha256(
        std::string(reinterpret_cast<const char*>(generatedAnnDigest->data()), generatedAnnDigest->size()));
    proof->set_consumed_rows(row_positions_.size());
  }
  auto checksum_input = report.SerializeAsString();
  report.mutable_report_checksum()->set_algorithm(
      protocol::v2::Checksum::ALGORITHM_SHA256);
  report.mutable_report_checksum()->set_digest(sha256(checksum_input));
  VELOX_USER_CHECK(!taskStopped(), "Artifact build cancelled before terminal receipt");
  config_.task.report_state->publish(report);
  published_ = true;
  vectors_.clear();
  vectors_.shrink_to_fit();
  row_positions_.clear();
  unique_row_positions_.clear();
}

void ArtifactBuildOperator::mergeBm25Statistics() {
  VELOX_USER_CHECK(
      !config_.input_objects.empty() && config_.input_objects.size() <= 64,
      "Artifact statistics reduction requires between 1 and 64 inputs");
  const auto started = std::chrono::steady_clock::now();
  const auto scratch_name =
      "artifact-" + toHex(sha256(config_.output.idempotency_key()));
  ScratchDirectory scratch(
      std::filesystem::path(config_.task.scratch_directory) / scratch_name);
  std::vector<resource::MaterializedArtifact> leases;
  std::vector<std::string> input_paths;
  leases.reserve(config_.input_objects.size());
  input_paths.reserve(config_.input_objects.size());
  uint64_t downloaded_bytes = 0;
  const auto& authority = config_.output.storage_authority();
  VELOX_USER_CHECK(config_.output.has_storage_authority() &&
      config_.output.staging_uri() == authority.root_uri() &&
      !config_.task.storage_binding.empty() && config_.task.read_budget,
      "BM25 reduction requires the original index attempt storage authority");
  const auto serializedAuthority = authority.SerializeAsString();
  for (const auto& input : config_.input_objects) {
    VELOX_USER_CHECK(
        input.object_role() == "BM25_STATS_SHARD" &&
            input.scope() == protocol::v2::ARTIFACT_OBJECT_SCOPE_WORK_UNIT &&
            input.has_exact_revision(),
        "BM25 reduction accepts only exact-version work-unit statistics shards");
    resource::requireQualifiedArtifactRevision(authority, input);
    const uint64_t remaining =
        config_.task.max_object_store_read_bytes -
        std::min(config_.task.max_object_store_read_bytes, downloaded_bytes);
    auto materialized =
        resource::ImmutableArtifactCache::instance().materialize(input,
            remaining, config_.task.read_budget, config_.task.storage_binding, serializedAuthority,
            [this] { return taskStopped(); }, &input_memory_);
    downloaded_bytes += materialized.downloaded_bytes;
    input_paths.push_back(materialized.local_path);
    leases.push_back(std::move(materialized));
  }

  const auto output_path = (scratch.path() / "merged.stats").string();
  const auto checkpoint = [this] {
    VELOX_USER_CHECK(!taskStopped(), "Artifact statistics reduction cancelled");
  };
  const auto output_grant = std::min(config_.task.max_spill_bytes,
                                     config_.task.max_object_store_write_bytes);
  text::bm25::Bm25CorpusStats::mergeSortedShards(
      input_paths, output_path, input_memory_, output_grant, checkpoint);
  const uint64_t output_bytes = std::filesystem::file_size(output_path);
  VELOX_USER_CHECK_LE(output_bytes, config_.task.max_spill_bytes,
                      "Artifact statistics output exceeds spill grant");
  VELOX_USER_CHECK_LE(
      output_bytes, config_.task.max_object_store_write_bytes,
      "Artifact statistics output exceeds object-store write grant");
  const bool final = config_.kind == ArtifactBuildKind::BM25_FINALIZE;
  const std::string role = final ? "BM25_CORPUS_STATS" : "BM25_STATS_SHARD";
  const uint64_t documents =
      text::bm25::Bm25CorpusStats::documentCountFromDisk(output_path);
  checkpoint();
  const auto stored = writeBuildArtifact(output_path, role);

  protocol::v2::ArtifactWorkReport report;
  report.set_job_id(config_.task.job_id);
  report.set_page_id(config_.task.page_id);
  report.set_fencing_token(config_.task.fencing_token);
  report.set_source_id(config_.output.source_id());
  report.set_source_snapshot(config_.output.source_snapshot());
  report.set_staging_generation(config_.output.generation());
  populateObject(report.add_outputs(), config_.output, stored, role,
                 config_.output.output_scope_id(),
                 final ? protocol::v2::ARTIFACT_OBJECT_SCOPE_GENERATION
                       : protocol::v2::ARTIFACT_OBJECT_SCOPE_WORK_UNIT,
                 0, documents);
  const auto elapsed = std::chrono::steady_clock::now() - started;
  report.mutable_usage()->set_cpu_nanos(
      std::chrono::duration_cast<std::chrono::nanoseconds>(elapsed).count());
  report.mutable_usage()->set_peak_native_memory_bytes(input_memory_.peakBytes());
  report.mutable_usage()->set_spill_bytes(output_bytes);
  report.mutable_usage()->set_object_store_read_bytes(downloaded_bytes);
  report.mutable_usage()->set_object_store_write_bytes(output_bytes);
  const auto checksum_input = report.SerializeAsString();
  report.mutable_report_checksum()->set_algorithm(
      protocol::v2::Checksum::ALGORITHM_SHA256);
  report.mutable_report_checksum()->set_digest(sha256(checksum_input));
  VELOX_USER_CHECK(!taskStopped(), "Artifact build cancelled before terminal receipt");
  config_.task.report_state->publish(report);
  published_ = true;
}

bool ArtifactBuildOperator::isFinished() { return noMoreInput_ && published_; }

facebook::velox::exec::BlockingReason ArtifactBuildOperator::isBlocked(
    facebook::velox::ContinueFuture* /*future*/) {
  return facebook::velox::exec::BlockingReason::kNotBlocked;
}

std::unique_ptr<facebook::velox::exec::Operator>
ArtifactBuildTranslator::toOperator(
    facebook::velox::exec::DriverCtx* ctx, int32_t id,
    const facebook::velox::core::PlanNodePtr& node) {
  auto artifact = std::dynamic_pointer_cast<const ArtifactBuildNode>(node);
  if (!artifact) {
    return nullptr;
  }
  return std::make_unique<ArtifactBuildOperator>(id, ctx, artifact);
}

void registerArtifactBuildOperator() {
  facebook::velox::exec::Operator::registerOperator(
      std::make_unique<ArtifactBuildTranslator>());
}

}  // namespace pangrova::velox
