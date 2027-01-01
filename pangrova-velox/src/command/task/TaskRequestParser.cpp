#include "lance/LanceSqlReadPurpose.h"
#include "lance/LanceRetainedBlobResultOperator.h"
#include "lance/LanceClosureProfile.h"
#include "capabilities/artifact/GeneratedInputWitnessReadOperator.h"
// Deserializes the canonical v2 TaskRequest into Native executor configuration.
#include "command/task/TaskRequestParser.h"
#include "command/task/RetainedTerminalExportContract.h"
#include "engine/resource/WorkerStorageAuthority.h"
#include "engine/resource/ExactObjectRoute.h"
#include "engine/resource/OrdinaryFileAllocation.h"
#include "lance/LanceBlobInputLimits.h"
#include "engine/split/PathUtils.h"
#include "engine/split/ExactSourceReadGate.h"
#include "engine/split/ExactSourceIdentity.h"
#include "velox/common/config/Config.h"
#include "command/task/PhysicalWriteAdmission.h"
#include "command/task/WorkerLocalCopyInput.h"

#include <openssl/crypto.h>
#include <openssl/evp.h>

#include <algorithm>
#include <array>
#include <charconv>
#include <cctype>
#include <cmath>
#include <cstdint>
#include <chrono>
#include <filesystem>
#include <limits>
#include <memory>
#include <set>
#include <stdexcept>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include <folly/json.h>
#include <google/protobuf/io/coded_stream.h>
#include <google/protobuf/io/zero_copy_stream_impl_lite.h>

#include "engine/columnar/StorageLogicalTypeContract.h"
#include "capabilities/capability/EmbeddingVectorContract.h"
#include "capabilities/capability/NativeCapabilityCatalog.h"
#include "capabilities/capability/NativeCapabilityInventory.h"
#include "engine/shuffle/ShuffleTransferLimits.h"
#include "engine/split/PaimonLocalFileUri.h"
#include "engine/split/SplitConfig.h"
#include "engine/split/SchemaEvolutionContract.h"

#include "pangrova/protocol/v2/connector.pb.h"
#include "pangrova/protocol/v2/task.pb.h"
#include "pangrova/protocol/v2/plan_extension.pb.h"
#include "substrait/plan.pb.h"

namespace pangrova::jni {

namespace {

namespace proto = pangrova::protocol::v2;
using executor::ResourceLimitConfig;
using split::ColumnMappingConfig;
using split::DeleteFileConfig;
using split::IcebergConfig;
using split::PaimonConfig;
using split::SplitConfig;
using split::TypePromotionConfig;

int64_t checkedInt64(uint64_t value, const char* field) {
  if (value > static_cast<uint64_t>(std::numeric_limits<int64_t>::max())) {
    throw std::runtime_error(std::string(field) + " exceeds int64 range");
  }
  return static_cast<int64_t>(value);
}

std::vector<split::IcebergManifestPartitionSpec> parseManifestPartitionSpecs(
    const proto::SystemTableSplitDetail& system) {
  if (system.iceberg_partition_specs_size() > 1024) {
    throw std::runtime_error("Iceberg partition specs exceed their bound");
  }
  std::vector<split::IcebergManifestPartitionSpec> result;
  std::unordered_set<int32_t> specIds;
  for (const auto& spec : system.iceberg_partition_specs()) {
    if (spec.spec_id() < 0 || !specIds.insert(spec.spec_id()).second ||
        spec.fields_size() > 1024) {
      throw std::runtime_error("Invalid Iceberg manifest partition spec binding");
    }
    split::IcebergManifestPartitionSpec parsed;
    parsed.spec_id = spec.spec_id();
    std::unordered_set<int32_t> fieldIds;
    std::unordered_set<std::string> names;
    for (const auto& field : spec.fields()) {
      if (field.transform().empty() || field.result_type().empty() ||
          field.transform().size() > 128 || field.result_type().size() > 128 ||
          field.field_id() <= 0 || !fieldIds.insert(field.field_id()).second ||
          field.name().size() > 1024 ||
          (!field.name().empty() && !names.insert(field.name()).second)) {
        throw std::runtime_error("Invalid Iceberg manifest partition field binding");
      }
      parsed.fields.push_back({field.transform(), field.result_type(),
          field.field_id(), field.name()});
    }
    result.push_back(std::move(parsed));
  }
  return result;
}

std::string sha256(const void* data, size_t size) {
  std::array<unsigned char, EVP_MAX_MD_SIZE> digest{};
  unsigned int digest_size = 0;
  if (EVP_Digest(data, size, digest.data(), &digest_size,
                 EVP_sha256(), nullptr) != 1 || digest_size != 32) {
    throw std::runtime_error("Failed to compute SHA-256");
  }
  return std::string(
      reinterpret_cast<const char*>(digest.data()), digest_size);
}

void appendLengthPrefixed(std::string& output, const std::string& value);

std::string hex(const std::string& bytes) {
  constexpr char digits[] = "0123456789abcdef";
  std::string result(bytes.size() * 2, '\0');
  for (size_t i = 0; i < bytes.size(); ++i) {
    const auto value = static_cast<unsigned char>(bytes[i]);
    result[i * 2] = digits[value >> 4U];
    result[i * 2 + 1] = digits[value & 0x0fU];
  }
  return result;
}

std::shared_ptr<const facebook::velox::config::ConfigBase> s3ReadConfig(
    const proto::ObjectStoreExecutionBinding& binding) {
  const auto& s3 = binding.s3();
  const std::string_view scheme = s3.tls_enabled() ? "https://" : "http://";
  if (!binding.has_s3() || !s3.endpoint().starts_with(scheme)
      || s3.endpoint().size() <= scheme.size() || s3.region().empty()
      || s3.access_key().empty() || s3.secret_key().empty()) {
    throw std::invalid_argument("Worker-local S3 read storage settings are incomplete");
  }
  const auto authority = binding.SerializeAsString();
  return std::make_shared<const facebook::velox::config::ConfigBase>(
      std::unordered_map<std::string, std::string>{
          {"hive.s3.endpoint", s3.endpoint().substr(scheme.size())},
          {"hive.s3.endpoint.region", s3.region()},
          {"hive.s3.aws-access-key", s3.access_key()},
          {"hive.s3.aws-secret-key", s3.secret_key()},
          {"hive.s3.aws-session-token", s3.security_token()},
          {"hive.s3.path-style-access", s3.path_style_access() ? "true" : "false"},
          {"hive.s3.ssl.enabled", s3.tls_enabled() ? "true" : "false"},
          {"hive.s3.aws-imds-enabled", "false"},
          {"pangrova.s3.warehouse", binding.warehouse_uri()},
          {"pangrova.s3.authority", hex(sha256(authority.data(), authority.size()))}});
}

std::pair<std::string, std::string> dependencyFingerprints(
    const proto::TaskRequest& request) {
  std::set<std::string> scopes;
  std::set<std::string> versions;
  for (const auto& split : request.splits()) {
    scopes.emplace("source\0" + split.source_id());
    versions.emplace(
        "source\0" + split.source_id() + "\0" + split.source_snapshot());
  }
  for (const auto& binding : request.operator_bindings()) {
    for (const auto& artifact : binding.artifacts()) {
      scopes.emplace(
          "artifact\0" + artifact.artifact_type() + "\0" +
          artifact.artifact_id());
      versions.emplace(
          "artifact\0" + artifact.artifact_type() + "\0" +
          artifact.artifact_id() + "\0" + artifact.generation() + "\0" +
          artifact.source_id() + "\0" + artifact.source_snapshot());
    }
  }
  std::string scope_input;
  std::string version_input;
  for (const auto& scope : scopes) appendLengthPrefixed(scope_input, scope);
  for (const auto& version : versions) appendLengthPrefixed(version_input, version);
  return {
      hex(sha256(scope_input.data(), scope_input.size())),
      hex(sha256(version_input.data(), version_input.size()))};
}

bool constantTimeEqual(const std::string& left, const std::string& right) {
  return left.size() == right.size() &&
      CRYPTO_memcmp(left.data(), right.data(), left.size()) == 0;
}

bool isArtifactTask(proto::TaskKind task_kind) {
  return task_kind == proto::TASK_KIND_BACKGROUND_BUILD ||
      task_kind == proto::TASK_KIND_BACKGROUND_EXPORT;
}

proto::ArtifactExecutionKind artifactExecutionKind(proto::TaskKind task_kind) {
  if (task_kind == proto::TASK_KIND_BACKGROUND_BUILD) {
    return proto::ARTIFACT_EXECUTION_KIND_BUILD;
  }
  if (task_kind == proto::TASK_KIND_BACKGROUND_EXPORT) {
    return proto::ARTIFACT_EXECUTION_KIND_EXPORT;
  }
  return proto::ARTIFACT_EXECUTION_KIND_UNSPECIFIED;
}

void appendLengthPrefixed(std::string& output, const std::string& value) {
  if (value.size() > std::numeric_limits<uint32_t>::max()) {
    throw std::runtime_error("Artifact dependency field exceeds uint32 range");
  }
  const auto size = static_cast<uint32_t>(value.size());
  output.push_back(static_cast<char>((size >> 24) & 0xffU));
  output.push_back(static_cast<char>((size >> 16) & 0xffU));
  output.push_back(static_cast<char>((size >> 8) & 0xffU));
  output.push_back(static_cast<char>(size & 0xffU));
  output.append(value);
}

uint32_t nextUtf8CodePoint(std::string_view text, size_t& offset) {
  const auto first = static_cast<unsigned char>(text[offset++]);
  if (first < 0x80) {
    return first;
  }
  int continuation_count = 0;
  uint32_t result = 0;
  uint32_t minimum = 0;
  if ((first & 0xE0) == 0xC0) {
    continuation_count = 1;
    result = first & 0x1F;
    minimum = 0x80;
  } else if ((first & 0xF0) == 0xE0) {
    continuation_count = 2;
    result = first & 0x0F;
    minimum = 0x800;
  } else if ((first & 0xF8) == 0xF0) {
    continuation_count = 3;
    result = first & 0x07;
    minimum = 0x10000;
  } else {
    throw std::runtime_error("Artifact dependency contains invalid UTF-8");
  }
  for (int index = 0; index < continuation_count; ++index) {
    if (offset >= text.size()) {
      throw std::runtime_error("Artifact dependency contains truncated UTF-8");
    }
    const auto byte = static_cast<unsigned char>(text[offset++]);
    if ((byte & 0xC0) != 0x80) {
      throw std::runtime_error("Artifact dependency contains invalid UTF-8");
    }
    result = (result << 6) | (byte & 0x3F);
  }
  if (result < minimum || result > 0x10FFFF ||
      (result >= 0xD800 && result <= 0xDFFF)) {
    throw std::runtime_error("Artifact dependency contains non-canonical UTF-8");
  }
  return result;
}

bool isJavaWhitespace(uint32_t code_point) {
  return (code_point >= 0x0009 && code_point <= 0x000D) ||
      (code_point >= 0x001C && code_point <= 0x0020) ||
      code_point == 0x1680 ||
      (code_point >= 0x2000 && code_point <= 0x2006) ||
      (code_point >= 0x2008 && code_point <= 0x200A) ||
      code_point == 0x2028 || code_point == 0x2029 ||
      code_point == 0x205F || code_point == 0x3000;
}

void validateArtifactDependencyField(
    const std::string& value, const char* field) {
  if (value.empty()) {
    throw std::runtime_error(
        std::string("Artifact dependency ") + field + " is empty");
  }
  bool has_non_whitespace = false;
  size_t offset = 0;
  while (offset < value.size()) {
    const uint32_t code_point = nextUtf8CodePoint(value, offset);
    if (code_point <= 0x1F ||
        (code_point >= 0x7F && code_point <= 0x9F)) {
      throw std::runtime_error(
          std::string("Artifact dependency ") + field +
          " contains a Unicode control character");
    }
    has_non_whitespace = has_non_whitespace || !isJavaWhitespace(code_point);
  }
  if (!has_non_whitespace) {
    throw std::runtime_error(
        std::string("Artifact dependency ") + field + " is blank");
  }
}

int compareUnsignedUtf8(std::string_view left, std::string_view right) {
  const size_t common_size = std::min(left.size(), right.size());
  for (size_t index = 0; index < common_size; ++index) {
    const auto left_byte = static_cast<unsigned char>(left[index]);
    const auto right_byte = static_cast<unsigned char>(right[index]);
    if (left_byte < right_byte) {
      return -1;
    }
    if (left_byte > right_byte) {
      return 1;
    }
  }
  return left.size() < right.size() ? -1 : left.size() > right.size() ? 1 : 0;
}

int compareArtifactDependencies(
    const proto::ArtifactDependency& left,
    const std::string& right_kind,
    const std::string& right_id,
    const std::string& right_version) {
  int comparison = compareUnsignedUtf8(left.kind(), right_kind);
  if (comparison == 0) {
    comparison = compareUnsignedUtf8(left.id(), right_id);
  }
  if (comparison == 0) {
    comparison = compareUnsignedUtf8(left.version(), right_version);
  }
  return comparison;
}

template <typename Artifact>
void validateArtifactProvenance(const Artifact& artifact) {
  const bool known_execution_kind =
      artifact.execution_kind() == proto::ARTIFACT_EXECUTION_KIND_BUILD ||
      artifact.execution_kind() == proto::ARTIFACT_EXECUTION_KIND_EXPORT;
  const bool known_empty_policy =
      artifact.empty_partition_policy() ==
          proto::ARTIFACT_EMPTY_PARTITION_POLICY_FORBID ||
      artifact.empty_partition_policy() ==
          proto::ARTIFACT_EMPTY_PARTITION_POLICY_ALLOW_ZERO_ROWS;
  if (!known_execution_kind || !known_empty_policy ||
      artifact.dependencies().empty() ||
      !artifact.has_dependency_set_checksum() ||
      artifact.dependency_set_checksum().algorithm() !=
          proto::Checksum::ALGORITHM_SHA256 ||
      artifact.dependency_set_checksum().digest().size() != 32) {
    throw std::runtime_error(
        "Artifact binding has incomplete execution provenance");
  }
  std::string canonical;
  std::string previous_kind;
  std::string previous_id;
  std::string previous_version;
  bool first = true;
  for (const auto& dependency : artifact.dependencies()) {
    validateArtifactDependencyField(dependency.kind(), "kind");
    validateArtifactDependencyField(dependency.id(), "id");
    validateArtifactDependencyField(dependency.version(), "version");
    if (!first) {
      const bool duplicate_identity = dependency.kind() == previous_kind &&
          dependency.id() == previous_id;
      if (duplicate_identity || compareArtifactDependencies(
              dependency, previous_kind, previous_id, previous_version) <= 0) {
        throw std::runtime_error(
            "Artifact dependencies are not canonically ordered and unique");
      }
    }
    first = false;
    previous_kind = dependency.kind();
    previous_id = dependency.id();
    previous_version = dependency.version();
    appendLengthPrefixed(canonical, dependency.kind());
    appendLengthPrefixed(canonical, dependency.id());
    appendLengthPrefixed(canonical, dependency.version());
  }
  const auto actual = sha256(canonical.data(), canonical.size());
  if (!constantTimeEqual(
          artifact.dependency_set_checksum().digest(), actual)) {
    throw std::runtime_error("Artifact dependency-set SHA-256 mismatch");
  }
}

void validateProtocol(const proto::ProtocolVersion& version) {
  if (version.GetReflection()->GetUnknownFields(version).field_count() != 0) {
    throw std::runtime_error("TaskRequest protocol contains unknown fields");
  }
  const auto& expected = capability::canonicalProtocolVersion();
  if (version.major() != expected.major() || version.minor() != expected.minor()) {
    throw std::runtime_error(
        "Unsupported TaskRequest protocol " + std::to_string(version.major()) +
        "." + std::to_string(version.minor()));
  }
  if (version.rollout_epoch() != expected.rollout_epoch()) {
    throw std::runtime_error("TaskRequest rollout epoch mismatch");
  }
  if (!constantTimeEqual(version.descriptor_set_sha256(), expected.descriptor_set_sha256())) {
    throw std::runtime_error("TaskRequest canonical descriptor hash mismatch");
  }
}

void validateCallbackAuthority(const proto::TaskRequest& request) {
  const auto& attempt = request.attempt();
  const auto& owner = attempt.execution_owner();
  auto blank = [](const std::string& value) {
    return value.empty() || std::all_of(value.begin(), value.end(),
        [](unsigned char character) { return std::isspace(character); });
  };
  if (blank(attempt.query_or_job_id()) || blank(attempt.task_id()) || attempt.plan_epoch() == 0 ||
      attempt.fencing_token() == 0 || attempt.control_epoch() == 0 || !attempt.has_execution_owner() ||
      blank(owner.owner_id()) || blank(owner.owner_incarnation()) || owner.fencing_token() == 0 ||
      attempt.GetReflection()->GetUnknownFields(attempt).field_count() != 0 ||
      owner.GetReflection()->GetUnknownFields(owner).field_count() != 0) {
    throw std::runtime_error("TaskRequest attempt requires task, control and execution-owner identities");
  }
  checkedInt64(attempt.plan_epoch(), "plan_epoch");
  checkedInt64(attempt.fencing_token(), "fencing_token");
  checkedInt64(attempt.control_epoch(), "control_epoch");
  checkedInt64(owner.fencing_token(), "execution_owner.fencing_token");
  if (attempt.stage_id() < 0 || attempt.partition_id() < 0 ||
      attempt.attempt_id() > static_cast<uint32_t>(std::numeric_limits<int32_t>::max())) {
    throw std::runtime_error("TaskRequest attempt ordinal exceeds Java accounting domain");
  }
  const auto& security = request.security();
  if (!request.has_security() || blank(security.tenant_id()) || blank(security.principal()) ||
      security.GetReflection()->GetUnknownFields(security).field_count() != 0 ||
      request.trace_context().GetReflection()->GetUnknownFields(request.trace_context()).field_count() != 0) {
    throw std::runtime_error("TaskRequest security or trace authority is incomplete or unknown");
  }
  if (request.deadline_epoch_ms() == 0) throw std::runtime_error("TaskRequest requires a positive deadline");
  checkedInt64(request.deadline_epoch_ms(), "deadline_epoch_ms");
}

void validatePlanChecksum(const proto::TaskRequest& request) {
  if (request.substrait_plan().empty()) {
    throw std::runtime_error("TaskRequest requires a non-empty Substrait plan");
  }
  if (!request.has_substrait_plan_checksum() ||
      request.substrait_plan_checksum().algorithm() !=
          proto::Checksum::ALGORITHM_SHA256) {
    throw std::runtime_error("TaskRequest requires a SHA-256 plan checksum");
  }
  const auto actual = sha256(
      request.substrait_plan().data(), request.substrait_plan().size());
  if (!constantTimeEqual(
          request.substrait_plan_checksum().digest(), actual)) {
    throw std::runtime_error("TaskRequest Substrait plan checksum mismatch");
  }
}

split::FileFormatType parseFileFormat(proto::FileFormat format) {
  switch (format) {
    case proto::FILE_FORMAT_PARQUET:
      return split::FileFormatType::PARQUET;
    case proto::FILE_FORMAT_ORC:
      return split::FileFormatType::ORC;
    case proto::FILE_FORMAT_LANCE:
      return split::FileFormatType::LANCE;
    case proto::FILE_FORMAT_METADATA_JSON:
      return split::FileFormatType::METADATA_JSON;
    case proto::FILE_FORMAT_METADATA_DIRECTORY:
      return split::FileFormatType::METADATA_DIRECTORY;
    case proto::FILE_FORMAT_METADATA_AVRO:
      return split::FileFormatType::METADATA_AVRO;
    case proto::FILE_FORMAT_UNSPECIFIED:
    default:
      throw std::runtime_error("FileSplitDetail requires a supported file format");
  }
}

std::string deleteTypeToString(proto::DeleteFileType type) {
  switch (type) {
    case proto::DELETE_FILE_TYPE_POSITION:
      return "position";
    case proto::DELETE_FILE_TYPE_EQUALITY:
      return "equality";
    case proto::DELETE_FILE_TYPE_DELETION_VECTOR:
      return "deletion_vector";
    case proto::DELETE_FILE_TYPE_UNSPECIFIED:
    default:
      throw std::runtime_error("Iceberg delete file type is unspecified");
  }
}

std::string icebergReadModeToString(proto::IcebergReadMode mode) {
  switch (mode) {
    case proto::ICEBERG_READ_MODE_SNAPSHOT:
      return "FULL";
    case proto::ICEBERG_READ_MODE_TIME_TRAVEL:
      return "TIME_TRAVEL";
    case proto::ICEBERG_READ_MODE_INCREMENTAL:
      return "INCREMENTAL";
    case proto::ICEBERG_READ_MODE_UNSPECIFIED:
    default:
      throw std::runtime_error("Iceberg read mode is unspecified");
  }
}

std::string icebergContentToString(int32_t content) {
  switch (content) {
    case 0:
      return "DATA";
    case 1:
      return "POSITION_DELETES";
    case 2:
      return "EQUALITY_DELETES";
    default:
      throw std::runtime_error("Unsupported Iceberg content type");
  }
}

std::string paimonReadModeToString(proto::PaimonReadMode mode) {
  switch (mode) {
    case proto::PAIMON_READ_MODE_APPEND:
      return "APPEND";
    case proto::PAIMON_READ_MODE_PRIMARY_KEY:
      return "PRIMARY_KEY";
    case proto::PAIMON_READ_MODE_CHANGELOG:
      return "CHANGELOG";
    case proto::PAIMON_READ_MODE_INCREMENTAL:
      return "INCREMENTAL";
    case proto::PAIMON_READ_MODE_UNSPECIFIED:
    default:
      throw std::runtime_error("Paimon read mode is unspecified");
  }
}

std::string changelogProducerToString(proto::PaimonChangelogProducer producer) {
  switch (producer) {
    case proto::PAIMON_CHANGELOG_PRODUCER_NONE:
      return "NONE";
    case proto::PAIMON_CHANGELOG_PRODUCER_INPUT:
      return "INPUT";
    case proto::PAIMON_CHANGELOG_PRODUCER_LOOKUP:
      return "LOOKUP";
    case proto::PAIMON_CHANGELOG_PRODUCER_FULL_COMPACTION:
      return "FULL_COMPACTION";
    case proto::PAIMON_CHANGELOG_PRODUCER_UNSPECIFIED:
    default:
      throw std::runtime_error("Paimon changelog producer is unspecified");
  }
}

std::string mergeEngineToString(proto::PaimonMergeEngine engine) {
  switch (engine) {
    case proto::PAIMON_MERGE_ENGINE_DEDUPLICATE:
      return "deduplicate";
    case proto::PAIMON_MERGE_ENGINE_PARTIAL_UPDATE:
      return "partial_update";
    case proto::PAIMON_MERGE_ENGINE_AGGREGATION:
      return "aggregation";
    case proto::PAIMON_MERGE_ENGINE_FIRST_ROW:
      return "first_row";
    case proto::PAIMON_MERGE_ENGINE_UNSPECIFIED:
    default:
      throw std::runtime_error("Paimon merge engine is unspecified");
  }
}

IcebergConfig parseIceberg(const proto::DataSplit& source, const SplitConfig& split, bool qualifiedDeletes) {
  const auto& detail = source.file_detail().iceberg();
  IcebergConfig config;
  config.snapshot_id = detail.snapshot_id();
  config.data_file_size_bytes = checkedInt64(detail.data_file_size_bytes(), "data_file_size_bytes");
  if (config.data_file_size_bytes > 0
      && (split.start_offset > config.data_file_size_bytes
          || split.length > config.data_file_size_bytes - split.start_offset)) {
    throw std::invalid_argument("Iceberg split range exceeds its snapshot data object");
  }
  config.data_sequence_number = detail.data_sequence_number();
  config.spec_id = detail.spec_id();
  config.content = icebergContentToString(detail.content());
  config.read_mode = icebergReadModeToString(detail.read_mode());
  config.from_snapshot_id = detail.from_snapshot_id();
  config.to_snapshot_id = detail.to_snapshot_id();
  config.delete_files.reserve(detail.delete_files_size());
  std::unordered_set<std::string_view> retainedLocations;
  for (const auto& file : detail.delete_files()) {
    // Exact positional evidence cannot be downgraded to the ordinary location-based reader.
    if (file.has_position_dependency() && !qualifiedDeletes) {
      throw std::invalid_argument("Retained Iceberg mixed deletes require their independently qualified reader");
    }
    DeleteFileConfig parsed;
    parsed.file_path = file.opaque_location();
    parsed.delete_type = deleteTypeToString(file.delete_type());
    parsed.equality_fields.assign(
        file.equality_fields().begin(), file.equality_fields().end());
    parsed.record_count = file.record_count();
    parsed.data_sequence_number = file.data_sequence_number();
    parsed.dv_file_path = file.deletion_vector_location();
    if (!file.equality_field_ids().empty()) {
      if (parsed.delete_type != "equality" || file.equality_field_ids_size() != file.equality_fields_size()) {
        throw std::invalid_argument("Iceberg equality field IDs differ from the declared key arity");
      }
      std::unordered_set<int32_t> ids;
      for (auto id : file.equality_field_ids()) {
        if (id <= 0 || !ids.insert(id).second) {
          throw std::invalid_argument("Invalid or duplicate Iceberg equality field ID");
        }
        parsed.equality_field_ids.push_back(id);
      }
    }
    if (file.has_equality_dependency()) {
      if (!retainedLocations.insert(file.opaque_location()).second) {
        throw std::invalid_argument("Duplicate retained Iceberg equality dependency");
      }
      parsed.retained_equality = split::requireIcebergEqualityDependencyShape(source, file);
    }
    if (file.has_position_dependency()) {
      if (!retainedLocations.insert(file.opaque_location()).second) {
        throw std::invalid_argument("Duplicate retained Iceberg positional dependency");
      }
      parsed.retained_position = split::requireIcebergPositionDependencyShape(source, file);
    }
    config.delete_files.push_back(std::move(parsed));
  }
  return config;
}

void parseSchemaEvolution(const proto::SchemaEvolution& evolution, SplitConfig& config);

PaimonConfig parsePaimon(const proto::PaimonSplitDetail& detail, const SplitConfig& split) {
  if (!detail.has_merge_policy()) throw std::invalid_argument("Paimon split requires exact SDK merge policy");
  PaimonConfig config;
  config.merge_engine = mergeEngineToString(detail.merge_engine());
  config.changelog_mode = detail.changelog_mode() ||
      detail.read_mode() == proto::PAIMON_READ_MODE_CHANGELOG;
  config.primary_keys.assign(
      detail.primary_keys().begin(), detail.primary_keys().end());
  config.bucket_id = detail.bucket_id();
  config.snapshot_id = detail.snapshot_id();
  config.from_snapshot_id = detail.from_snapshot_id();
  config.to_snapshot_id = detail.to_snapshot_id();
  config.read_mode = paimonReadModeToString(detail.read_mode());
  config.changelog_producer =
      changelogProducerToString(detail.changelog_producer());
  config.deletion_vectors_enabled = detail.deletion_vectors_enabled();
  config.needs_merge = detail.needs_merge();
  if (config.needs_merge && split.start_offset != 0) {
    throw std::runtime_error("Paimon merge requires a whole primary file");
  }
  config.ignore_delete = detail.merge_policy().ignore_delete();
  config.remove_record_on_delete = detail.merge_policy().remove_record_on_delete();
  config.sequence_column = detail.sequence_column();
  config.aggregation_specs.insert(
      detail.aggregation_specs().begin(), detail.aggregation_specs().end());
  config.lsm_levels.reserve(detail.lsm_levels_size());
  bool hasWholePrimaryFile = !config.needs_merge;
  for (const auto& level : detail.lsm_levels()) {
    split::LsmLevelConfig parsed;
    parsed.level = level.level();
    for (const auto& file : level.files()) {
      if (file.opaque_location().empty() || file.file_size() == 0 || !file.has_scan()
          || !file.scan().has_schema_evolution()
          || file.scan().row_start() > file.scan().row_end()
          || file.scan().row_end() > file.scan().physical_rows()
          || file.scan().physical_rows() > std::numeric_limits<int64_t>::max()
          || file.min_sequence_number() > file.max_sequence_number()) {
        throw std::invalid_argument("Paimon LSM file has invalid exact physical metadata");
      }
      if (file.scan().has_deletion_vector()) {
        const auto& vector = file.scan().deletion_vector();
        if (vector.opaque_location().empty() || vector.physical_rows() != file.scan().physical_rows()
            || vector.byte_length() < 4 || vector.byte_length() > 64 * 1024 * 1024
            || vector.byte_offset() > UINT64_MAX - vector.byte_length()
            || (vector.has_cardinality() && vector.cardinality() > vector.physical_rows())) {
          throw std::invalid_argument("Paimon deletion vector has invalid exact file range metadata");
        }
      }
      split::PhysicalFileConfig physical;
      physical.file_path = file.opaque_location();
      physical.file_format = parseFileFormat(file.file_format());
      physical.file_size = file.file_size();
      if (!hasWholePrimaryFile && physical.file_path == split.file_path &&
          physical.file_size == static_cast<uint64_t>(split.length)) {
        hasWholePrimaryFile = true;
      }
      physical.min_sequence_number = file.min_sequence_number();
      physical.max_sequence_number = file.max_sequence_number();
      SplitConfig evolution;
      parseSchemaEvolution(file.scan().schema_evolution(), evolution);
      physical.column_mappings = std::move(evolution.column_mappings);
      physical.type_promotions = std::move(evolution.type_promotions);
      if (physical.file_format == split::FileFormatType::LANCE) {
        proto::FileSplitDetail read;
        read.set_file_format(file.file_format());
        *read.mutable_physical_file_scan() = file.scan();
        physical.lance_read_unit = read.SerializeAsString();
      }
      if (file.scan().has_deletion_vector()) {
        if (config.needs_merge && physical.file_format == split::FileFormatType::PARQUET &&
            (file.scan().row_start() != 0 || file.scan().row_end() != file.scan().physical_rows())) {
          throw std::invalid_argument("Paimon Parquet merge vector requires the whole original row domain");
        }
        physical.deletion_vector = std::make_shared<const proto::DeletionVectorReference>(
            file.scan().deletion_vector());
      }
      parsed.files.push_back(std::move(physical));
    }
    parsed.total_record_count = level.total_record_count();
    config.lsm_levels.push_back(std::move(parsed));
  }
  if (!hasWholePrimaryFile) {
    throw std::runtime_error("Paimon merge requires a whole primary file");
  }
  return config;
}

void parseSchemaEvolution(
    const proto::SchemaEvolution& evolution, SplitConfig& config) {
  config.column_mappings.reserve(evolution.column_mappings_size());
  for (const auto& mapping : evolution.column_mappings()) {
    ColumnMappingConfig parsed;
    parsed.source_id = mapping.source_field_id();
    parsed.target_id = mapping.target_field_id();
    parsed.source_name = mapping.source_name();
    parsed.target_name = mapping.target_name();
    parsed.default_value = mapping.default_value();
    config.column_mappings.push_back(std::move(parsed));
  }
  config.type_promotions.reserve(evolution.type_promotions_size());
  for (const auto& promotion : evolution.type_promotions()) {
    TypePromotionConfig parsed;
    parsed.field_id = promotion.field_id();
    parsed.source_type = promotion.source_type();
    parsed.target_type = promotion.target_type();
    parsed.column_name = promotion.column_name();
    config.type_promotions.push_back(std::move(parsed));
  }
  split::requireNamedTypePromotions(config.type_promotions, config.column_mappings);
}

// The common attempt validator enforces the signed range. The first durable attempt is zero.
// This is an additional exact terminal task cohort, not a change to the
// ordinary READ contract. The existing artifact binding validation still
// verifies the terminal sink, original dependency vector and task authority.
bool retainedTerminalExport(const proto::TaskRequest& request) {
  if (request.task_kind() != proto::TASK_KIND_BACKGROUND_EXPORT ||
      request.execution_options().direct_result_output() || request.deadline_epoch_ms() == 0 ||
      request.resource_grant().object_store_read_bytes() == 0 || request.resource_grant().native_memory_bytes() == 0 ||
      request.attempt().control_epoch() == 0 ||
      request.attempt().fencing_token() == 0 || !request.attempt().has_execution_owner()) return false;
  const auto& owner = request.attempt().execution_owner();
  const auto* binding = retained::retainedTerminalSink(request);
  if (binding == nullptr) return false;
  const auto& output = binding->output_artifact();
  return !owner.owner_id().empty() && !owner.owner_incarnation().empty() && owner.fencing_token() != 0 &&
      output.has_tabular_output_schema() && output.execution_kind() == proto::ARTIFACT_EXECUTION_KIND_EXPORT &&
      output.work_kind() == proto::ARTIFACT_WORK_KIND_RELATIONAL_PARTITION;
}

// A retained compute stage already owns a durable external Shuffle producer
// and its independently configured source I/O budget. Ordinary READ is unchanged.
bool retainedComputeExport(const proto::TaskRequest& request) {
  if (request.task_kind() != proto::TASK_KIND_SHUFFLE_WRITE || request.operator_bindings_size() != 0 ||
      request.execution_options().direct_result_output() || request.execution_options().has_write() ||
      request.deadline_epoch_ms() == 0 || request.resource_grant().object_store_read_bytes() == 0 ||
      request.resource_grant().object_store_write_bytes() != 0 || request.resource_grant().native_memory_bytes() == 0 ||
      request.attempt().control_epoch() == 0 ||
      request.attempt().fencing_token() == 0 || !request.attempt().has_execution_owner()) return false;
  const auto& owner = request.attempt().execution_owner();
  const auto& shuffle = request.execution_options().shuffle();
  return !owner.owner_id().empty() && !owner.owner_incarnation().empty() && owner.fencing_token() != 0 &&
      shuffle.has_execution_binding() && shuffle.partition_count() != 0;
}

bool retainedExportStage(const proto::TaskRequest& request) {
  return retainedTerminalExport(request) || retainedComputeExport(request);
}

void requireRetainedExportReadBudget(const proto::TaskRequest& request, bool managedOssParquetRead) {
  if (request.task_kind() != proto::TASK_KIND_BACKGROUND_EXPORT &&
      request.task_kind() != proto::TASK_KIND_SHUFFLE_WRITE) return;
  uint64_t bytes = 0;
  bool retained = false;
  bool ordinary = false;
  const uint64_t grant = retained::exactSourceReadGrant(request);
  auto charge = [&](const proto::ExactObjectRevisionRef& revision) {
    if (!retainedExportStage(request) || !revision.has_size_bytes() ||
        (revision.provider() != proto::ExactObjectRevisionRef::PROVIDER_S3 &&
         !(managedOssParquetRead && request.task_kind() == proto::TASK_KIND_BACKGROUND_EXPORT &&
           revision.provider() == proto::ExactObjectRevisionRef::PROVIDER_OSS)) || revision.size_bytes() > grant - bytes) {
      throw std::runtime_error("Retained export read requires its original bounded exact object grant");
    }
    bytes += revision.size_bytes();
    retained = true;
  };
  for (const auto& selected : request.splits()) {
    if (pangrova::split::requiresExactSourceReader(selected)) {
      charge(selected.exact_source_revision());
      continue;
    }
    if (!selected.has_file_detail() || !selected.file_detail().has_scan_partition()) {
      ordinary = true;
      continue;
    }
    const auto& partition = selected.file_detail().scan_partition();
    if (!pangrova::lance::closure_profile::legacy(partition)) {
      throw std::runtime_error("Extent-pack partition requires a qualified original reader");
    }
    if (!partition.has_accepted_snapshot() || partition.accepted_snapshot().exact_revision_scope_sha256().empty()) {
      ordinary = true;
      continue;
    }
    if (!partition.has_exact_read_receipts() || !partition.exact_read_receipts().has_manifest()) {
      throw std::runtime_error("Retained export read lacks its original selected object receipts");
    }
    const auto& receipts = partition.exact_read_receipts();
    charge(receipts.manifest().revision());
    for (const auto& object : receipts.objects()) charge(object.revision());
  }
  if (retained && (ordinary || bytes == 0)) {
    throw std::runtime_error("Retained export read requires every original exact object receipt");
  }
}

// A local OSS read is issued for one original admission and one immutable
// publication. Dependent reads, exports and external tables have separate owners.
bool qualifiedManagedOssParquetRead(const proto::TaskRequest& request, std::string_view admission) {
  const auto& bindings = request.worker_local_storage_bindings();
  if (std::none_of(bindings.begin(), bindings.end(),
          [](const auto& binding) { return binding.has_qualified_managed_oss_parquet_read(); })) {
    return false;
  }
  const auto& grant = request.resource_grant();
  const bool typedExport = request.task_kind() == proto::TASK_KIND_BACKGROUND_EXPORT;
  const bool generatedSource = request.task_kind() == proto::TASK_KIND_BACKGROUND_BUILD;
  if (bindings.size() != (typedExport ? 2 : 1) || request.splits().empty() || admission.size() != 32 ||
      (!typedExport && !generatedSource && request.task_kind() != proto::TASK_KIND_READ) ||
      request.execution_options().has_write() ||
      request.has_copy_source_staging_command_sha256() || request.has_worker_local_copy_input() ||
      request.has_cdc_ingest() || request.has_compaction_stage() || request.has_worker_local_retained_file() ||
      !request.source_manifest_sha256().empty() ||
      (!typedExport && !generatedSource && !request.operator_bindings().empty()) ||
      grant.native_memory_bytes() <= 0 || grant.object_store_read_bytes() <= 0) {
    throw std::invalid_argument("Managed OSS Parquet requires its original sealed task and grant");
  }
  const auto& first = request.splits(0);
  const auto source = std::find_if(bindings.begin(), bindings.end(),
      [](const auto& value) { return value.has_qualified_managed_oss_parquet_read(); });
  if (source == bindings.end() || source->catalog().SerializeAsString() != first.catalog().SerializeAsString()) {
    throw std::invalid_argument("Managed OSS Parquet source role differs from its original catalog");
  }
  const auto& local = *source;
  if (generatedSource) {
    const proto::OperatorBinding* model = nullptr;
    const proto::OperatorBinding* sink = nullptr;
    if (request.splits_size() != 1 || request.operator_bindings_size() != 2 ||
        request.execution_options().has_shuffle() || request.execution_options().direct_result_output() ||
        !request.exchange_inputs().empty()) {
      throw std::invalid_argument("Generated OSS source requires the original local source-map task");
    }
    uint64_t remaining = grant.object_store_read_bytes();
    for (const auto& op : request.operator_bindings()) {
      if (op.artifacts_size() != 0 || op.resources().object_store_read_bytes() > remaining) {
        throw std::invalid_argument("Generated OSS source exceeds its original binding budget");
      }
      remaining -= op.resources().object_store_read_bytes();
      if (op.has_model() && !op.has_output_artifact() && pangrova::capability::isAiEmbedding(op.capability())) {
        model = &op;
      } else if (!op.has_model() && op.has_output_artifact() &&
                 pangrova::capability::isGeneratedValuesArtifactBuild(op.capability())) {
        sink = &op;
      }
    }
    if (model == nullptr || sink == nullptr || !first.has_exact_source_revision() ||
        !first.exact_source_revision().has_size_bytes() || first.exact_source_revision().size_bytes() == 0 ||
        first.exact_source_revision().size_bytes() > remaining || remaining > 1024ULL * 1024 * 1024) {
      throw std::invalid_argument("Generated OSS source has no exact bounded original model/source-map sink");
    }
    const auto& output = sink->output_artifact();
    const auto& uri = output.staging_uri();
    const bool localPath = (uri.starts_with("/") && !uri.starts_with("//")) || uri.starts_with("file:///");
    if (!localPath || output.has_storage_authority() || output.artifact_type() != "GENERATED_COLUMN_VALUES" ||
        output.work_kind() != proto::ARTIFACT_WORK_KIND_SOURCE_MAP ||
        output.execution_kind() != proto::ARTIFACT_EXECUTION_KIND_BUILD ||
        output.source_id() != first.source_id() || output.source_snapshot() != first.source_snapshot() ||
        output.publication_fencing_token() != request.attempt().fencing_token() ||
        sink->resources().object_store_write_bytes() == 0 ||
        output.format().SerializeAsString() != pangrova::capability::generatedValuesArtifactFormat().SerializeAsString() ||
        output.row_locator().SerializeAsString() != pangrova::capability::physicalRowLocatorContract().SerializeAsString()) {
      throw std::invalid_argument("Generated OSS source cannot substitute a remote or unrelated output authority");
    }
  }
  if (typedExport) {
    auto* sink = retained::retainedTerminalSink(request);
    if (!retainedTerminalExport(request) || sink == nullptr ||
        !pangrova::capability::isTypedTabularExport(sink->capability()) ||
        !request.exchange_inputs().empty() || grant.object_store_write_bytes() == 0) {
      throw std::invalid_argument("Managed Iceberg OSS source requires the original typed terminal export");
    }
    for (const auto& overlay : request.operator_bindings()) {
      if (&overlay == sink) continue;
      const auto& artifact = overlay.artifacts(0);
      if (artifact.has_original_generated_values_storage() || artifact.has_original_index_storage() ||
          artifact.source_id() != first.source_id() || artifact.source_snapshot() != first.source_snapshot()) {
        throw std::invalid_argument("Typed OSS source requires its original local generated publication");
      }
      for (const auto& object : artifact.split_objects()) {
        if (!object.opaque_uri().starts_with("/") || object.opaque_uri().starts_with("//") ||
            object.has_exact_revision() || !object.s3_version_id().empty()) {
          throw std::invalid_argument("Typed OSS source cannot borrow a remote generated read role");
        }
      }
    }
    const auto& output = sink->output_artifact();
    const auto& authority = output.storage_authority();
    const auto target = std::find_if(bindings.begin(), bindings.end(),
        [&](const auto& value) { return &value != &local; });
    if (!output.has_storage_authority() || output.artifact_type() != "TABULAR_EXPORT" ||
        output.tabular_output_cohort() != proto::TABULAR_OUTPUT_COHORT_ORDERED_CHUNKS_V1 ||
        output.tabular_output_logical_types().empty() || !authority.require_s3_version() ||
        authority.exact_revision_scope_sha256().size() != 32 ||
        authority.catalog().catalog_name() == first.catalog().catalog_name() ||
        target == bindings.end() || !target->has_s3() || target->has_oss() ||
        target->catalog().SerializeAsString() != authority.catalog().SerializeAsString() ||
        target->tenant_id() != request.security().tenant_id() ||
        !target->GetReflection()->GetUnknownFields(*target).empty()) {
      throw std::invalid_argument("Typed OSS source requires its independently bound exact S3 target");
    }
    std::vector<const google::protobuf::FieldDescriptor*> fields;
    target->GetReflection()->ListFields(*target, &fields);
    for (const auto* field : fields) {
      using Storage = proto::ObjectStoreExecutionBinding;
      if (field->number() != Storage::kCatalogFieldNumber && field->number() != Storage::kTenantIdFieldNumber &&
          field->number() != Storage::kWarehouseUriFieldNumber && field->number() != Storage::kS3FieldNumber) {
        throw std::invalid_argument("Typed OSS source cannot add another output or read role");
      }
    }
  }
  const auto& marker = local.qualified_managed_oss_parquet_read();
  if (!local.has_oss() || local.has_s3() || !constantTimeEqual(marker.task_sha256(), std::string(admission))) {
    throw std::invalid_argument("Managed OSS Parquet role differs from its admitted task");
  }
  bool indexed = false;
  const auto catalog = first.catalog().SerializeAsString();
  std::unordered_set<std::string_view> locations;
  for (const auto& split : request.splits()) {
    const auto& detail = split.file_detail();
    const bool iceberg = split.has_iceberg_exact_table_root() && detail.has_iceberg() &&
        detail.iceberg().delete_files().empty() && detail.read_unit_case() == proto::FileSplitDetail::READ_UNIT_NOT_SET;
    const bool append = split.has_paimon_exact_table_root() && detail.has_paimon() &&
        detail.paimon().read_mode() == proto::PAIMON_READ_MODE_APPEND && !detail.paimon().needs_merge() &&
        !detail.paimon().deletion_vectors_enabled() && detail.paimon().primary_keys().empty();
    if (iceberg == append || ((typedExport || generatedSource) &&
        (!iceberg || !detail.index_eval_hints().empty())) ||
        detail.file_format() != proto::FILE_FORMAT_PARQUET || detail.has_system_table() ||
        split.has_external_iceberg_read() || split.has_external_paimon_read() || split.has_lance_exact_table_root() ||
        split.exact_source_revision().provider() != proto::ExactObjectRevisionRef::PROVIDER_OSS ||
        split.exact_source_revision().scope_sha256() != marker.scope_sha256() ||
        split.source_id() != first.source_id() || split.source_snapshot() != first.source_snapshot() ||
        split.iceberg_exact_table_root() != first.iceberg_exact_table_root() ||
        split.paimon_exact_table_root() != first.paimon_exact_table_root() ||
        split.catalog().SerializeAsString() != catalog || !locations.insert(split.opaque_location()).second) {
      throw std::invalid_argument("Managed OSS Parquet requires one original table, snapshot and object scope");
    }
    indexed |= !detail.index_eval_hints().empty();
  }
  // The scalar route verifies the exact encryption policy against its own
  // receipt. Plain data reads never inherit an index or writer policy.
  if (!indexed && (marker.server_side_encryption() != proto::OrdinaryOssWritePolicy::UNSPECIFIED ||
                   !marker.kms_key_id().empty())) {
    throw std::invalid_argument("Plain managed OSS data reads do not carry an index encryption policy");
  }
  return true;
}

bool isPaimonOssLogicalRead(const proto::DataSplit& split) {
  return split.has_paimon_exact_table_root() &&
      split.exact_source_revision().provider() == proto::ExactObjectRevisionRef::PROVIDER_OSS &&
      (pangrova::split::requiresPaimonExactMorReader(split) || pangrova::split::isPaimonMow(split));
}

bool qualifiedPaimonOssLogicalRead(const proto::TaskRequest& request, std::string_view originalAdmissionDigest) {
  const auto& splits = request.splits();
  const auto original = std::find_if(splits.begin(), splits.end(), isPaimonOssLogicalRead);
  if (original == splits.end()) return false;
  const auto& grant = request.resource_grant();
  const auto& write = request.execution_options().write();
  const bool fixedMutation = request.task_kind() == proto::TASK_KIND_WRITE;
  const bool sameFixedOutput = fixedMutation && request.execution_options().has_write() &&
      (write.write_mode() == "DELETE" || write.write_mode() == "MERGE") &&
      write.output_binding().has_connector() &&
      write.output_binding().connector().catalog().SerializeAsString() == original->catalog().SerializeAsString() &&
      write.output_binding().connector().output_handle().type_url() == "pangrova.io/connector/paimon/output-handle" &&
      write.target_table() == original->source_id() && original->catalog().connector_provider() == "paimon" &&
      grant.object_store_write_bytes() > 0 && grant.spill_bytes() > 0;
  if (originalAdmissionDigest.size() != 32 ||
      !(sameFixedOutput || (request.task_kind() == proto::TASK_KIND_READ && !request.execution_options().has_write())) ||
      request.has_worker_local_copy_input() || request.has_cdc_ingest() || request.has_compaction_stage() ||
      request.operator_bindings_size() != 0 || grant.native_memory_bytes() <= 0 || grant.object_store_read_bytes() <= 0) {
    throw std::invalid_argument("Expected an original Paimon read or the same separately issued fixed-key writer");
  }
  const auto& catalog = original->catalog();
  const auto& root = original->paimon_exact_table_root();
  const auto& scope = original->exact_source_revision().scope_sha256();
  const auto& local = pangrova::resource::requireWorkerLocalStorage(request.worker_local_storage_bindings(),
      catalog, request.security().tenant_id(), root);
  const auto& marker = local.qualified_paimon_oss_logical_read();
  if (marker.has_original_fixed_mutation_approval_sha256() != fixedMutation ||
      (fixedMutation && (marker.original_fixed_mutation_approval_sha256().size() != 32 ||
       marker.original_fixed_mutation_approval_sha256().find_first_not_of(char(0)) == std::string::npos)) ||
      !local.has_oss() || local.has_s3() || !local.has_qualified_paimon_oss_logical_read() ||
      local.has_ordinary_oss_write_policy() || local.has_qualified_lance_oss_blob_read() ||
      local.has_qualified_lance_oss_blob_write() || local.has_qualified_lance_scalar_read() ||
      local.has_qualified_lance_official_index_read() || local.has_qualified_lance_realtime_history_read() ||
      !marker.GetReflection()->GetUnknownFields(marker).empty() || scope.size() != 32 ||
      !constantTimeEqual(marker.scope_sha256(), scope) ||
      !constantTimeEqual(marker.task_sha256(), std::string(originalAdmissionDigest))) {
    throw std::invalid_argument("Paimon OSS logical read lacks its independent original Worker role");
  }
  const auto catalogWire = catalog.SerializeAsString();
  for (const auto& split : splits) {
    if (!isPaimonOssLogicalRead(split) || root != split.paimon_exact_table_root() ||
        scope != split.exact_source_revision().scope_sha256() || catalogWire != split.catalog().SerializeAsString()) {
      throw std::invalid_argument("Paimon OSS logical task differs from its one original retained scope");
    }
  }
  return true;
}

void requireExternalLanceRead(const proto::TaskRequest& request, std::string_view originalDigest) {
  const auto& splits = request.splits();
  const auto& bindings = request.worker_local_storage_bindings();
  const bool enrolled = std::any_of(bindings.begin(), bindings.end(),
      [](const auto& local) { return local.has_qualified_external_lance_read(); });
  const bool external = std::any_of(splits.begin(), splits.end(),
      [](const auto& split) { return split.file_detail().scan_partition().has_external_lance(); });
  if (!external && !enrolled) return;
  const auto& grant = request.resource_grant();
  if (!external || !enrolled || bindings.size() != 1 || splits.size() != 1 || originalDigest.size() != 32 ||
      request.task_kind() != proto::TASK_KIND_READ || request.has_worker_local_copy_input() ||
      request.has_cdc_ingest() || request.has_compaction_stage() || request.execution_options().has_write() ||
      request.operator_bindings_size() != 0 || grant.native_memory_bytes() <= 0 ||
      grant.object_store_read_bytes() <= 0 || grant.object_store_write_bytes() != 0) {
    throw std::invalid_argument("External Lance requires its single authorized read task");
  }
  const auto& split = splits.Get(0);
  const auto& part = split.file_detail().scan_partition();
  const auto& observed = part.external_lance();
  const auto& receipts = part.exact_read_receipts();
  if (!pangrova::lance::closure_profile::legacy(receipts)) {
    throw std::invalid_argument("Extent-pack receipts cannot describe an external partition");
  }
  const auto& local = bindings.Get(0);
  if (split.file_detail().file_format() != proto::FILE_FORMAT_LANCE || part.has_accepted_snapshot() ||
      split.has_exact_source_revision() || split.has_external_iceberg_read() || split.has_external_paimon_read() ||
      split.has_lance_exact_table_root() || split.has_iceberg_exact_table_root() || split.has_paimon_exact_table_root() ||
      split.partition_values_size() || part.physical_rows() == 0 || part.physical_rows() > 1'048'576 ||
      !part.has_visible_rows() || part.visible_rows() != part.physical_rows() || receipts.objects_size() != 1 ||
      receipts.complete_data_objects() != 1 || receipts.physical_projection_size() == 0 ||
      observed.dataset_uri() != split.opaque_location() || std::to_string(observed.version()) != split.source_snapshot() ||
      observed.catalog().SerializeAsString() != split.catalog().SerializeAsString() ||
      split.data_object_id() != observed.registration_id() + ":" + split.source_snapshot() + ":" +
          std::to_string(part.partition_id()) || receipts.manifest().revision().size_bytes() > grant.object_store_read_bytes() ||
      receipts.objects(0).revision().size_bytes() > grant.object_store_read_bytes() - receipts.manifest().revision().size_bytes()) {
    throw std::invalid_argument("External Lance partition differs from its frozen observation or grant");
  }
  for (const auto* member : {&receipts.manifest(), &receipts.objects(0)}) {
    (void)pangrova::resource::requireExternalLanceReadRoute(observed, *member, local,
        request.security().tenant_id(), originalDigest);
  }
}

void requireExternalPaimonRead(const proto::TaskRequest& request, std::string_view originalDigest) {
  const auto& splits = request.splits();
  const auto& bindings = request.worker_local_storage_bindings();
  const bool enrolled = std::any_of(bindings.begin(), bindings.end(),
      [](const auto& local) { return local.has_qualified_external_paimon_read(); });
  const bool external = std::any_of(splits.begin(), splits.end(),
      [](const auto& split) { return split.has_external_paimon_read(); });
  if (!external && !enrolled) return;
  const auto& grant = request.resource_grant();
  if (!external || !enrolled || bindings.size() != 1 || splits.size() > 256 || originalDigest.size() != 32 ||
      request.task_kind() != proto::TASK_KIND_READ || request.has_worker_local_copy_input() ||
      request.has_cdc_ingest() || request.has_compaction_stage() || request.execution_options().has_write() ||
      request.operator_bindings_size() != 0 || grant.native_memory_bytes() <= 0 || grant.object_store_read_bytes() <= 0) {
    throw std::invalid_argument("External Paimon requires the original registered READ and its resource grant");
  }
  const auto& local = bindings.Get(0);
  const auto& marker = local.qualified_external_paimon_read();
  if (!local.has_oss() || local.has_s3() || local.has_ordinary_oss_write_policy() ||
      local.has_qualified_lance_oss_blob_read() || local.has_qualified_lance_oss_blob_write() ||
      local.has_qualified_lance_scalar_read() || local.has_qualified_lance_official_index_read() ||
      local.has_qualified_lance_realtime_history_read() || local.has_qualified_lance_oss_selected_read() ||
      local.has_qualified_iceberg_equality_read() || local.has_qualified_paimon_oss_logical_read() ||
      local.qualified_generated_values_reads_size() != 0 || local.has_qualified_generated_value_output() || local.has_qualified_native_index_output() || local.qualified_native_index_reads_size() != 0 ||
      local.has_qualified_lance_retained_blob_result() || !marker.GetReflection()->GetUnknownFields(marker).empty() ||
      !constantTimeEqual(marker.task_sha256(), std::string(originalDigest))) {
    throw std::invalid_argument("External Paimon Worker role is missing or not bound to this original task");
  }
  const auto& first = splits.Get(0);
  const auto registration = first.external_paimon_read().SerializeAsString();
  uint64_t remaining = grant.object_store_read_bytes();
  std::unordered_set<std::string> paths;
  for (const auto& split : splits) {
    if (!split.has_external_paimon_read() || !split.has_paimon_exact_table_root() ||
        !paths.emplace(split.opaque_location()).second || split.source_id() != first.source_id() ||
        split.source_snapshot() != first.source_snapshot() || split.paimon_exact_table_root() != first.paimon_exact_table_root() ||
        registration != split.external_paimon_read().SerializeAsString() || split.length() > remaining) {
      throw std::invalid_argument("External Paimon task exceeds its signed registration or grant");
    }
    const auto source = pangrova::split::requireExactSourceIdentity(split);
    (void)pangrova::split::requireExactSourceStorageRoute(source, local, request.security().tenant_id());
    remaining -= split.length();
  }
}

bool isIcebergEqualityCandidate(const proto::DataSplit& split) {
  const auto& deletes = split.file_detail().iceberg().delete_files();
  return split.has_iceberg_exact_table_root() && std::any_of(deletes.begin(), deletes.end(),
      [](const auto& file) { return file.has_equality_dependency(); });
}

const proto::ObjectStoreExecutionBinding* qualifiedIcebergEqualityRead(
    const proto::TaskRequest& request, std::string_view originalAdmissionDigest, size_t& dependentSplits) {
  const auto& splits = request.splits();
  const bool external = std::any_of(splits.begin(), splits.end(),
      [](const auto& split) { return split.has_external_iceberg_read(); });
  const auto candidate = std::find_if(splits.begin(), splits.end(), isIcebergEqualityCandidate);
  if (candidate == splits.end() ||
      std::none_of(request.worker_local_storage_bindings().begin(), request.worker_local_storage_bindings().end(),
          [](const auto& binding) { return binding.has_qualified_iceberg_equality_read(); })) {
    if (external) throw std::invalid_argument("External Iceberg requires its original Worker-local read role");
    return nullptr;
  }
  const auto& grant = request.resource_grant();
  if (originalAdmissionDigest.size() != 32 || request.task_kind() != proto::TASK_KIND_READ ||
      request.has_worker_local_copy_input() || request.has_cdc_ingest() ||
      request.has_compaction_stage() || request.execution_options().has_write() ||
      request.operator_bindings_size() != 0 || grant.native_memory_bytes() <= 0 ||
      grant.object_store_read_bytes() <= 0) {
    throw std::invalid_argument("Exact Iceberg equality requires its original READ with its existing resource grant");
  }
  const auto& local = pangrova::resource::requireWorkerLocalStorage(request.worker_local_storage_bindings(),
      candidate->catalog(), request.security().tenant_id(),
      external ? candidate->opaque_location() : candidate->iceberg_exact_table_root());
  const auto& marker = local.qualified_iceberg_equality_read();
  const auto& registration = candidate->external_iceberg_read();
  if ((external && (!candidate->has_external_iceberg_read() || !local.has_oss() ||
                       registration.registration_sha256().size() != 32 ||
                       marker.external_registration_sha256() != registration.registration_sha256())) ||
      (!external && !marker.external_registration_sha256().empty())) {
    throw std::invalid_argument("Iceberg mixed task differs from its original external Worker-local registration");
  }
  const auto nativeBytes = static_cast<uint64_t>(grant.native_memory_bytes());
  if (!local.has_qualified_iceberg_equality_read() || local.has_s3() == local.has_oss() ||
      local.has_ordinary_oss_write_policy() || local.has_qualified_lance_oss_blob_read() ||
      local.has_qualified_lance_oss_blob_write() || local.has_qualified_lance_scalar_read() ||
      local.has_qualified_lance_official_index_read() || local.has_qualified_lance_realtime_history_read() ||
      local.has_qualified_lance_oss_selected_read() || local.has_qualified_paimon_oss_logical_read() ||
      marker.maximum_decoded_keys() == 0 || marker.maximum_encoded_key_bytes() == 0 ||
      marker.maximum_encoded_key_bytes() >= nativeBytes ||
      marker.maximum_decoded_keys() > (nativeBytes - marker.maximum_encoded_key_bytes()) / 64) {
    throw std::invalid_argument("Exact Iceberg equality read lacks its independent bounded Worker role");
  }
  dependentSplits = static_cast<size_t>(std::count_if(splits.begin(), splits.end(), isIcebergEqualityCandidate));
  if (marker.maximum_decoded_keys() < dependentSplits || marker.maximum_encoded_key_bytes() < dependentSplits) {
    throw std::invalid_argument("Iceberg equality original task lacks per-member decoder budget");
  }
  auto remaining = static_cast<uint64_t>(grant.object_store_read_bytes());
  uint64_t positionRows = marker.maximum_decoded_position_rows();
  const uint64_t equalityMemory = marker.maximum_encoded_key_bytes() + marker.maximum_decoded_keys() * 64;
  if (marker.has_maximum_decoded_position_rows() && (positionRows == 0 || positionRows > 16'384 ||
      positionRows > (nativeBytes - equalityMemory) / 16)) {
    throw std::invalid_argument("Retained Iceberg position deletes exceed the original Native decoder grant");
  }
  const auto charge = [&](uint64_t bytes) {
    if (bytes == 0 || bytes > remaining) {
      throw std::invalid_argument("Exact Iceberg source objects exceed the original I/O grant");
    }
    remaining -= bytes;
  };
  for (const auto& split : splits) {
    if (!split.has_iceberg_exact_table_root() || split.has_external_iceberg_read() != external ||
        (external && (!isIcebergEqualityCandidate(split) ||
                         split.external_iceberg_read().SerializeAsString() != registration.SerializeAsString())) ||
        split.iceberg_exact_table_root() != candidate->iceberg_exact_table_root() ||
        split.catalog().SerializeAsString() != candidate->catalog().SerializeAsString() ||
        split.source_id() != candidate->source_id() || split.source_snapshot() != candidate->source_snapshot() ||
        split.exact_source_revision().provider() != candidate->exact_source_revision().provider() ||
        split.exact_source_revision().scope_sha256() != candidate->exact_source_revision().scope_sha256()) {
      throw std::invalid_argument("Iceberg equality task differs from its original retained read scope");
    }
    charge(split.exact_source_revision().size_bytes());
    for (const auto& file : split.file_detail().iceberg().delete_files()) {
      if (file.has_position_dependency()) {
        if (file.record_count() < 0 || !marker.has_maximum_decoded_position_rows() ||
            static_cast<uint64_t>(file.record_count()) > positionRows) {
          throw std::invalid_argument("Retained Iceberg position deletes exceed the original task row budget");
        }
        positionRows -= static_cast<uint64_t>(file.record_count());
        charge(file.position_dependency().original_revision().size_bytes());
      } else {
        charge(file.equality_dependency().original_revision().size_bytes());
      }
    }
  }
  return &local;
}

// Worker-local only. Meta selected the source and the initial output head together.
// Keep this purpose distinct from ordinary reads, literal writes and exports.
bool qualifiedMaterializationRead(const proto::TaskRequest& request, std::string_view admission) {
  const auto& bindings = request.worker_local_storage_bindings();
  if (std::none_of(bindings.begin(), bindings.end(),
          [](const auto& binding) { return binding.has_qualified_materialization_read(); })) {
    return false;
  }
  const auto& attempt = request.attempt();
  const auto& grant = request.resource_grant();
  if (bindings.size() != 1 || admission.size() != 32 ||
      request.task_kind() != proto::TASK_KIND_WRITE || !request.execution_options().has_write() ||
      attempt.query_or_job_id().empty() || attempt.stage_id() != 0 || attempt.partition_id() != 0 ||
      request.has_worker_local_copy_input() || request.has_copy_source_staging_command_sha256() ||
      request.has_worker_local_generated_input_witness_read() || request.has_worker_local_retained_file() ||
      !request.exchange_inputs().empty() || !request.operator_bindings().empty() ||
      request.has_cdc_ingest() || request.has_compaction_stage() || !request.source_manifest_sha256().empty() ||
      grant.object_store_read_bytes() == 0 || grant.object_store_write_bytes() == 0) {
    throw std::invalid_argument("Materialization requires one original submitted read and write");
  }

  const auto& local = bindings.Get(0);
  const auto& marker = local.qualified_materialization_read();
  const auto& write = request.execution_options().write();
  const auto& output = write.output_binding().connector();
  const auto validDigest = [](const auto& bytes) {
    return bytes.size() == 32 && bytes.find_first_not_of('\0') != std::string::npos;
  };
  const bool empty = !marker.empty_source_declaration_sha256().empty();
  const bool nativeRoster = !marker.native_input_roster_sha256().empty();
  const bool intervalRoster = !marker.interval_input_roster_sha256().empty();
  if (empty ? (nativeRoster || intervalRoster || request.splits_size() != 0 || marker.source_snapshot_id() != 0 ||
                   !marker.source_scope_sha256().empty() || !validDigest(marker.empty_source_declaration_sha256()))
            : (intervalRoster ? (nativeRoster || marker.source_snapshot_id() != 0 || !marker.source_scope_sha256().empty() ||
                   request.splits_size() < 2 || request.splits_size() > 512 || !validDigest(marker.interval_input_roster_sha256()))
               : nativeRoster ? (request.splits_size() > 512 || !validDigest(marker.native_input_roster_sha256()) ||
                   (request.splits_size() == 0 && (marker.source_snapshot_id() <= 0 || !marker.source_scope_sha256().empty())))
                 : request.splits_size() != 1)) {
    throw std::invalid_argument("No-snapshot materialization evidence cannot confer a scan");
  }
  std::vector<const google::protobuf::FieldDescriptor*> fields;
  local.GetReflection()->ListFields(local, &fields);
  if (!local.GetReflection()->GetUnknownFields(local).empty() ||
      !marker.GetReflection()->GetUnknownFields(marker).empty() ||
      std::any_of(fields.begin(), fields.end(), [](const auto* field) {
        return field->number() > proto::ObjectStoreExecutionBinding::kS3FieldNumber &&
            field->number() != proto::ObjectStoreExecutionBinding::kQualifiedMaterializationReadFieldNumber;
      }) ||
      !local.has_s3() || local.tenant_id() != request.security().tenant_id() ||
      local.catalog().SerializeAsString() != output.catalog().SerializeAsString()) {
    throw std::invalid_argument("Materialization differs from its original local catalog");
  }
  if (nativeRoster) {
    std::string roster("PANGROVA-MATERIALIZATION-NATIVE-ROSTER-V17");
    roster.push_back('\0');
    auto append32=[&roster](uint32_t value){
      for(int shift=24;shift>=0;shift-=8) roster.push_back(static_cast<char>((value>>shift)&0xff));
    };
    append32(static_cast<uint32_t>(request.splits_size()));
    std::unordered_set<std::string> members;
    for(const auto& split:request.splits()){
      const auto bytes=split.SerializeAsString();
      append32(static_cast<uint32_t>(bytes.size()));
      roster.append(bytes);
      if(!members.emplace(split.opaque_location()).second) {
        throw std::invalid_argument("Native materialization contains a repeated original member");
      }
    }
    if(!constantTimeEqual(marker.native_input_roster_sha256(),sha256(roster.data(),roster.size()))) {
      throw std::invalid_argument("Native materialization lost its complete original task roster");
    }
  }
  int intervalTargetStart = 0;
  if (intervalRoster) {
    const auto& base = request.splits(0);
    const auto privatePrefix = output.catalog().catalog_name() + ".__pangrova_materializations.__pangrova_mat_";
    const auto privateSchema = output.catalog().catalog_name() + ".__pangrova_materializations.";
    if (base.source_id().rfind(privatePrefix, 0) != 0) {
      throw std::invalid_argument("Original interval lacks its private base generation");
    }
    while (intervalTargetStart < request.splits_size() &&
           request.splits(intervalTargetStart).source_id() == base.source_id()) ++intervalTargetStart;
    if (intervalTargetStart == 0 || intervalTargetStart == request.splits_size()) {
      throw std::invalid_argument("Original interval requires two physical source roles");
    }
    const auto& target = request.splits(intervalTargetStart);
    if (target.source_id().rfind(privateSchema, 0) == 0 ||
        target.iceberg_exact_table_root() == base.iceberg_exact_table_root()) {
      throw std::invalid_argument("Original interval target differs from its ordinary source role");
    }
    std::string roster("PANGROVA-MATERIALIZATION-INTERVAL-TASK-ROSTER-V17");
    roster.push_back('\0');
    auto append32 = [&roster](uint32_t value) {
      for (int shift = 24; shift >= 0; shift -= 8) roster.push_back(static_cast<char>((value >> shift) & 0xff));
    };
    std::unordered_set<std::string> members;
    std::unordered_set<std::string> ids;
    auto appendRole = [&](char role, int begin, int end) {
      const auto& first = request.splits(begin);
      roster.push_back(role);
      append32(static_cast<uint32_t>(end - begin));
      for (int i = begin; i < end; ++i) {
        const auto& split = request.splits(i);
        if (split.source_id() != first.source_id() || split.iceberg_exact_table_root() != first.iceberg_exact_table_root() ||
            split.file_detail().iceberg().snapshot_id() != first.file_detail().iceberg().snapshot_id() ||
            split.exact_source_revision().scope_sha256() != first.exact_source_revision().scope_sha256() ||
            !members.emplace(split.opaque_location()).second || !ids.emplace(split.split_id()).second) {
          throw std::invalid_argument("Original interval role lost an exact physical member");
        }
        const auto bytes = split.SerializeAsString();
        append32(static_cast<uint32_t>(bytes.size())); roster.append(bytes);
      }
    };
    appendRole(3, 0, intervalTargetStart);
    appendRole(1, intervalTargetStart, request.splits_size());
    if (!constantTimeEqual(marker.interval_input_roster_sha256(), sha256(roster.data(), roster.size()))) {
      throw std::invalid_argument("Original interval lost its exact role roster");
    }
  }
  for (int i = 0; i < request.splits_size(); ++i) {
    const auto& split = request.splits(i);
    const auto& first = request.splits(intervalRoster && i >= intervalTargetStart ? intervalTargetStart : 0);
    const auto& file = split.file_detail();
    const auto& revision = split.exact_source_revision();
    if (local.catalog().SerializeAsString() != split.catalog().SerializeAsString() ||
      split.source_id()!=first.source_id() || split.iceberg_exact_table_root()!=first.iceberg_exact_table_root() ||
      !split.has_iceberg_exact_table_root() || split.has_external_iceberg_read() ||
      revision.provider() != proto::ExactObjectRevisionRef::PROVIDER_S3 ||
      file.file_format() != proto::FILE_FORMAT_PARQUET || !file.index_eval_hints().empty() ||
      (!nativeRoster && !intervalRoster && !split.partition_values().empty()) || file.has_split_constraint() ||
      file.read_unit_case() != proto::FileSplitDetail::READ_UNIT_NOT_SET ||
      file.iceberg().read_mode() != proto::ICEBERG_READ_MODE_SNAPSHOT || !file.iceberg().delete_files().empty() ||
      (intervalRoster ? (file.iceberg().snapshot_id() <= 0 || !validDigest(revision.scope_sha256()) ||
            split.start_offset() != 0 || revision.size_bytes() <= 0 || split.length() != revision.size_bytes() ||
            first.file_detail().iceberg().snapshot_id() != file.iceberg().snapshot_id() ||
            first.exact_source_revision().scope_sha256() != revision.scope_sha256())
          : (marker.source_snapshot_id() <= 0 || marker.source_snapshot_id() != file.iceberg().snapshot_id() ||
            marker.source_scope_sha256().size() != 32 || marker.source_scope_sha256() != revision.scope_sha256()))) {
      throw std::invalid_argument("Materialization source differs from its original S3 member");
    }
  }

  const auto& query = attempt.query_or_job_id();
  const auto target = output.catalog().catalog_name() + ".__pangrova_materializations.__pangrova_mat_" +
      hex(sha256(query.data(), query.size())).substr(0, 32);
  const auto binding = write.output_binding().SerializeAsString();
  if (write.write_mode() != "INSERT" || write.target_table() != target ||
      write.file_format() != proto::FILE_FORMAT_PARQUET || !write.partition_spec().empty() ||
      output.catalog().connector_provider() != "iceberg" ||
      output.output_handle().type_url() != "pangrova.io/connector/iceberg/output-handle" ||
      output.output_handle().write_column_names().empty() ||
      !validDigest(marker.approval_sha256()) || !validDigest(marker.target_metadata_sha256()) ||
      !constantTimeEqual(marker.task_sha256(), std::string(admission)) ||
      !constantTimeEqual(marker.output_binding_sha256(), sha256(binding.data(), binding.size()))) {
    throw std::invalid_argument("Materialization differs from the admitted private sink");
  }
  return true;
}

// Local enrichment is valid only for the exact signed/network request. Prove
// that removing the two local fields yields that *same complete* request;
// stable row IDs, all fragments and the actual RLS/Mask plan stay in the seal.
void requireProtectedLanceTask(const proto::TaskRequest& request, std::string_view admission) {
  const auto hasPrivate = [](const auto& split) {
    const auto& p = split.file_detail().scan_partition();
    return pangrova::lance::hasSqlRead(p);
  };
  if (std::none_of(request.splits().begin(), request.splits().end(), hasPrivate)) return;
  if (admission.size() != 32 || request.task_kind() != proto::TASK_KIND_READ ||
      request.splits_size() > 256 || request.worker_local_storage_bindings_size() != 1 ||
      !request.attempt().has_worker_execution_identity() || request.attempt().stage_id() != 0 ||
      request.attempt().partition_id() != 0 || !request.execution_options().direct_result_output() ||
      request.execution_options().has_write() || request.has_worker_local_copy_input() ||
      request.has_worker_local_generated_input_witness_read() || request.has_worker_local_retained_file() ||
      request.has_compaction_stage() || request.has_cdc_ingest() || request.has_lance_oss_tensor_snapshot() ||
      request.exchange_inputs_size() != 0 || request.operator_bindings_size() != 0 ||
      request.resource_grant().object_store_read_bytes() == 0 || request.resource_grant().object_store_write_bytes() != 0 ||
      request.ByteSizeLong() > 16U * 1024 * 1024) throw std::invalid_argument("Invalid protected SQL task authority");
  const auto& first = request.splits(0);
  const auto& original = first.file_detail().scan_partition();
  const auto& local = resource::requireWorkerLocalStorage(request.worker_local_storage_bindings(),
      first.catalog(), request.security().tenant_id(), first.opaque_location());
  proto::ObjectStoreExecutionBinding plain;
  *plain.mutable_catalog() = first.catalog();
  *plain.mutable_s3() = local.s3();
  plain.set_tenant_id(request.security().tenant_id());
  plain.set_warehouse_uri(local.warehouse_uri());
  if (!local.has_s3() || plain.SerializeAsString() != local.SerializeAsString() ||
      !first.opaque_location().starts_with("s3://") || !first.opaque_location().ends_with("/" + first.data_object_id() + ".lance")) {
    throw std::invalid_argument("Protected SQL storage has a different provider, role, scope or source");
  }
  const auto& h = original.accepted_snapshot();
  const auto purpose = pangrova::lance::sqlReadPurpose(original);
  pangrova::lance::visitSqlRead(original,[&](const auto& proof) {
  const auto positive = [](const std::string& d) { return d.size() == 32 &&
      std::any_of(d.begin(), d.end(), [](char c){ return c != 0; }); };
  const auto& pin = pangrova::lance::sqlReadPin(original);
  const bool blobQuality = purpose == pangrova::lance::SqlReadPurpose::Quality && pin[4] == 5;
  if (
      !constantTimeEqual(proof.issued_task_sha256(), std::string(admission)) || !positive(proof.worker_evidence_sha256()) ||
      !positive(h.exact_revision_scope_sha256()) || h.exact_revision_scope_sha256() != proof.exact_revision_scope_sha256() ||
      h.catalog().SerializeAsString() != first.catalog().SerializeAsString() || h.tenant_id() != request.security().tenant_id() ||
      h.table_id() != first.data_object_id() || h.table_id() != proof.physical_id() || h.table_generation() == 0 ||
      h.table_generation() != proof.generation() || h.dataset_uri() != proof.dataset_uri() || h.dataset_uri() != first.opaque_location() ||
      h.version() == 0 || h.version() != proof.version() || std::to_string(h.version()) != first.source_snapshot() ||
      h.membership_id() != hex(pin.substr(61,32)) || h.manifest_sha256().digest() != pin.substr(93,32) ||
      h.manifest_sha256().SerializeAsString() != original.manifest_sha256().SerializeAsString() ||
      h.physical_schema_sha256().SerializeAsString() != original.physical_schema_sha256().SerializeAsString() ||
      !proof.has_original_manifest() || proof.original_manifest().relative_path() != h.manifest_relative_path() ||
      proof.original_manifest().content_sha256().SerializeAsString() != h.manifest_sha256().SerializeAsString() ||
      h.size_bytes() == 0 || h.size_bytes() != proof.original_manifest().revision().size_bytes() || h.size_bytes() > 8U*1024*1024 ||
      proof.original_data_size() < 1 || proof.original_data_size() > 256 || (purpose!=pangrova::lance::SqlReadPurpose::Protected ? proof.source_fields_size() != 0 : proof.source_fields_size() < 1 || proof.source_fields_size() > 256) ||
      proof.physical_projection_size() < 1 || proof.physical_projection_size() > 257 || proof.ByteSizeLong()>128U*1024 ||
      (static_cast<int>(h.closure_profile()) != ((pin[4] == 2 || blobQuality) ? 2 : 0))) {
    throw std::invalid_argument("Protected SQL original source differs from Worker physical evidence");
  }
  std::unordered_set<std::string> paths;
  auto member = [&](const auto& r, bool manifest) {
    if (!r.has_revision() || !paths.insert(r.relative_path()).second || !positive(r.content_sha256().digest()) ||
        r.content_sha256().algorithm() != proto::Checksum::ALGORITHM_SHA256 ||
        (!manifest && (!r.relative_path().starts_with("data/") || !r.relative_path().ends_with(".lance"))) ||
        r.revision().scope_sha256() != h.exact_revision_scope_sha256() ||
        r.revision().provider() != proto::ExactObjectRevisionRef::PROVIDER_S3) {
      throw std::invalid_argument("Protected SQL cannot read another object class or provider version");
    }
    (void)resource::requireRetainedExactObjectRoute(r.revision(), h.dataset_uri() + "/" + r.relative_path(),
        h.catalog(), h.dataset_uri(), resource::ExactObjectRouteProfile::ManagedSource, local, h.tenant_id());
  };
  member(proof.original_manifest(),true);
  for(const auto& r:proof.original_data()) member(r,false);
  proto::TaskRequest network=request;network.clear_worker_local_storage_bindings();
  const auto expectedHead = h.SerializeAsString(), expectedProof = proof.SerializeAsString();
  uint64_t previous=0;bool hasPrevious=false;
  for(auto& s:*network.mutable_splits()){
    const auto& f=s.file_detail().scan_partition();
    if(s.file_detail().file_format()!=proto::FILE_FORMAT_LANCE || !s.file_detail().has_scan_partition() ||
       !f.has_accepted_snapshot() || !pangrova::lance::hasSqlRead(f) || pangrova::lance::sqlReadPurpose(f) != purpose || f.has_external_lance() || f.has_exact_read_receipts() ||
       f.accepted_snapshot().SerializeAsString()!=expectedHead || pangrova::lance::visitSqlRead(f,[](const auto& v){return v.SerializeAsString();})!=expectedProof ||
       pangrova::lance::sqlReadPin(f)!=pin || s.source_id()!=first.source_id() || s.source_snapshot()!=first.source_snapshot() ||
       s.data_object_id()!=first.data_object_id() || s.opaque_location()!=first.opaque_location() || s.start_offset()!=0 || s.length()!=0 ||
       s.connector_id()!="lance" || s.catalog().SerializeAsString()!=first.catalog().SerializeAsString() ||
       f.manifest_sha256().SerializeAsString()!=original.manifest_sha256().SerializeAsString() ||
       f.physical_schema_sha256().SerializeAsString()!=original.physical_schema_sha256().SerializeAsString() ||
       (hasPrevious && f.partition_id()<=previous)) throw std::invalid_argument("Changed signed protected fragment roster");
    hasPrevious=true;previous=f.partition_id();
    auto* stripped=s.mutable_file_detail()->mutable_scan_partition();
    stripped->clear_accepted_snapshot();
    if(purpose==pangrova::lance::SqlReadPurpose::Quality)stripped->clear_lance_quality_read();
    else if(purpose==pangrova::lance::SqlReadPurpose::Ordinary)stripped->clear_ordinary_lance_scalar_read();
    else stripped->clear_protected_lance_scalar_read();
  }
  const auto size=network.ByteSizeLong();std::string bytes(size,'\0');
  {
    google::protobuf::io::ArrayOutputStream output(bytes.data(),static_cast<int>(size));
    google::protobuf::io::CodedOutputStream coded(&output);coded.SetSerializationDeterministic(true);
    if(!network.SerializeToCodedStream(&coded)||coded.HadError())throw std::invalid_argument("Invalid protected task canonical bytes");
  }
  if(!constantTimeEqual(sha256(bytes.data(),bytes.size()),std::string(admission)))throw std::invalid_argument("Original protected SQL seal changed");
  });
}

SplitConfig parseSplit(const proto::DataSplit& split, const proto::TaskRequest& request,
    std::string_view originalAdmissionDigest, bool paimonOssLogicalRead, bool icebergEqualityRead,
    bool managedOssParquetRead, bool materializationRead) {
  const bool protectedLance = split.file_detail().has_scan_partition() &&
      pangrova::lance::hasSqlRead(split.file_detail().scan_partition());
  // Fixed-PK MOR and MOW are logical READs, not retained physical export/compute qualification.
  if ((pangrova::split::hasPaimonExactMembers(split) || pangrova::split::hasPaimonExactDeletionVector(split)
          || pangrova::split::requiresPaimonExactMorReader(split)
          || (pangrova::split::isPaimonMow(split) && pangrova::split::requiresExactSourceReader(split)))
      && request.task_kind() != proto::TASK_KIND_READ) {
    throw std::runtime_error("Exact Paimon primary-key source requires the original logical READ task");
  }
  // The ordinary DWIO path opens current keys and caches by path. It cannot
  // honor an exact provider revision, even if the file length still matches.
  if (pangrova::split::requiresExactSourceReader(split) &&
      ((request.task_kind() != proto::TASK_KIND_READ && !materializationRead && !retainedExportStage(request) &&
        !(managedOssParquetRead && request.task_kind() == proto::TASK_KIND_BACKGROUND_BUILD)) ||
       !(split.has_iceberg_exact_table_root() || split.has_paimon_exact_table_root()) ||
       (split.exact_source_revision().provider() != proto::ExactObjectRevisionRef::PROVIDER_S3 &&
           !managedOssParquetRead && !split.has_external_paimon_read() &&
           !(paimonOssLogicalRead && isPaimonOssLogicalRead(split)) && !icebergEqualityRead))) {
    throw std::runtime_error("Exact source-file revision requires a qualified version-aware Native reader");
  }
  if (split.split_id().empty() || split.connector_id().empty() ||
      split.source_id().empty() || split.source_snapshot().empty() ||
      split.data_object_id().empty() ||
      split.opaque_location().empty()) {
    throw std::runtime_error(
        "DataSplit requires split, connector, source, snapshot, object and location identities");
  }
  if (!split.has_file_detail()) {
    throw std::runtime_error("DataSplit requires file_detail");
  }
  const auto& detail = split.file_detail();

  SplitConfig config;
  config.split_id = split.split_id();
  config.connector_id = split.connector_id();
  config.table_name = split.source_id();
  config.source_snapshot = split.source_snapshot();
  config.data_object_id = split.data_object_id();
  config.file_path = split.opaque_location();
  config.file_format = parseFileFormat(detail.file_format());
  if (config.file_format == split::FileFormatType::LANCE) {
    config.lance_read_unit = detail.SerializeAsString();
  }
  if (!detail.index_eval_hints().empty()) {
    const auto& hints = detail.index_eval_hints();
    config.index_hints = std::make_shared<const std::vector<proto::IndexEvalHintDetail>>(
        hints.begin(), hints.end());
  }
  if (detail.has_system_table()) {
    const bool directory = detail.system_table().kind() ==
        proto::SystemTableSplitDetail::PAIMON_BRANCHES;
    const bool icebergAvro = detail.system_table().kind() ==
            proto::SystemTableSplitDetail::ICEBERG_MANIFESTS ||
        detail.system_table().kind() == proto::SystemTableSplitDetail::ICEBERG_FILES ||
        detail.system_table().kind() == proto::SystemTableSplitDetail::ICEBERG_ENTRIES;
    const bool acceptedManifest = detail.system_table().kind() ==
        proto::SystemTableSplitDetail::PAIMON_ACCEPTED_FILES;
    const bool paimonFiles = acceptedManifest || detail.system_table().kind() ==
        proto::SystemTableSplitDetail::PAIMON_FILES;
    const bool avro = icebergAvro || paimonFiles;
    const bool files = detail.system_table().kind() ==
            proto::SystemTableSplitDetail::ICEBERG_FILES ||
        detail.system_table().kind() == proto::SystemTableSplitDetail::ICEBERG_ENTRIES;
    if ((directory && (config.file_format != split::FileFormatType::METADATA_DIRECTORY ||
            split.start_offset() != 0 || split.length() != 0)) ||
        (!directory && (config.file_format != (avro
                ? split::FileFormatType::METADATA_AVRO : split::FileFormatType::METADATA_JSON) ||
            split.start_offset() != 0 || split.length() == 0))) {
      throw std::runtime_error(
          "System table split requires a pinned source matching its read unit");
    }
    if (!directory && (!detail.system_table().branch_name().empty() ||
        detail.system_table().directory_mtime_ms() != 0 ||
        detail.system_table().directory_device() != 0 ||
        detail.system_table().directory_inode() != 0 ||
        detail.system_table().directory_zone_offset_seconds() != 0)) {
      throw std::runtime_error("Non-branch system table has directory identity");
    }
    if (!icebergAvro && (detail.system_table().iceberg_partition_specs_size() != 0 ||
        detail.system_table().iceberg_format_version() != 0 ||
        detail.system_table().iceberg_snapshot_sequence_number() != 0)) {
      throw std::runtime_error("Non-Iceberg manifests split has manifest identity");
    }
    if (!files && (!detail.system_table().iceberg_manifest_list_uri().empty() ||
        detail.system_table().iceberg_manifest_list_length() != 0 ||
        !detail.system_table().iceberg_manifest_list_sha256().empty() ||
        detail.system_table().iceberg_child_spec_id() != 0 ||
        detail.system_table().iceberg_child_content() != 0 ||
        detail.system_table().iceberg_readable_metric_fields_size() != 0)) {
      throw std::runtime_error("Non-Iceberg files split has child manifest identity");
    }
    if (!paimonFiles && detail.system_table().has_paimon_files()) {
      throw std::runtime_error("Non-Paimon files split has Paimon manifest context");
    }
    const bool acceptedSnapshot = detail.system_table().kind() ==
        proto::SystemTableSplitDetail::PAIMON_ACCEPTED_SNAPSHOT;
    if ((acceptedSnapshot || acceptedManifest) != detail.system_table().has_paimon_accepted_snapshot() ||
        acceptedManifest != detail.system_table().paimon_accepted_snapshot().has_manifest_revision()) {
      throw std::runtime_error("Paimon accepted metadata requires its distinct split kind");
    }
    switch (detail.system_table().kind()) {
      case proto::SystemTableSplitDetail::PAIMON_ACCEPTED_FILES:
      case proto::SystemTableSplitDetail::PAIMON_ACCEPTED_SNAPSHOT: {
        const auto& system = detail.system_table();
        const auto& accepted = system.paimon_accepted_snapshot();
        const auto& json = accepted.snapshot_json();
        const auto& fingerprint = accepted.publication_fingerprint();
        const auto& revision = accepted.publication_revision();
        const auto isLowerHex = [](char c) {
          return (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f');
        };
        if (request.task_kind() != proto::TASK_KIND_READ || originalAdmissionDigest.size() != 32 ||
            !split.has_catalog() || split.catalog().connector_provider() != "paimon" ||
            split.connector_id() != "paimon" ||
            (acceptedManifest ? (!split.source_id().ends_with("$files") && !split.source_id().ends_with("$partitions"))
                              : !split.source_id().ends_with("$snapshots")) ||
            !split.source_id().starts_with(split.catalog().catalog_name() + ".") ||
            accepted.tenant_id().empty() || request.security().tenant_id() != accepted.tenant_id() ||
            (!accepted.table_root().starts_with("s3://") && !accepted.table_root().starts_with("oss://")) ||
            system.snapshot_id() == 0 || !system.tag_name().empty() ||
            revision.size() != 36 || revision[8] != '-' || revision[13] != '-' ||
            revision[18] != '-' || revision[23] != '-' ||
            std::count(revision.begin(), revision.end(), '-') != 4 ||
            !std::all_of(revision.begin(), revision.end(), [&](char c) { return c == '-' || isLowerHex(c); }) ||
            fingerprint.size() != 64 || !std::all_of(fingerprint.begin(), fingerprint.end(), isLowerHex) ||
            split.source_snapshot() != "paimon-publication-v1:" + revision + ":" + fingerprint ||
            split.partition_values_size() != 0 || split.has_exact_source_revision() ||
            split.has_paimon_exact_table_root() || split.has_iceberg_exact_table_root() ||
            detail.has_paimon() || detail.has_iceberg() || detail.has_physical_file_scan() ||
            json.empty() || json.size() > 4 * 1024 * 1024 || system.object_sha256().size() != 32 ||
            (!acceptedManifest && (split.length() != json.size() ||
                system.object_sha256() != sha256(json.data(), json.size())))) {
          throw std::runtime_error("Accepted Paimon snapshot differs from its catalog task");
        }
        if (acceptedManifest) {
          const auto& context = system.paimon_files();
          const auto& receipt = context.snapshot();
          const auto snapshotDigest = sha256(json.data(), json.size());
          const bool partitions = split.source_id().ends_with("$partitions");
          if (!accepted.table_root().starts_with("s3://") || !system.has_paimon_files() ||
              receipt.uri() != "paimon-receipt:" + hex(snapshotDigest) || receipt.sha256() != snapshotDigest ||
              receipt.length() != json.size() || context.read_schema_id() != system.schema_id() ||
              !(context.schemas_size() == 1 || (!context.has_partition_index() && system.schema_id() == 1 &&
                  context.schemas_size() == 2 && context.schemas(1).schema_id() == 0 &&
                  !context.schemas(1).schema_json().empty())) ||
              context.schemas(0).schema_id() != system.schema_id() ||
              context.files_size() > 32768 || context.files().empty() != context.has_partition_index() ||
              (context.has_partition_index() && (!partitions ||
                  context.partition_index().snapshot_schema_id() != system.schema_id()))) {
            throw std::runtime_error("Accepted Paimon manifest lacks its original snapshot or schema");
          }
          const auto declaration = folly::parseJson(context.schemas(0).schema_json());
          if (context.schemas_size() == 2) {
            auto prior = folly::parseJson(context.schemas(1).schema_json());
            if (!prior.isObject() || !declaration.isObject() || prior.at("id") != 0 || declaration.at("id") != 1 ||
                !prior.at("fields").isArray() || prior.at("fields").empty() ||
                !declaration.at("fields").isArray() ||
                declaration.at("fields").size() != prior.at("fields").size() + 1 ||
                !prior.at("primaryKeys").isArray() || prior.at("primaryKeys").empty() ||
                !prior.at("partitionKeys").isArray() || !prior.at("partitionKeys").empty()) {
              throw std::runtime_error("Paimon schema addition lacks its original fixed key");
            }
            const auto& added = declaration.at("fields").at(prior.at("fields").size());
            prior["id"] = 1;
            prior["fields"].push_back(added);
            if (prior != declaration || added.at("type") != "BIGINT") {
              throw std::runtime_error("Paimon declaration changed more than the last nullable BIGINT");
            }
          }
          const auto* naming = declaration.isObject() ? declaration.get_ptr("partitionDefaultName") : nullptr;
          if (!declaration.isObject() || (naming != nullptr) != partitions || (naming && !naming->isString())) {
            throw std::runtime_error("Accepted Paimon manifest metadata relation differs");
          }
          for (const auto& file : context.files()) {
            if (!file.file_uri().starts_with(accepted.table_root() + "/") || file.identifier_sha256().size() != 32) {
              throw std::runtime_error("Accepted Paimon metadata names a foreign file");
            }
            (void)resource::requireExactObjectLocation(proto::ExactObjectRevisionRef::PROVIDER_S3, file.file_uri(), false);
          }
          config.system_table = split::SystemTableKind::PAIMON_FILES;
          config.system_table_snapshot_id = system.snapshot_id();
          config.system_table_object_sha256 = system.object_sha256();
          config.system_table_paimon_files_context = context.SerializeAsString();
          break;
        }
        const auto locator = "paimon-receipt:" + hex(system.object_sha256());
        if (split.data_object_id() != locator || split.opaque_location() != locator) {
          throw std::runtime_error("Accepted Paimon snapshot cannot name a storage path");
        }
        // Redeem the original Worker-local catalog scope, without opening the provider.
        (void)resource::requireWorkerLocalStorage(request.worker_local_storage_bindings(),
            split.catalog(), accepted.tenant_id(), accepted.table_root());
        config.system_table = split::SystemTableKind::PAIMON_ACCEPTED_SNAPSHOT;
        config.system_table_snapshot_id = system.snapshot_id();
        config.system_table_schema_id = system.schema_id();
        config.system_table_object_sha256 = system.object_sha256();
        config.system_table_paimon_accepted_fingerprint = fingerprint;
        config.system_table_paimon_accepted_json = json;
        break;
      }
      case proto::SystemTableSplitDetail::ICEBERG_SNAPSHOTS:
        if (split.connector_id() != "iceberg" ||
            split.source_snapshot() != split.opaque_location() ||
            split.data_object_id() != split.opaque_location() ||
            detail.system_table().snapshot_id() != 0 ||
            !split.source_id().ends_with("$snapshots")) {
          throw std::runtime_error("Iceberg snapshots split source_id kind mismatch");
        }
        config.system_table = split::SystemTableKind::ICEBERG_SNAPSHOTS;
        break;
      case proto::SystemTableSplitDetail::ICEBERG_REFS:
        if (split.connector_id() != "iceberg" ||
            split.source_snapshot() != split.opaque_location() ||
            split.data_object_id() != split.opaque_location() ||
            detail.system_table().snapshot_id() != 0 ||
            !split.source_id().ends_with("$refs")) {
          throw std::runtime_error("Iceberg refs split source_id kind mismatch");
        }
        config.system_table = split::SystemTableKind::ICEBERG_REFS;
        break;
      case proto::SystemTableSplitDetail::ICEBERG_HISTORY:
        if (split.connector_id() != "iceberg" ||
            split.source_snapshot() != split.opaque_location() ||
            split.data_object_id() != split.opaque_location() ||
            detail.system_table().snapshot_id() != 0 ||
            !split.source_id().ends_with("$history")) {
          throw std::runtime_error("Iceberg history split source_id kind mismatch");
        }
        config.system_table = split::SystemTableKind::ICEBERG_HISTORY;
        break;
      case proto::SystemTableSplitDetail::ICEBERG_MANIFESTS:
      {
        const auto& system = detail.system_table();
        if (split.connector_id() != "iceberg" ||
            !split.source_id().ends_with("$manifests") ||
            split.source_snapshot() != split.opaque_location() ||
            split.data_object_id() != split.opaque_location() ||
            split.partition_values_size() != 0 ||
            system.snapshot_id() == 0 ||
            system.snapshot_id() > static_cast<uint64_t>(std::numeric_limits<int64_t>::max()) ||
            system.iceberg_snapshot_sequence_number() >
                static_cast<uint64_t>(std::numeric_limits<int64_t>::max()) ||
            system.object_sha256().size() != 32 ||
            (system.iceberg_format_version() != 2 && system.iceberg_format_version() != 3) ||
            !system.tag_name().empty() || system.schema_id() != 0) {
          throw std::runtime_error("Iceberg manifests split identity or kind mismatch");
        }
        config.system_table = split::SystemTableKind::ICEBERG_MANIFESTS;
        config.system_table_snapshot_id = system.snapshot_id();
        config.system_table_object_sha256 = system.object_sha256();
        config.system_table_iceberg_format_version = system.iceberg_format_version();
        config.system_table_iceberg_snapshot_sequence_number =
            system.iceberg_snapshot_sequence_number();
        config.system_table_iceberg_partition_specs = parseManifestPartitionSpecs(system);
        break;
      }
      case proto::SystemTableSplitDetail::ICEBERG_FILES:
      case proto::SystemTableSplitDetail::ICEBERG_ENTRIES:
      {
        const auto& system = detail.system_table();
        if (split.connector_id() != "iceberg" ||
            !split.source_id().ends_with(system.kind() ==
                    proto::SystemTableSplitDetail::ICEBERG_ENTRIES
                    ? "$entries" : "$files") ||
            split.source_snapshot() != system.iceberg_manifest_list_uri() ||
            split.data_object_id() != split.opaque_location() ||
            split.partition_values_size() != 0 ||
            split.source_snapshot() == split.opaque_location() ||
            system.snapshot_id() == 0 ||
            system.snapshot_id() > static_cast<uint64_t>(std::numeric_limits<int64_t>::max()) ||
            system.iceberg_snapshot_sequence_number() >
                static_cast<uint64_t>(std::numeric_limits<int64_t>::max()) ||
            system.object_sha256().size() != 32 ||
            (system.iceberg_format_version() != 2 && system.iceberg_format_version() != 3) ||
            system.iceberg_manifest_list_uri().empty() ||
            system.iceberg_manifest_list_length() == 0 ||
            system.iceberg_manifest_list_sha256().size() != 32 ||
            system.iceberg_child_spec_id() < 0 ||
            (system.iceberg_child_content() != 0 && system.iceberg_child_content() != 1) ||
            system.iceberg_partition_specs_size() == 0 ||
            !system.tag_name().empty() || system.schema_id() != 0) {
          throw std::runtime_error("Iceberg files split identity or kind mismatch");
        }
        config.system_table = system.kind() ==
                proto::SystemTableSplitDetail::ICEBERG_ENTRIES
                ? split::SystemTableKind::ICEBERG_ENTRIES
                : split::SystemTableKind::ICEBERG_FILES;
        config.system_table_snapshot_id = system.snapshot_id();
        config.system_table_object_sha256 = system.object_sha256();
        config.system_table_iceberg_format_version = system.iceberg_format_version();
        config.system_table_iceberg_snapshot_sequence_number =
            system.iceberg_snapshot_sequence_number();
        config.system_table_iceberg_manifest_list_uri = system.iceberg_manifest_list_uri();
        config.system_table_iceberg_manifest_list_length =
            system.iceberg_manifest_list_length();
        config.system_table_iceberg_manifest_list_sha256 =
            system.iceberg_manifest_list_sha256();
        config.system_table_iceberg_child_spec_id = system.iceberg_child_spec_id();
        std::unordered_set<int32_t> metricIds;
        std::unordered_set<std::string> metricNames;
        for (const auto& field : system.iceberg_readable_metric_fields()) {
          if (field.source_field_id() <= 0 || field.name().empty() || field.iceberg_type().empty() ||
              !metricIds.insert(field.source_field_id()).second || !metricNames.insert(field.name()).second) {
            throw std::runtime_error("Invalid Iceberg readable metric source field");
          }
          config.system_table_iceberg_metric_fields.push_back(
              {field.source_field_id(), field.name(), field.iceberg_type()});
        }
        config.system_table_iceberg_child_content = system.iceberg_child_content();
        config.system_table_iceberg_partition_specs = parseManifestPartitionSpecs(system);
        if (std::none_of(config.system_table_iceberg_partition_specs.begin(),
                config.system_table_iceberg_partition_specs.end(), [&](const auto& spec) {
                  return spec.spec_id == system.iceberg_child_spec_id();
                })) {
          throw std::runtime_error("Iceberg child manifest partition spec is unbound");
        }
        break;
      }
      case proto::SystemTableSplitDetail::PAIMON_FILES:
      {
        const auto& system = detail.system_table();
        const auto& context = system.paimon_files();
        const bool partitions = split.source_id().ends_with("$partitions");
        if (split.connector_id() != "paimon" || (!partitions && !split.source_id().ends_with("$files")) ||
            split.data_object_id() != split.opaque_location() ||
            split.partition_values_size() != 0 || system.snapshot_id() == 0 ||
            system.snapshot_id() > static_cast<uint64_t>(std::numeric_limits<int64_t>::max()) ||
            system.object_sha256().size() != 32 || !system.tag_name().empty() || system.schema_id() != 0 ||
            !system.has_paimon_files() || context.files().empty() != context.has_partition_index() ||
            context.schemas().empty() ||
            context.snapshot().uri().empty() || context.snapshot().length() == 0 ||
            context.snapshot().length() > 64 * 1024 * 1024 || context.snapshot().sha256().size() != 32 ||
            split.source_snapshot() != context.snapshot().uri() ||
            split.source_snapshot() == split.opaque_location() || context.ByteSizeLong() > 64 * 1024 * 1024) {
          throw std::runtime_error("Paimon files split identity or kind mismatch");
        }
        if (context.has_partition_index()) {
          const auto& index = context.partition_index();
          const auto& manifest = index.manifest();
          const auto suffix = "/snapshot/snapshot-" + std::to_string(system.snapshot_id());
          const auto& snapshot = context.snapshot().uri();
          if (!partitions || !snapshot.ends_with(suffix) || snapshot.size() <= suffix.size() ||
              manifest.uri() != split.opaque_location() || manifest.length() != split.length() ||
              manifest.length() == 0 || manifest.length() > 64 * 1024 * 1024 ||
              manifest.sha256() != system.object_sha256() || index.entry_count() > 32768 ||
              index.range_count() > 32768 ||
              std::none_of(context.schemas().begin(), context.schemas().end(), [&](const auto& schema) {
                return schema.schema_id() == index.snapshot_schema_id();
              }) || !manifest.uri().starts_with(
                  snapshot.substr(0, snapshot.size() - suffix.size()) + "/manifest/index-manifest-")) {
            throw std::runtime_error("Invalid original Paimon partition index manifest");
          }
        }
        for (const auto& schema : context.schemas()) {
          const auto declaration = folly::parseJson(schema.schema_json());
          if (context.schemas_size() == 2) {
            auto prior = folly::parseJson(context.schemas(1).schema_json());
            if (!prior.isObject() || !declaration.isObject() || prior.at("id") != 0 || declaration.at("id") != 1 ||
                !prior.at("fields").isArray() || prior.at("fields").empty() ||
                !declaration.at("fields").isArray() ||
                declaration.at("fields").size() != prior.at("fields").size() + 1 ||
                !prior.at("primaryKeys").isArray() || prior.at("primaryKeys").empty() ||
                !prior.at("partitionKeys").isArray() || !prior.at("partitionKeys").empty()) {
              throw std::runtime_error("Paimon schema addition lacks its original fixed key");
            }
            const auto& added = declaration.at("fields").at(prior.at("fields").size());
            prior["id"] = 1;
            prior["fields"].push_back(added);
            if (prior != declaration || added.at("type") != "BIGINT") {
              throw std::runtime_error("Paimon declaration changed more than the last nullable BIGINT");
            }
          }
          const auto* naming = declaration.isObject() ? declaration.get_ptr("partitionDefaultName") : nullptr;
          if (!declaration.isObject() || (naming != nullptr) != partitions || (naming && !naming->isString())) {
            throw std::runtime_error("Paimon manifest projection differs from its selected metadata relation");
          }
        }
        config.system_table = split::SystemTableKind::PAIMON_FILES;
        config.system_table_snapshot_id = system.snapshot_id();
        config.system_table_object_sha256 = system.object_sha256();
        config.system_table_paimon_files_context = context.SerializeAsString();
        break;
      }
      case proto::SystemTableSplitDetail::PAIMON_SNAPSHOTS:
        if (split.connector_id() != "paimon" ||
            !split.source_id().ends_with("$snapshots") ||
            split.data_object_id() != split.opaque_location() ||
            detail.system_table().snapshot_id() == 0 ||
            !detail.system_table().tag_name().empty() ||
            detail.system_table().object_sha256().size() != 32) {
          throw std::runtime_error("Paimon snapshot split identity or kind mismatch");
        }
        config.system_table = split::SystemTableKind::PAIMON_SNAPSHOTS;
        config.system_table_snapshot_id = detail.system_table().snapshot_id();
        config.system_table_object_sha256 = detail.system_table().object_sha256();
        break;
      case proto::SystemTableSplitDetail::PAIMON_TAGS:
        if (split.connector_id() != "paimon" ||
            !split.source_id().ends_with("$tags") ||
            split.data_object_id() != split.opaque_location() ||
            detail.system_table().snapshot_id() != 0 ||
            detail.system_table().tag_name().empty() ||
            !split.opaque_location().ends_with(
                "/tag-" + detail.system_table().tag_name()) ||
            detail.system_table().object_sha256().size() != 32) {
          throw std::runtime_error("Paimon tag split identity or kind mismatch");
        }
        config.system_table = split::SystemTableKind::PAIMON_TAGS;
        config.system_table_tag_name = detail.system_table().tag_name();
        config.system_table_object_sha256 = detail.system_table().object_sha256();
        break;
      case proto::SystemTableSplitDetail::PAIMON_OPTIONS:
        if (split.connector_id() != "paimon" ||
            !split.source_id().ends_with("$options") ||
            split.data_object_id() != split.opaque_location() ||
            detail.system_table().snapshot_id() != 0 ||
            !detail.system_table().tag_name().empty() ||
            !split.opaque_location().ends_with(
                "/schema/schema-" +
                std::to_string(detail.system_table().schema_id())) ||
            detail.system_table().object_sha256().size() != 32) {
          throw std::runtime_error("Paimon options split identity or kind mismatch");
        }
        config.system_table = split::SystemTableKind::PAIMON_OPTIONS;
        config.system_table_schema_id = detail.system_table().schema_id();
        config.system_table_object_sha256 = detail.system_table().object_sha256();
        break;
      case proto::SystemTableSplitDetail::PAIMON_SCHEMAS:
        if (split.connector_id() != "paimon" ||
            !split.source_id().ends_with("$schemas") ||
            split.data_object_id() != split.opaque_location() ||
            detail.system_table().snapshot_id() != 0 ||
            !detail.system_table().tag_name().empty() ||
            !split.opaque_location().ends_with(
                "/schema/schema-" +
                std::to_string(detail.system_table().schema_id())) ||
            detail.system_table().object_sha256().size() != 32) {
          throw std::runtime_error("Paimon schemas split identity or kind mismatch");
        }
        config.system_table = split::SystemTableKind::PAIMON_SCHEMAS;
        config.system_table_schema_id = detail.system_table().schema_id();
        config.system_table_object_sha256 = detail.system_table().object_sha256();
        break;
      case proto::SystemTableSplitDetail::PAIMON_BRANCHES:
      {
        std::string directoryPath;
        try {
          directoryPath = split::decodePaimonLocalFileUri(split.opaque_location());
        } catch (const std::invalid_argument&) {
          throw std::runtime_error("Paimon branches split requires a local file URI");
        }
        if (split.connector_id() != "paimon" ||
            !split.source_id().ends_with("$branches") ||
            split.data_object_id() != split.opaque_location() ||
            detail.system_table().snapshot_id() != 0 ||
            detail.system_table().schema_id() != 0 ||
            !detail.system_table().tag_name().empty() ||
            !detail.system_table().object_sha256().empty() ||
            detail.system_table().branch_name().empty() ||
            detail.system_table().branch_name().find('/') != std::string::npos ||
            detail.system_table().branch_name() == "." ||
            detail.system_table().branch_name() == ".." ||
            detail.system_table().branch_name().find('\\') != std::string::npos ||
            detail.system_table().branch_name().find('\0') != std::string::npos ||
            !directoryPath.ends_with(
                "/branch/branch-" + detail.system_table().branch_name()) ||
            detail.system_table().directory_mtime_ms() < 0 ||
            detail.system_table().directory_inode() == 0 ||
            detail.system_table().directory_zone_offset_seconds() < -18 * 3600 ||
            detail.system_table().directory_zone_offset_seconds() > 18 * 3600 ||
            split.partition_values_size() != 0) {
          throw std::runtime_error("Paimon branches split identity or kind mismatch");
        }
        config.system_table = split::SystemTableKind::PAIMON_BRANCHES;
        config.system_table_branch_name = detail.system_table().branch_name();
        config.system_table_directory_mtime_ms = detail.system_table().directory_mtime_ms();
        config.system_table_directory_device = detail.system_table().directory_device();
        config.system_table_directory_inode = detail.system_table().directory_inode();
        config.system_table_directory_zone_offset_seconds =
            detail.system_table().directory_zone_offset_seconds();
        break;
      }
      default:
        throw std::runtime_error("Unsupported system table split kind");
    }
  } else if (config.file_format == split::FileFormatType::METADATA_JSON ||
      config.file_format == split::FileFormatType::METADATA_DIRECTORY ||
      config.file_format == split::FileFormatType::METADATA_AVRO) {
    throw std::runtime_error(
        "Metadata JSON split requires typed system table detail");
  }
  if (config.file_format == split::FileFormatType::LANCE) {
    if (!protectedLance && detail.has_scan_partition() && !pangrova::lance::closure_profile::legacy(detail.scan_partition())) {
      throw std::invalid_argument("Extent-pack partition requires a qualified original reader");
    }
    if (!split.has_catalog() || split.start_offset() != 0) {
      throw std::runtime_error("Lance DataSplit requires exact catalog and explicit read unit");
    }
    if (detail.has_physical_file_scan()) {
      const auto& file = detail.physical_file_scan();
      if (split.length() < 40 || file.row_start() > file.row_end() || file.row_end() > file.physical_rows()
          || file.physical_rows() > static_cast<uint64_t>(std::numeric_limits<int64_t>::max())) {
        throw std::runtime_error("Physical Lance file has invalid bytes or physical row bounds");
      }
      config.physical_lance_file = true;
    } else if (detail.has_lance_scalar_index()) {
      const auto& scalar = detail.lance_scalar_index();
      const auto& accepted = scalar.accepted_snapshot();
      if (!pangrova::lance::closure_profile::legacy(accepted) || !pangrova::lance::closure_profile::legacy(scalar.exact_read_receipts())) {
        throw std::invalid_argument("Extent-pack snapshot cannot describe a legacy scalar index");
      }
      if (originalAdmissionDigest.size() != 32 || request.task_kind() != proto::TASK_KIND_READ ||
          request.splits_size() != 1 || request.operator_bindings_size() != 0 ||
          request.exchange_inputs_size() != 0 || request.execution_options().has_write() ||
          request.has_worker_local_copy_input() || split.length() != 0 ||
          !scalar.has_accepted_snapshot() || !scalar.has_exact_read_receipts() ||
          !accepted.has_catalog() || accepted.catalog().SerializeAsString() != split.catalog().SerializeAsString() ||
          accepted.tenant_id() != request.security().tenant_id() ||
          accepted.dataset_uri() != split.opaque_location() || accepted.version() == 0 ||
          std::to_string(accepted.version()) != split.source_snapshot()) {
        throw std::runtime_error("Private scalar scan requires its independently qualified original task");
      }
      const auto& local = pangrova::resource::requireWorkerLocalStorage(request.worker_local_storage_bindings(),
          split.catalog(), request.security().tenant_id(), accepted.dataset_uri());
      const auto& marker = local.qualified_lance_scalar_read();
      const auto residualSize = scalar.residual_coverage_sha256().size();
      const auto contributors = scalar.contributor_uuids_size();
      if (contributors == 1 || contributors > 3 ||
          marker.exact_contributors() != (contributors == 0 ? 1u : static_cast<uint32_t>(contributors)) ||
          (contributors == 0 ? scalar.segment_uuid().size() != 16 : !scalar.segment_uuid().empty())) {
        throw std::runtime_error("Private scalar scan differs from its signed contributor count");
      }
      if (marker.exact_residual() ? residualSize != 32 || scalar.contributor_uuids_size() != 2
                                  : residualSize != 0) {
        throw std::runtime_error("Private scalar scan differs from its original residual coverage profile");
      }
      const auto wire = scalar.SerializeAsString();
      const auto scalarDigest = sha256(wire.data(), wire.size());
      const auto expected = accepted.table_id() + ":" + std::to_string(accepted.version()) + ":scalar:" + hex(scalarDigest);
      const bool oss = local.has_oss();
      if (local.has_s3() == oss || !local.has_qualified_lance_scalar_read() ||
          (!oss && (!marker.scope_sha256().empty() || !marker.kms_key_id().empty() ||
                    marker.server_side_encryption() != proto::OrdinaryOssWritePolicy::UNSPECIFIED)) ||
          !marker.GetReflection()->GetUnknownFields(marker).empty() || !marker.metadata_request_sha256().empty() ||
          !constantTimeEqual(marker.task_sha256(), std::string(originalAdmissionDigest)) ||
          !constantTimeEqual(marker.selection_sha256(), scalarDigest) || split.data_object_id() != expected) {
        throw std::runtime_error("Private scalar scan differs from its original admitted local qualification");
      }
      if (oss) {
        const auto& receipts = scalar.exact_read_receipts();
        if (!scalar.has_field_id() || scalar.field_id() < 0 || !scalar.has_equals_i64() ||
            contributors != 0 || residualSize != 0 || !receipts.has_manifest() ||
            receipts.objects().empty() || receipts.objects_size() >= 256 ||
            request.worker_local_storage_bindings_size() != 1 || request.has_worker_local_retained_file() ||
            request.has_compaction_stage() || request.has_cdc_ingest() || request.has_copy_source_staging_command_sha256() ||
            request.resource_grant().native_memory_bytes() <= 0 || request.resource_grant().object_store_read_bytes() <= 0) {
          throw std::invalid_argument("Original OSS BTree requires a bounded single-segment equality read");
        }
        const auto requireMember = [&](const auto& receipt) {
          (void)resource::requireQualifiedOssScalarReadRoute(accepted, receipt, local,
              request.security().tenant_id(), originalAdmissionDigest, false);
        };
        requireMember(receipts.manifest());
        for (const auto& receipt : receipts.objects()) requireMember(receipt);
        config.selected_oss_qualified = true;
      }
      config.selected_scalar_qualified = true;
    } else if (detail.has_lance_official_index()) {
      const auto& official = detail.lance_official_index();
      const auto& accepted = official.accepted_snapshot();
      if (!pangrova::lance::closure_profile::legacy(accepted) || !pangrova::lance::closure_profile::legacy(official.exact_read_receipts())) {
        throw std::invalid_argument("Extent-pack snapshot cannot describe a legacy official index");
      }
      if (originalAdmissionDigest.size() != 32 || request.task_kind() != proto::TASK_KIND_READ ||
          request.splits_size() != 1 || request.operator_bindings_size() != 0 ||
          request.exchange_inputs_size() != 0 || request.execution_options().has_write() ||
          request.has_worker_local_copy_input() || split.length() != 0 ||
          !official.has_accepted_snapshot() || !official.has_exact_read_receipts() ||
          !accepted.has_catalog() || accepted.catalog().SerializeAsString() != split.catalog().SerializeAsString() ||
          accepted.tenant_id() != request.security().tenant_id() ||
          accepted.dataset_uri() != split.opaque_location() || accepted.version() == 0 ||
          std::to_string(accepted.version()) != split.source_snapshot()) {
        throw std::runtime_error("Private official ranked scan requires its independently qualified original task");
      }
      const auto& local = pangrova::resource::requireWorkerLocalStorage(request.worker_local_storage_bindings(),
          split.catalog(), request.security().tenant_id(), accepted.dataset_uri());
      const auto& marker = local.qualified_lance_official_index_read();
      const auto wire = official.SerializeAsString();
      const auto officialDigest = sha256(wire.data(), wire.size());
      const auto expected = accepted.table_id() + ":" + std::to_string(accepted.version()) + ":official:" + hex(officialDigest);
      if (!local.has_s3() || local.has_oss() || !local.has_qualified_lance_official_index_read() ||
          !marker.GetReflection()->GetUnknownFields(marker).empty() ||
          !constantTimeEqual(marker.task_sha256(), std::string(originalAdmissionDigest)) ||
          !constantTimeEqual(marker.selection_sha256(), officialDigest) || split.data_object_id() != expected) {
        throw std::runtime_error("Private official ranked scan differs from its original admitted local qualification");
      }
      if (!official.has_field_id() || !official.has_spec() || !official.has_query() ||
          official.segment_uuid().size() != 16 || official.index_details_sha256().size() != 32 ||
          official.physical_rows() == 0 || official.physical_rows() > 4096) {
        throw std::runtime_error("Private official ranked scan lacks its exact typed SDK selection");
      }
      proto::LanceOfficialIndexReadIntent intent;
      intent.set_source_id(split.source_id());
      intent.set_field_id(official.field_id());
      intent.set_field_name(official.field_name());
      *intent.mutable_spec() = official.spec();
      *intent.mutable_query() = official.query();
      *intent.mutable_physical_projection() = official.exact_read_receipts().physical_projection();
      config.official_read_intent = intent.SerializeAsString();
      config.selected_official_index_qualified = true;
    } else if (detail.has_lance_realtime_history()) {
      const auto& events = detail.lance_realtime_history();
      const auto& stage = events.stage();
      const auto& accepted = stage.accepted_base();
      if (originalAdmissionDigest.size() != 32 || request.task_kind() != proto::TASK_KIND_READ ||
          request.splits_size() != 1 || request.operator_bindings_size() != 0 ||
          request.exchange_inputs_size() != 0 || request.execution_options().has_write() ||
          request.has_worker_local_copy_input() || split.length() != 0 ||
          !events.has_stage() || !stage.has_accepted_base() || !stage.has_staged_fragment() ||
          !events.has_manifest() || !events.has_physical_cohort_sha256() ||
          events.members_size() <= 0 || events.members_size() + 2 > 256 ||
          events.physical_projection_size() == 0 || stage.shard_id().size() != 16 ||
          stage.shard_version() == 0 || stage.writer_epoch() == 0 || stage.rows() == 0 ||
          stage.rows() > 10'000 || (accepted.version() != 2 && accepted.version() != 3) ||
          !accepted.has_catalog() ||
          accepted.catalog().SerializeAsString() != split.catalog().SerializeAsString() ||
          accepted.tenant_id() != request.security().tenant_id() ||
          accepted.dataset_uri() != split.opaque_location() ||
          std::to_string(accepted.version()) != split.source_snapshot()) {
        throw std::runtime_error("Private event history requires its independently held Dataset source");
      }
      const auto& local = pangrova::resource::requireWorkerLocalStorage(request.worker_local_storage_bindings(),
          split.catalog(), request.security().tenant_id(), accepted.dataset_uri());
      const auto& marker = local.qualified_lance_realtime_history_read();
      const auto wire = events.SerializeAsString();
      const auto selectionDigest = sha256(wire.data(), wire.size());
      const auto expected = accepted.table_id() + ":" + std::to_string(accepted.version()) +
          ":realtime-history:" + hex(selectionDigest);
      if (!local.has_s3() || local.has_oss() || !local.has_qualified_lance_realtime_history_read() ||
          !marker.GetReflection()->GetUnknownFields(marker).empty() ||
          !constantTimeEqual(marker.task_sha256(), std::string(originalAdmissionDigest)) ||
          !constantTimeEqual(marker.selection_sha256(), selectionDigest) ||
          marker.source_manifest_sha256().size() != 32 ||
          !constantTimeEqual(marker.source_manifest_sha256(), request.source_manifest_sha256()) ||
          split.data_object_id() != expected) {
        throw std::runtime_error("Private event history differs from its exact local Dataset read admission");
      }
      config.selected_realtime_history_qualified = true;
    } else if (!detail.has_scan_partition() || split.length() != 0
        || detail.scan_partition().manifest_sha256().algorithm() != proto::Checksum::ALGORITHM_SHA256
        || detail.scan_partition().manifest_sha256().digest().size() != 32
        || detail.scan_partition().physical_schema_sha256().algorithm() != proto::Checksum::ALGORITHM_SHA256
        || detail.scan_partition().physical_schema_sha256().digest().size() != 32) {
      throw std::runtime_error("Lance DataSplit requires exact catalog and manifest partition, not a byte range");
    }
    if (!protectedLance && detail.has_scan_partition() && !pangrova::lance::closure_profile::legacy(detail.scan_partition())) {
      const auto& partition = detail.scan_partition();
      const auto& accepted = partition.accepted_snapshot();
      const auto& receipts = partition.exact_read_receipts();
      if (!pangrova::lance::closure_profile::extentScalarPartition(partition, true) ||
          request.task_kind() != proto::TASK_KIND_READ || originalAdmissionDigest.size() != 32 ||
          request.operator_bindings_size() != 0 || request.execution_options().has_write() ||
          request.has_worker_local_copy_input() || request.has_cdc_ingest() || request.has_compaction_stage() ||
          request.has_lance_oss_tensor_snapshot() || request.resource_grant().object_store_read_bytes() == 0 ||
          request.resource_grant().object_store_write_bytes() != 0 || !receipts.manifest().has_revision() ||
          accepted.tenant_id() != request.security().tenant_id() || accepted.dataset_uri() != split.opaque_location() ||
          accepted.catalog().SerializeAsString() != split.catalog().SerializeAsString() ||
          split.source_snapshot() != std::to_string(accepted.version()) ||
          split.data_object_id() != accepted.table_id() + ":" + std::to_string(accepted.version()) + ":" +
              std::to_string(partition.partition_id())) {
        throw std::invalid_argument("Typed extent requires the original admitted ordinary scalar READ");
      }
      // Source storage remains the existing versioned S3/OSS local authority;
      // the Java Worker already checked the exact signed role digest. No
      // direct Native admission, mutation or index fallback is introduced.
      (void)pangrova::resource::requireWorkerLocalStorage(request.worker_local_storage_bindings(), split.catalog(),
          request.security().tenant_id(), accepted.dataset_uri());
    }
    if (detail.has_scan_partition() && detail.scan_partition().has_external_lance()) {
      config.selected_oss_qualified = true;
    }
    if (detail.has_scan_partition() && detail.scan_partition().has_accepted_snapshot()
        && detail.scan_partition().accepted_snapshot().dataset_uri().starts_with("oss://")) {
      const auto& partition = detail.scan_partition();
      const auto& accepted = partition.accepted_snapshot();
      if (!pangrova::lance::closure_profile::legacy(partition) &&
          !pangrova::lance::closure_profile::extentScalarPartition(partition, true)) {
        throw std::invalid_argument("Extent-pack partition requires a qualified original reader");
      }
      const auto& receipts = partition.exact_read_receipts();
      const bool stableTarget = std::find(receipts.physical_projection().begin(),
          receipts.physical_projection().end(), "$pangrova$stable_row_id") != receipts.physical_projection().end();
      if (stableTarget && (request.execution_options().direct_result_output()
          || (&split == &request.splits(0) &&
              !std::all_of(request.splits().begin(), request.splits().end(), [&](const auto& part) {
               const auto& other = part.file_detail().scan_partition();
               const auto& projection = other.exact_read_receipts().physical_projection();
               return other.accepted_snapshot().SerializeAsString() == accepted.SerializeAsString()
                   && std::find(projection.begin(), projection.end(), "$pangrova$stable_row_id") != projection.end();
             })))) {
        throw std::runtime_error("Original OSS mutation requires one protected scan of the same parent");
      }
      const bool tensor = request.has_lance_oss_tensor_snapshot();
      const bool typedScalar = pangrova::lance::closure_profile::extentScalarPartition(partition, true);
      if (tensor) {
        const auto& admission = request.lance_oss_tensor_snapshot();
        const auto& options = request.execution_options();
        if (stableTarget || request.splits_size() == 0 || request.splits_size() > 128 ||
            admission.dataset_manifest_sha256().size() != 32 || admission.tensor_acceptance_sha256().size() != 32 ||
            admission.selected_split_roster_sha256().size() != 32 || admission.dataset_pin_owner().empty() ||
            admission.read_lease_id().empty() || admission.read_lease_id() != request.attempt().query_or_job_id() ||
            admission.source_id() != split.source_id() ||
            !options.direct_result_output() || options.has_shuffle() || request.exchange_inputs_size() != 0 ||
            request.build_key_ordinals_size() != 0 || request.initial_runtime_filters_size() != 0 ||
            !request.source_manifest_sha256().empty()) {
          throw std::runtime_error("Original OSS tensor lacks its exact read-only stage scope");
        }

      }
      if (originalAdmissionDigest.size() != 32 || request.task_kind() != proto::TASK_KIND_READ
          || (!stableTarget && !tensor && !typedScalar && request.splits_size() != 1) || request.operator_bindings_size() != 0
          || request.has_worker_local_copy_input() || request.has_cdc_ingest() || request.has_compaction_stage()
          || request.execution_options().has_write() || request.resource_grant().object_store_read_bytes() == 0
          || request.resource_grant().object_store_write_bytes() != 0
          || !partition.has_exact_read_receipts() || !receipts.has_manifest()
          || !receipts.manifest().has_revision() || receipts.physical_projection_size() == 0
          || accepted.tenant_id() != request.security().tenant_id()
          || accepted.dataset_uri() != split.opaque_location()
          || split.source_snapshot() != std::to_string(accepted.version())
          || split.data_object_id() != accepted.table_id() + ":" + std::to_string(accepted.version()) + ":"
              + std::to_string(partition.partition_id())
          || accepted.catalog().SerializeAsString() != split.catalog().SerializeAsString()) {
        throw std::runtime_error("Original OSS Dataset read lacks its exact immutable task admission");
      }
      const auto& local = pangrova::resource::requireWorkerLocalStorage(request.worker_local_storage_bindings(),
          split.catalog(), request.security().tenant_id(), accepted.dataset_uri());
      const auto& marker = local.qualified_lance_oss_selected_read();
      if (marker.scope_sha256() != accepted.exact_revision_scope_sha256() ||
          (tensor ? marker.tensor_acceptance_sha256() != request.lance_oss_tensor_snapshot().tensor_acceptance_sha256()
                  : !marker.tensor_acceptance_sha256().empty())) {
        throw std::runtime_error("Original OSS Dataset scope differs from the admitted source");
      }
      config.selected_oss_tensor_qualified = tensor;
      (void)pangrova::resource::requireQualifiedOssSelectedReadRoute(receipts.manifest().revision(),
          accepted.dataset_uri() + "/" + receipts.manifest().relative_path(), accepted.catalog(),
          accepted.dataset_uri(), local, request.security().tenant_id(), originalAdmissionDigest, false);
      config.selected_oss_qualified = true;
    }
    uint64_t version = 0;
    const auto& snapshot = config.source_snapshot;
    const auto [end, error] = std::from_chars(
        snapshot.data(), snapshot.data() + snapshot.size(), version);
    if (error != std::errc{} ||
        end != snapshot.data() + snapshot.size() || version == 0) {
      throw std::runtime_error(
          "Lance DataSplit requires a non-zero decimal source_snapshot version");
    }
  }
  config.start_offset = checkedInt64(split.start_offset(), "start_offset");
  config.length = checkedInt64(split.length(), "length");
  if (config.file_format == split::FileFormatType::PARQUET) {
    if (config.length == 0 || config.start_offset > std::numeric_limits<int64_t>::max() - config.length) {
      throw std::runtime_error("Parquet split requires a positive, bounded byte range");
    }
  } else if (config.start_offset != 0) {
    throw std::runtime_error("A nonzero byte offset is supported only for Parquet");
  }

  for (const auto& partition : split.partition_values()) {
    if (partition.column_name().empty() ||
        !partition.value().has_string_value() ||
        !config.partition_values.emplace(
            partition.column_name(), partition.value().string_value()).second) {
      throw std::runtime_error(
          "DataSplit contains an invalid or duplicate string partition value");
    }
  }
  if (detail.has_schema_evolution() && detail.has_schema_descriptor_ref()) {
    throw std::runtime_error(
        "DataSplit must not carry both inline and referenced schema evolution");
  }
  if (detail.has_schema_evolution()) {
    parseSchemaEvolution(detail.schema_evolution(), config);
  } else if (detail.has_schema_descriptor_ref()) {
    const auto ref = detail.schema_descriptor_ref();
    if (ref >= static_cast<uint32_t>(request.schema_descriptors_size())) {
      throw std::runtime_error(
          "DataSplit schema_descriptor_ref is outside TaskRequest.schema_descriptors");
    }
    parseSchemaEvolution(request.schema_descriptors(static_cast<int>(ref)), config);
  }
  for (const auto& [column, subfields] : detail.required_subfields()) {
    if (column.empty() || subfields.paths().empty()) {
      throw std::runtime_error("FileSplitDetail required_subfields is invalid");
    }
    config.required_subfields.emplace(
        column,
        std::vector<std::string>(
            subfields.paths().begin(), subfields.paths().end()));
  }

  if (detail.has_iceberg()) {
    config.iceberg = parseIceberg(split, config, icebergEqualityRead && isIcebergEqualityCandidate(split));
  } else if (detail.has_paimon()) {
    config.paimon = parsePaimon(detail.paimon(), config);
    config.paimon->partition_values = config.partition_values;
    if (detail.physical_file_scan().has_deletion_vector()) {
      config.deletion_vector = std::make_shared<const proto::DeletionVectorReference>(
          detail.physical_file_scan().deletion_vector());
    }
  }
  return config;
}

ResourceLimitConfig parseResourceGrant(const proto::StageResourceGrant& grant) {
  if (grant.grant_id().empty() || grant.cpu_slots() == 0 || grant.native_memory_bytes() == 0 ||
      grant.GetReflection()->GetUnknownFields(grant).field_count() != 0) {
    throw std::invalid_argument("Canonical task requires a complete resource grant");
  }
  for (int ordinal = 0; ordinal < grant.GetDescriptor()->field_count(); ++ordinal) {
    const auto* field = grant.GetDescriptor()->field(ordinal);
    if (field->cpp_type() == google::protobuf::FieldDescriptor::CPPTYPE_UINT64) {
      checkedInt64(grant.GetReflection()->GetUInt64(grant, field), field->name().c_str());
    }
  }
  ResourceLimitConfig config;
  config.max_memory_bytes =
      checkedInt64(grant.native_memory_bytes(), "native_memory_bytes");
  config.max_shuffle_buffer_bytes =
      checkedInt64(grant.shuffle_buffer_bytes(), "shuffle_buffer_bytes");
  if (grant.cpu_slots() > static_cast<uint32_t>(
          std::numeric_limits<int32_t>::max())) {
    throw std::runtime_error("cpu_slots exceeds int32 range");
  }
  config.max_threads = static_cast<int32_t>(grant.cpu_slots());
  config.max_spill_bytes = checkedInt64(grant.spill_bytes(), "spill_bytes");
  config.max_candidate_rows =
      checkedInt64(grant.candidate_rows(), "candidate_rows");
  config.max_candidate_bytes =
      checkedInt64(grant.candidate_bytes(), "candidate_bytes");
  config.max_object_store_read_bytes = checkedInt64(
      grant.object_store_read_bytes(), "object_store_read_bytes");
  config.max_object_store_write_bytes = checkedInt64(
      grant.object_store_write_bytes(), "object_store_write_bytes");
  if (grant.provider_concurrency() > static_cast<uint32_t>(
          std::numeric_limits<int32_t>::max())) {
    throw std::runtime_error("provider_concurrency exceeds int32 range");
  }
  config.max_provider_concurrency =
      static_cast<int32_t>(grant.provider_concurrency());
  config.max_provider_items = checkedInt64(grant.provider_items(), "provider_items");
  config.max_provider_attempts = checkedInt64(grant.provider_attempts(), "provider_attempts");
  config.max_provider_request_bytes = checkedInt64(grant.provider_request_bytes(), "provider_request_bytes");
  config.max_provider_response_bytes = checkedInt64(grant.provider_response_bytes(), "provider_response_bytes");
  config.max_media_bytes = checkedInt64(grant.media_bytes(), "media_bytes");
  return config;
}

bool isSupportedNativeCapability(
    const proto::CapabilityRef& capability,
    proto::TaskKind task_kind) {
  if (isArtifactTask(task_kind)) {
    return pangrova::capability::isDiskAnnArtifactBuild(capability) ||
        pangrova::capability::isHnswArtifactBuild(capability) ||
        pangrova::capability::isIvfPqArtifactBuild(capability) ||
        pangrova::capability::isBm25ArtifactBuild(capability) ||
        pangrova::capability::isGeneratedValuesArtifactBuild(capability) ||
        pangrova::capability::isAnyTabularExport(capability) ||
        pangrova::capability::isAiEmbedding(capability);
  }
  return pangrova::capability::isExactTopKRetrieval(capability) ||
      pangrova::capability::isDiskAnnRetrieval(capability) ||
      pangrova::capability::isFilteredDiskAnnRetrieval(capability) ||
      pangrova::capability::isHnswRetrieval(capability) ||
      pangrova::capability::isIvfPqRetrieval(capability) ||
      pangrova::capability::isBm25Retrieval(capability) ||
      pangrova::capability::isRrfRetrievalMerge(capability) ||
      pangrova::capability::isLinearRetrievalMerge(capability) ||
      pangrova::capability::isCrossEncoderRerank(capability) ||
      pangrova::capability::isAiTextGeneration(capability) ||
      pangrova::capability::isAiMultimodalGeneration(capability) ||
      pangrova::capability::isAiEmbedding(capability) ||
      pangrova::capability::isAnyGeneratedValuesOverlay(capability);
}

void validateArtifact(
    const proto::ArtifactBinding& artifact,
    const proto::TaskRequest& request, bool generated_overlay) {
  validateArtifactProvenance(artifact);
  if (artifact.artifact_id().empty() || artifact.artifact_type().empty() ||
      artifact.generation().empty() || artifact.source_id().empty() ||
      artifact.source_snapshot().empty() ||
      artifact.artifact_created_at_epoch_ms() == 0 ||
      artifact.manifest_uri().empty() ||
      !artifact.has_manifest_checksum() ||
      artifact.manifest_checksum().algorithm() !=
          proto::Checksum::ALGORITHM_SHA256 ||
      artifact.manifest_checksum().digest().size() != 32 ||
      !artifact.has_format() || artifact.format().format_id().empty() ||
      artifact.format().major_version() == 0 ||
      artifact.format().schema_sha256().size() != 32 ||
      artifact.format().writer_build_id().empty() ||
      !artifact.has_binding_checksum() ||
      artifact.binding_checksum().algorithm() !=
          proto::Checksum::ALGORITHM_SHA256 ||
      artifact.binding_checksum().digest().size() != 32 ||
      artifact.split_objects().empty()) {
    throw std::runtime_error(
        "OperatorBinding contains an incomplete artifact identity");
  }
  auto unsigned_artifact = artifact;
  unsigned_artifact.clear_binding_checksum();
  const auto serialized = unsigned_artifact.SerializeAsString();
  const auto actual_binding_checksum = sha256(
      serialized.data(), serialized.size());
  if (!constantTimeEqual(
          artifact.binding_checksum().digest(), actual_binding_checksum)) {
    throw std::runtime_error("ArtifactBinding SHA-256 mismatch");
  }
  const bool published_index = !isArtifactTask(request.task_kind()) &&
      (artifact.artifact_type() == "TEXT_INDEX" || artifact.artifact_type() == "VECTOR_INDEX");
  if (published_index && !artifact.has_original_index_storage()) {
    throw std::runtime_error("Published index read lacks its original exact storage; rebuild the index");
  }
  if (artifact.has_original_index_storage() && !published_index) {
    throw std::runtime_error("Original index storage is only for published index reads");
  }
  std::unordered_set<std::string> object_ids;
  std::unordered_set<std::string> source_ordinals;
  std::unordered_set<std::string> artifact_sources;
  std::unordered_set<std::string> work_units;
  for (const auto& object : artifact.split_objects()) {
    if (object.object_id().empty() || object.opaque_uri().empty() ||
        object.object_role().empty() || object.source_object_id().empty() ||
        object.size_bytes() == 0 ||
        (object.row_count() == 0 &&
         artifact.empty_partition_policy() ==
             proto::ARTIFACT_EMPTY_PARTITION_POLICY_FORBID) ||
        !object.has_checksum() ||
        object.checksum().algorithm() != proto::Checksum::ALGORITHM_SHA256 ||
        object.checksum().digest().size() != 32 ||
        object.scope() == proto::ARTIFACT_OBJECT_SCOPE_UNSPECIFIED ||
        !object_ids.emplace(object.object_id()).second ||
        !source_ordinals.emplace(
            std::to_string(object.scope()) + std::string(1, '\0') +
            object.source_object_id() + std::string(1, '\0') +
            std::to_string(object.ordinal())).second) {
      throw std::runtime_error(
          "OperatorBinding contains an invalid artifact object");
    }
    if (artifact.has_original_index_storage()) {
      if (!object.has_exact_revision()) {
        throw std::runtime_error("Published index member lacks its exact version");
      }
      pangrova::resource::requireQualifiedArtifactRevision(artifact.original_index_storage(), object);
    }
    if (object.scope() == proto::ARTIFACT_OBJECT_SCOPE_SOURCE_OBJECT) {
      artifact_sources.emplace(object.source_object_id());
    } else if (object.scope() == proto::ARTIFACT_OBJECT_SCOPE_WORK_UNIT) {
      work_units.emplace(object.source_object_id());
    } else if (object.source_object_id() != artifact.generation()) {
      throw std::runtime_error(
          "Generation artifact object has a mismatched scope identity");
    }
  }
  std::unordered_set<std::string> split_sources;
  for (const auto& split : request.splits()) {
    if (generated_overlay && split.source_id() != artifact.source_id()) continue;
    if (split.source_id() != artifact.source_id() ||
        split.source_snapshot() != artifact.source_snapshot()) {
      throw std::runtime_error(
          "ArtifactBinding source identity differs from a task split");
    }
    split_sources.emplace(split.data_object_id());
  }
  if (isArtifactTask(request.task_kind()) && !generated_overlay) {
    if (!split_sources.empty() || !artifact_sources.empty() || work_units.empty()) {
      throw std::runtime_error(
          "Artifact reduction input must contain only work-unit objects");
    }
  } else if (split_sources.empty() || split_sources != artifact_sources ||
             !work_units.empty()) {
      throw std::runtime_error(
          "ArtifactBinding object coverage differs from task splits");
  }
  std::unordered_set<std::string> property_names;
  for (const auto& property : artifact.properties()) {
    if (property.name().empty() || !property.has_value() ||
        !property_names.emplace(property.name()).second) {
      throw std::runtime_error(
          "OperatorBinding contains invalid artifact properties");
    }
  }
}

// The ordinary dependency checksum validation has already proved canonical
// order and uniqueness. Ordered exports pin the complete input vector and one
// independent physical schema, not merely the job's primary source.
std::unordered_map<std::string, std::string> requireOrderedTabularSources(
    const proto::ArtifactWriteBinding& output) {
  constexpr int kMaxOrderedTabularSources = 16;
  const bool typed = output.tabular_output_logical_types_size() != 0;
  const int sources = output.dependencies_size() - (typed ? 2 : 1);
  if (sources < 1 || sources > kMaxOrderedTabularSources) {
    throw std::runtime_error("Frozen tabular output requires a bounded exact source vector");
  }
  const auto serialized = output.tabular_output_schema().SerializeAsString();
  const auto digest = hex(sha256(serialized.data(), serialized.size()));
  if (typed) {
    const auto logical = pangrova::capability::tabularVectorSchemaCommitment(
        output.tabular_output_schema(), output.tabular_output_logical_types());
    const auto& dependency = output.dependencies(sources);
    if (dependency.kind() != "TABULAR_OUTPUT_LOGICAL_TYPES" ||
        dependency.id() != "vector-ordinals-v1" || dependency.version() != hex(logical)) {
      throw std::runtime_error("Frozen tabular VECTOR does not match its exact logical dependency");
    }
  }
  const auto& schema = output.dependencies(sources + (typed ? 1 : 0));
  if (schema.kind() != "TABULAR_OUTPUT_SCHEMA" ||
      schema.id() != "named-struct-v1" || schema.version() != digest) {
    throw std::runtime_error("Frozen tabular output schema is not bound to exact dependency provenance");
  }
  std::unordered_map<std::string, std::string> result;
  for (int index = 0; index < sources; ++index) {
    const auto& dependency = output.dependencies(index);
    if (dependency.kind() != "SOURCE_SNAPSHOT" ||
        !result.emplace(dependency.id(), dependency.version()).second) {
      throw std::runtime_error("Frozen tabular output source vector differs from exact dependency provenance");
    }
  }
  const auto primary = result.find(output.source_id());
  if (primary == result.end() || primary->second != output.source_snapshot()) {
    throw std::runtime_error("Frozen tabular output primary source differs from the committed source vector");
  }
  return result;
}

bool isNativeIndexOutput(const proto::ArtifactWriteBinding& output) {
  return output.artifact_type() == "TEXT_INDEX" || output.artifact_type() == "VECTOR_INDEX";
}

bool isNativeIndexBuild(const proto::ArtifactWriteBinding& output, const proto::TaskRequest& request) {
  return request.task_kind() == proto::TASK_KIND_BACKGROUND_BUILD && isNativeIndexOutput(output);
}

bool isVersionedGeneratedOutput(const proto::ArtifactWriteBinding& output) {
  return output.artifact_type() == "GENERATED_COLUMN_VALUES" && output.has_storage_authority();
}

void validateArtifactWrite(
    const proto::ArtifactWriteBinding& output,
    const proto::ExecutionPolicy& policy,
    const proto::TaskAttemptId& attempt,
    const proto::TaskRequest& request) {
  if (isNativeIndexOutput(output) && !isNativeIndexBuild(output, request)) {
    throw std::runtime_error("Native index output requires the original background BUILD task");
  }
  if (output.artifact_type() == "GENERATED_COLUMN_VALUES" && !output.has_storage_authority()) {
    const auto& location = output.staging_uri();
    if (location.starts_with("file:")) {
      (void)pangrova::split::decodeLocalFileUri(location);
    } else if (!location.starts_with("/") || location.starts_with("//")) {
      throw std::runtime_error("Remote generated output requires independently qualified versioned storage");
    }
  }
  validateArtifactProvenance(output);
  if (output.artifact_id().empty() || output.artifact_type().empty() ||
      output.generation().empty() || output.source_id().empty() ||
      output.source_snapshot().empty() ||
      output.staging_uri().empty() || !output.has_format() ||
      output.format().format_id().empty() ||
      output.format().major_version() == 0 ||
      output.format().schema_sha256().size() != 32 ||
      output.publication_fencing_token() == 0 ||
      output.publication_fencing_token() != attempt.fencing_token() ||
      output.work_unit_id().empty() ||
      output.idempotency_key().empty() ||
      output.idempotency_key() != policy.idempotency_key() ||
      output.work_kind() == proto::ARTIFACT_WORK_KIND_UNSPECIFIED ||
      output.execution_kind() != artifactExecutionKind(request.task_kind())) {
    throw std::runtime_error(
        "OperatorBinding output artifact identity, format or fencing is incomplete");
  }
  if (output.tabular_output_cohort() != proto::TABULAR_OUTPUT_COHORT_UNSPECIFIED &&
      (output.tabular_output_cohort() != proto::TABULAR_OUTPUT_COHORT_ORDERED_CHUNKS_V1 ||
       output.artifact_type() != "TABULAR_EXPORT" ||
       output.work_kind() != proto::ARTIFACT_WORK_KIND_RELATIONAL_PARTITION ||
       output.execution_kind() != proto::ARTIFACT_EXECUTION_KIND_EXPORT ||
       !output.has_storage_authority() || !output.encryption_key_ref().empty())) {
    throw std::runtime_error("Invalid ordered tabular output cohort admission");
  }
  if (output.has_storage_authority() &&
      resource::isQualifiedOssArtifact(output.storage_authority()) &&
      output.tabular_output_cohort() != proto::TABULAR_OUTPUT_COHORT_ORDERED_CHUNKS_V1 &&
      !isNativeIndexBuild(output, request) && !isVersionedGeneratedOutput(output)) {
    throw std::runtime_error("Qualified OSS artifact output requires its original qualified output cohort");
  }
  if (output.has_verified_multipart()) {
    const auto& authority = output.storage_authority();
    const auto& transfer = output.verified_multipart();
    const bool s3 = authority.require_s3_version();
    const auto& owner = transfer.expected_bucket_owner();
    const bool validOwner = s3 ? (owner.size() == 12 && owner.find_first_not_of("0123456789") == std::string::npos)
                               : (resource::isQualifiedOssArtifact(authority) && owner.empty());
    const bool encrypted = transfer.encryption() == "AES256" ? transfer.kms_key_id().empty()
        : (transfer.encryption() == (s3 ? "aws:kms" : "KMS") && !transfer.kms_key_id().empty());
    if (output.tabular_output_cohort() != proto::TABULAR_OUTPUT_COHORT_ORDERED_CHUNKS_V1 ||
        authority.root_uri() != output.staging_uri() || authority.exact_revision_scope_sha256().size() != 32 ||
        !attempt.has_worker_execution_identity() || !validOwner || !encrypted ||
        request.resource_grant().object_store_read_bytes() == 0 ||
        request.resource_grant().object_store_write_bytes() == 0) {
      throw std::runtime_error("Invalid original verified multipart task policy");
    }
  }
  if (output.has_tabular_output_schema() !=
      (output.tabular_output_cohort() == proto::TABULAR_OUTPUT_COHORT_ORDERED_CHUNKS_V1)) {
    throw std::runtime_error("Ordered tabular export requires its exact frozen output schema");
  }
  std::unordered_map<std::string, std::string> tabular_sources;
  if (output.has_tabular_output_schema()) {
    tabular_sources = requireOrderedTabularSources(output);
  }
  std::unordered_set<std::string> expected_source_ids;
  const bool source_map = output.work_kind() ==
      proto::ARTIFACT_WORK_KIND_SOURCE_MAP;
  const bool relational_partition = output.work_kind() ==
      proto::ARTIFACT_WORK_KIND_RELATIONAL_PARTITION;
  for (const auto& source_id : output.expected_source_object_ids()) {
    if (source_id.empty() || !expected_source_ids.emplace(source_id).second) {
      throw std::runtime_error(
          "OperatorBinding output artifact source objects are invalid");
    }
  }
  std::unordered_set<std::string> split_source_ids;
  for (const auto& split : request.splits()) {
    if (split.data_object_id().empty() ||
        (source_map && !split_source_ids.emplace(split.data_object_id()).second)) {
      throw std::runtime_error(
          "Background artifact splits require unique data_object_id values");
    }
    if (source_map && (split.source_id() != output.source_id() ||
        split.source_snapshot() != output.source_snapshot())) {
      throw std::runtime_error(
          "Output artifact source identity differs from a fenced task split");
    }
    if (output.has_tabular_output_schema()) {
      const auto source = tabular_sources.find(split.source_id());
      if (source == tabular_sources.end() || source->second != split.source_snapshot()) {
        throw std::runtime_error(
            "Ordered tabular output split differs from its committed source vector");
      }
    }
  }
  const bool reduce = output.work_kind() ==
      proto::ARTIFACT_WORK_KIND_DEPENDENCY_REDUCE;
  const bool finalize = output.work_kind() ==
      proto::ARTIFACT_WORK_KIND_GENERATION_FINALIZE;
  if ((source_map && (expected_source_ids.empty() ||
                      expected_source_ids != split_source_ids ||
                      !output.output_scope_id().empty())) ||
      ((reduce || finalize) && (!expected_source_ids.empty() ||
                               request.splits_size() != 0 ||
                               output.output_scope_id().empty())) ||
      (reduce && output.output_scope_id() != output.work_unit_id()) ||
      (finalize && output.output_scope_id() != output.generation()) ||
      (relational_partition && (!expected_source_ids.empty() ||
                               output.output_scope_id() != output.work_unit_id() ||
                               output.has_row_locator() || output.artifact_type() != "TABULAR_EXPORT")) ||
      (output.artifact_type() == "TABULAR_EXPORT" && !relational_partition) ||
      (!source_map && !reduce && !finalize && !relational_partition)) {
    throw std::runtime_error(
        "Output artifact work kind differs from its fenced inputs");
  }
  std::unordered_set<std::string> property_names;
  for (const auto& property : output.properties()) {
    if (property.name().empty() || !property.has_value() ||
        !property_names.emplace(property.name()).second) {
      throw std::runtime_error(
          "OperatorBinding output artifact properties are invalid");
    }
  }
}

std::string requireNativeIndexRead(const proto::TaskRequest& request, const proto::OperatorBinding& binding,
    const proto::ArtifactStorageAuthority& authority, std::string_view originalAdmissionDigest) {
  const auto read_budget = binding.resources().object_store_read_bytes();
  const auto kind = request.task_kind();
  if ((kind != proto::TASK_KIND_READ && kind != proto::TASK_KIND_SHUFFLE_READ &&
       kind != proto::TASK_KIND_SHUFFLE_WRITE) || request.execution_options().has_write() ||
      binding.has_model() || binding.has_output_artifact() || binding.resources().object_store_write_bytes() != 0 ||
      read_budget == 0 || read_budget > request.resource_grant().object_store_read_bytes() ||
      originalAdmissionDigest.size() != 32 ||
      std::any_of(request.splits().begin(), request.splits().end(), [&](const auto& split) {
        return split.has_catalog() && split.catalog().SerializeAsString() == authority.catalog().SerializeAsString();
      })) {
    throw std::invalid_argument("Published index read requires its independent read-only task scope");
  }
  const auto provider = pangrova::resource::qualifiedArtifactProvider(authority);
  const auto& local = pangrova::resource::requireWorkerLocalStorage(request.worker_local_storage_bindings(),
      authority.catalog(), request.security().tenant_id(), authority.root_uri());
  if (local.has_s3() != (provider == proto::ExactObjectRevisionRef::PROVIDER_S3) ||
      local.has_oss() != (provider == proto::ExactObjectRevisionRef::PROVIDER_OSS) ||
      (!local.has_s3() && !local.has_oss()) || local.has_ordinary_oss_write_policy() ||
      local.qualified_generated_values_reads_size() != 0 || local.has_qualified_generated_value_output() || local.has_qualified_native_index_output() || local.has_qualified_lance_oss_blob_read() ||
      local.has_qualified_lance_oss_blob_write() || local.has_qualified_lance_oss_selected_read() ||
      local.has_qualified_lance_scalar_read() || local.has_qualified_lance_official_index_read() ||
      local.has_qualified_lance_realtime_history_read() || local.has_qualified_paimon_oss_logical_read() ||
      local.has_qualified_iceberg_equality_read()) {
    throw std::invalid_argument("Native index read cannot use an unrelated Worker-local role");
  }
  const proto::QualifiedNativeIndexRead* admitted = nullptr;
  for (const auto& candidate : local.qualified_native_index_reads()) {
    if (candidate.plan_node_id() != binding.plan_node_id()) continue;
    if (admitted || !candidate.GetReflection()->GetUnknownFields(candidate).empty() ||
        !constantTimeEqual(candidate.task_sha256(), std::string(originalAdmissionDigest)) ||
        !constantTimeEqual(candidate.scope_sha256(), authority.exact_revision_scope_sha256()) ||
        candidate.object_store_read_bytes() != read_budget) {
      throw std::invalid_argument("Native index read marker differs from its original task and scope");
    }
    admitted = &candidate;
  }
  if (!admitted) {
    throw std::invalid_argument("Published index read has no independently admitted Worker-local owner");
  }
  return local.SerializeAsString();
}

std::string requireGeneratedValuesRead(const proto::TaskRequest& request, const proto::OperatorBinding& binding,
    const proto::ArtifactBinding& artifact, std::string_view originalAdmissionDigest) {
  const auto& authority = artifact.original_generated_values_storage();
  const auto budget = binding.resources().object_store_read_bytes();
  const auto kind = request.task_kind();
  if ((kind != proto::TASK_KIND_READ && kind != proto::TASK_KIND_SHUFFLE_READ &&
       kind != proto::TASK_KIND_SHUFFLE_WRITE && kind != proto::TASK_KIND_BACKGROUND_BUILD &&
       kind != proto::TASK_KIND_BACKGROUND_EXPORT) || request.execution_options().has_write() ||
      binding.has_model() || binding.has_output_artifact() || binding.artifacts_size() != 1 ||
      binding.resources().object_store_write_bytes() != 0 || budget == 0 ||
      budget > request.resource_grant().object_store_read_bytes() || artifact.has_original_index_storage() ||
      artifact.artifact_type() != "GENERATED_COLUMN_VALUES" || artifact.format().SerializeAsString() !=
          pangrova::capability::generatedValuesArtifactFormat().SerializeAsString() ||
      artifact.row_locator().SerializeAsString() != pangrova::capability::physicalRowLocatorContract().SerializeAsString() ||
      !pangrova::capability::isAnyGeneratedValuesOverlay(binding.capability()) || originalAdmissionDigest.size() != 32 ||
      std::any_of(request.splits().begin(), request.splits().end(), [&](const auto& split) {
        return split.has_catalog() && split.catalog().SerializeAsString() == authority.catalog().SerializeAsString();
      })) {
    throw std::invalid_argument("Generated values read requires its independent ordinary overlay scope");
  }
  const auto provider = pangrova::resource::qualifiedArtifactProvider(authority);
  const auto& local = pangrova::resource::requireWorkerLocalStorage(request.worker_local_storage_bindings(),
      authority.catalog(), request.security().tenant_id(), authority.root_uri());
  auto unqualified = local;
  unqualified.clear_qualified_generated_values_reads();
  proto::ObjectStoreExecutionBinding plain;
  *plain.mutable_catalog() = local.catalog();
  plain.set_warehouse_uri(local.warehouse_uri());
  plain.set_tenant_id(local.tenant_id());
  if (local.has_s3()) *plain.mutable_s3() = local.s3();
  if (local.has_oss()) *plain.mutable_oss() = local.oss();
  if ((provider != proto::ExactObjectRevisionRef::PROVIDER_S3 && provider != proto::ExactObjectRevisionRef::PROVIDER_OSS) ||
      local.has_s3() != (provider == proto::ExactObjectRevisionRef::PROVIDER_S3) ||
      local.has_oss() != (provider == proto::ExactObjectRevisionRef::PROVIDER_OSS) ||
      plain.SerializeAsString() != unqualified.SerializeAsString()) {
    throw std::invalid_argument("Generated values read cannot borrow an unrelated Worker-local role");
  }
  const proto::QualifiedGeneratedValuesRead* marker = nullptr;
  for (const auto& candidate : local.qualified_generated_values_reads()) {
    if (candidate.plan_node_id() != binding.plan_node_id()) continue;
    if (marker || !candidate.GetReflection()->GetUnknownFields(candidate).empty() ||
        !constantTimeEqual(candidate.task_sha256(), std::string(originalAdmissionDigest)) ||
        !constantTimeEqual(candidate.scope_sha256(), authority.exact_revision_scope_sha256()) ||
        candidate.exact_object_read_bytes() != budget) {
      throw std::invalid_argument("Generated values read marker differs from its original task and scope");
    }
    marker = &candidate;
  }
  if (!marker) throw std::invalid_argument("Generated values read needs its independently admitted Worker role");
  std::unordered_map<std::string, std::pair<const proto::ArtifactObject*, const proto::ArtifactObject*>> pairs;
  uint64_t total_bytes = 0;
  for (const auto& object : artifact.split_objects()) {
    if (!object.has_exact_revision()) {
      throw std::invalid_argument("Generated values read lacks its original typed revision");
    }
    pangrova::resource::requireQualifiedArtifactRevision(authority, object);
    const auto prefix = authority.root_uri() + "/attempt-";
    const auto suffix = "/" + object.object_role() + "-" + hex(object.checksum().digest()) + ".bin";
    const auto& uri = object.opaque_uri();
    if (!uri.starts_with(prefix) || !uri.ends_with(suffix) ||
        uri.size() != prefix.size() + 64 + suffix.size() ||
        uri.substr(prefix.size(), 64).find_first_not_of("0123456789abcdef") != std::string::npos ||
        object.scope() != proto::ARTIFACT_OBJECT_SCOPE_SOURCE_OBJECT || object.source_object_id().empty() ||
        object.row_count() == 0 || object.size_bytes() == 0 || object.size_bytes() > budget - total_bytes ||
        !object.encryption_key_ref().empty() || object.size_bytes() > (64ULL << 20)) {
      throw std::invalid_argument("Generated values read differs from its exact member extent");
    }
    total_bytes += object.size_bytes();
    auto& pair = pairs[object.source_object_id()];
    auto*& member = object.ordinal() == 0 ? pair.first : pair.second;
    if (member || !((object.ordinal() == 0 && object.object_role() == "GENERATED_VALUES") ||
                    (object.ordinal() == 1 && object.object_role() == "ROW_LOCATORS"))) {
      throw std::invalid_argument("Generated values read must use its original physical pair");
    }
    member = &object;
  }
  uint64_t total_rows = 0;
  for (const auto& [source, pair] : pairs) {
    (void)source;
    if (!pair.first || !pair.second || pair.first->row_count() != pair.second->row_count() ||
        pair.first->opaque_uri().substr(0, pair.first->opaque_uri().rfind('/')) !=
            pair.second->opaque_uri().substr(0, pair.second->opaque_uri().rfind('/')) ||
        pair.first->row_count() > binding.resources().fill_keys() - total_rows) {
      throw std::invalid_argument("Generated read source pair differs from its original attempt and rows");
    }
    total_rows += pair.first->row_count();
  }
  if (total_rows == 0 || total_rows != binding.resources().fill_keys() ||
      total_rows > request.resource_grant().fill_keys() || total_bytes != budget) {
    throw std::invalid_argument("Generated values read differs from its exact original per-task extent");
  }
  return local.SerializeAsString();
}

std::string requireNativeIndexOutput(
    const proto::TaskRequest& request, const proto::OperatorBinding& binding,
    std::string_view originalAdmissionDigest) {
  const auto& output = binding.output_artifact();
  const auto& authority = output.storage_authority();
  const auto& grant = request.resource_grant();
  if (!output.has_storage_authority() || !authority.has_catalog() ||
      authority.root_uri() != output.staging_uri() || authority.exact_revision_scope_sha256().size() != 32 ||
      !output.encryption_key_ref().empty() || output.has_verified_multipart() || output.has_tabular_output_schema() ||
      output.tabular_output_cohort() != proto::TABULAR_OUTPUT_COHORT_UNSPECIFIED ||
      originalAdmissionDigest.size() != 32) {
    throw std::invalid_argument("Native index output requires its exact Worker-local versioned authority");
  }
  const auto& local = pangrova::resource::requireWorkerLocalStorage(request.worker_local_storage_bindings(),
      authority.catalog(), request.security().tenant_id(), authority.root_uri());
  const auto& marker = local.qualified_native_index_output();
  const bool s3 = authority.require_s3_version() &&
      authority.exact_revision_provider() == proto::ExactObjectRevisionRef::PROVIDER_UNSPECIFIED;
  const bool oss = !authority.require_s3_version() &&
      authority.exact_revision_provider() == proto::ExactObjectRevisionRef::PROVIDER_OSS;
  if ((!s3 && !oss) || local.has_s3() != s3 || local.has_oss() != oss || !local.has_qualified_native_index_output() ||
      local.qualified_generated_values_reads_size() != 0 || local.has_qualified_generated_value_output() || !marker.GetReflection()->GetUnknownFields(marker).empty() ||
      local.has_ordinary_oss_write_policy() || local.has_qualified_lance_oss_blob_read() ||
      local.has_qualified_lance_oss_blob_write() || local.has_qualified_lance_oss_selected_read() ||
      local.has_qualified_lance_scalar_read() || local.has_qualified_lance_official_index_read() ||
      local.has_qualified_lance_realtime_history_read() || local.has_qualified_paimon_oss_logical_read() ||
      local.has_qualified_iceberg_equality_read() || local.qualified_native_index_reads_size() != 0 ||
      !constantTimeEqual(marker.task_sha256(), std::string(originalAdmissionDigest)) ||
      !constantTimeEqual(marker.scope_sha256(), authority.exact_revision_scope_sha256()) ||
      marker.object_store_read_bytes() == 0 || marker.object_store_write_bytes() == 0 ||
      marker.object_store_read_bytes() != grant.object_store_read_bytes() ||
      marker.object_store_write_bytes() != grant.object_store_write_bytes() ||
      marker.object_store_read_bytes() != binding.resources().object_store_read_bytes() ||
      marker.object_store_write_bytes() != binding.resources().object_store_write_bytes()) {
    throw std::invalid_argument("Native index write lacks its independently admitted original Worker task");
  }
  return pangrova::resource::resolveArtifactStorage(request.worker_local_storage_bindings(), authority,
      request.security().tenant_id(), authority.root_uri(), true);
}

std::string requireGeneratedValueOutput(const proto::TaskRequest& request, const proto::OperatorBinding& binding,
    std::string_view originalAdmissionDigest) {
  const auto& output = binding.output_artifact();
  const auto& authority = output.storage_authority();
  const auto& grant = request.resource_grant();
  const auto& tenant = request.security().tenant_id();
  const std::string tenantHash = hex(sha256(tenant.data(), tenant.size())).substr(0, 32);
  const std::string suffix = "/v2/tenants/" + tenantHash + "/artifacts/" + output.artifact_id() +
      "/generation-" + output.generation();
  if (!isVersionedGeneratedOutput(output) || request.task_kind() != proto::TASK_KIND_BACKGROUND_BUILD ||
      output.work_kind() != proto::ARTIFACT_WORK_KIND_SOURCE_MAP || output.expected_source_object_ids_size() != 1 ||
      output.format().major_version() != 3 || output.format().SerializeAsString() !=
          pangrova::capability::generatedValuesArtifactFormat().SerializeAsString() ||
      output.row_locator().SerializeAsString() != pangrova::capability::physicalRowLocatorContract().SerializeAsString() ||
      authority.root_uri() != output.staging_uri() || !authority.root_uri().ends_with(suffix) ||
      authority.exact_revision_scope_sha256().size() != 32 || !authority.has_catalog() ||
      output.artifact_id().size() != std::string("generated-values-").size() + 64 ||
      !output.artifact_id().starts_with("generated-values-") ||
      output.artifact_id().substr(std::string("generated-values-").size()).find_first_not_of("0123456789abcdef") !=
          std::string::npos || output.generation().size() != 64 ||
      output.generation().find_first_not_of("0123456789abcdef") != std::string::npos ||
      !output.encryption_key_ref().empty() || !output.output_scope_id().empty() || output.has_verified_multipart() ||
      output.has_tabular_output_schema() || output.include_tabular_arrow_schema_ipc() ||
      output.tabular_output_cohort() != proto::TABULAR_OUTPUT_COHORT_UNSPECIFIED ||
      originalAdmissionDigest.size() != 32 || request.execution_options().has_write() || tenant.empty() ||
      std::any_of(request.splits().begin(), request.splits().end(), [&](const auto& split) {
        return split.has_catalog() && split.catalog().SerializeAsString() == authority.catalog().SerializeAsString();
      })) {
    throw std::invalid_argument("Generated value output requires its exact original qualified source-map task");
  }
  const auto provider = pangrova::resource::qualifiedArtifactProvider(authority);
  const auto& local = pangrova::resource::requireWorkerLocalStorage(request.worker_local_storage_bindings(),
      authority.catalog(), tenant, authority.root_uri());
  const auto& marker = local.qualified_generated_value_output();
  // Compare the unmarked route with the only allowed plain storage shape. This fails closed for every other role.
  auto unqualified = local;
  unqualified.clear_qualified_generated_value_output();
  proto::ObjectStoreExecutionBinding plain;
  *plain.mutable_catalog() = local.catalog();
  plain.set_warehouse_uri(local.warehouse_uri());
  plain.set_tenant_id(local.tenant_id());
  if (local.has_s3()) *plain.mutable_s3() = local.s3();
  if (local.has_oss()) *plain.mutable_oss() = local.oss();
  if ((provider != proto::ExactObjectRevisionRef::PROVIDER_S3 &&
       provider != proto::ExactObjectRevisionRef::PROVIDER_OSS) ||
      local.has_s3() != (provider == proto::ExactObjectRevisionRef::PROVIDER_S3) ||
      local.has_oss() != (provider == proto::ExactObjectRevisionRef::PROVIDER_OSS) ||
      local.qualified_generated_values_reads_size() != 0 || !local.has_qualified_generated_value_output() ||
      !marker.GetReflection()->GetUnknownFields(marker).empty() ||
      plain.SerializeAsString() != unqualified.SerializeAsString() ||
      !constantTimeEqual(marker.task_sha256(), std::string(originalAdmissionDigest)) ||
      !constantTimeEqual(marker.scope_sha256(), authority.exact_revision_scope_sha256()) ||
      marker.object_store_write_bytes() == 0 ||
      marker.object_store_write_bytes() != grant.object_store_write_bytes() ||
      marker.object_store_write_bytes() != binding.resources().object_store_write_bytes()) {
    throw std::invalid_argument("Generated value output lacks its independently admitted original Worker storage");
  }
  return pangrova::resource::resolveArtifactStorage(request.worker_local_storage_bindings(), authority,
      tenant, authority.root_uri(), true);
}

void validateOperatorBindings(
    const proto::TaskRequest& request,
    executor::TaskExecutorConfig& config, std::string_view originalAdmissionDigest) {
  uint64_t requested_candidate_rows = 0;
  uint64_t requested_candidate_bytes = 0;
  uint64_t requested_fill_keys = 0;
  uint64_t requested_provider_concurrency = 0;
  uint64_t requested_provider_items = 0;
  uint64_t requested_provider_attempts = 0;
  uint64_t requested_provider_request_bytes = 0;
  uint64_t requested_provider_response_bytes = 0;
  uint64_t requested_media_bytes = 0;
  uint64_t requested_object_store_read_bytes = 0;
  uint64_t requested_object_store_write_bytes = 0;
  size_t output_artifact_count = 0;
  const bool background_artifact = isArtifactTask(request.task_kind());
  const auto add_bounded = [](uint64_t& total, uint64_t value,
                              const char* dimension) {
    if (std::numeric_limits<uint64_t>::max() - total < value) {
      throw std::runtime_error(
          std::string("OperatorBinding resource budget overflows: ") +
          dimension);
    }
    total += value;
  };
  for (const auto& binding : request.operator_bindings()) {
    if (binding.plan_node_id().empty() || !binding.has_capability() ||
        binding.capability().capability_id().empty() ||
        binding.capability().semantic_version().empty() ||
        binding.capability().signature_sha256().size() != 32 ||
        !isSupportedNativeCapability(binding.capability(), request.task_kind())) {
      throw std::runtime_error(
          "TaskRequest contains an unsupported OperatorBinding capability");
    }
    if (!binding.has_execution_policy()) {
      throw std::runtime_error(
          "OperatorBinding requires an execution policy");
    }
    if (!binding.has_resources()) {
      throw std::runtime_error(
          "OperatorBinding requires a resource envelope");
    }
    const auto& policy = binding.execution_policy();
    const auto& resources = binding.resources();
    const bool governed_model = binding.has_model();
    const bool common_policy_valid =
        policy.coverage_policy() ==
            proto::COVERAGE_POLICY_REQUIRE_COMPLETE &&
        policy.fallback_policy() == proto::FALLBACK_POLICY_FORBID &&
        policy.retry_class() == (governed_model
            ? proto::RETRY_CLASS_PROVIDER_IDEMPOTENCY_KEY
            : proto::RETRY_CLASS_IDEMPOTENT) &&
        (!governed_model || !policy.idempotency_key().empty()) &&
        policy.deadline_epoch_ms() == request.deadline_epoch_ms();
    const bool ai_invocation =
        pangrova::capability::isAiTextGeneration(binding.capability()) ||
        pangrova::capability::isAiMultimodalGeneration(binding.capability()) ||
        pangrova::capability::isAiEmbedding(binding.capability());
    if (governed_model &&
        (!binding.model().has_output_type() ||
         binding.model().output_type().canonical_sql().empty() ||
         !binding.model().output_type().has_substrait_type())) {
      throw std::runtime_error(
          "Governed model OperatorBinding has no exact output type");
    }
    if (pangrova::capability::isAiEmbedding(binding.capability())) {
      (void)pangrova::capability::requireFloatVectorDimension(
          binding.model().output_type());
    }
    if (binding.has_reuse_policy()) {
      const auto& reuse = binding.reuse_policy();
      const bool reusable_capability =
          pangrova::capability::isAiTextGeneration(binding.capability()) &&
          pangrova::capability::aiTextGenerationDescriptor().deterministic();
      if (!reuse.enabled() || !reusable_capability || background_artifact ||
          !governed_model || !reuse.require_complete() || reuse.ttl_ms() == 0 ||
          reuse.ttl_ms() > 7ULL * 24 * 60 * 60 * 1000 ||
          reuse.max_entries() == 0 || reuse.max_entries() > 1'000'000 ||
          reuse.max_bytes() == 0 || reuse.max_bytes() > 16ULL * 1024 * 1024 * 1024 ||
          !std::isfinite(reuse.similarity_threshold()) ||
          reuse.similarity_threshold() < 0.90 ||
          reuse.similarity_threshold() > 1.0 || reuse.key_dimension() < 64 ||
          reuse.key_dimension() > 4'096) {
        throw std::runtime_error(
            "OperatorBinding contains an unsafe execution reuse policy");
      }
      if (!request.has_security() || request.security().tenant_id().empty() ||
          request.security().principal().empty() ||
          request.security().policy_context_hash().empty()) {
        throw std::runtime_error(
            "Reusable operator requires tenant, principal and policy identity");
      }
    }
    const bool exact_materializer =
        pangrova::capability::isAnyGeneratedValuesOverlay(binding.capability());
    const bool workload_policy_valid = background_artifact
        ? !policy.has_approximation() && !policy.idempotency_key().empty()
        : ai_invocation
            ? !policy.has_approximation() &&
                resources.candidate_rows() == 0 &&
                resources.candidate_bytes() == 0
            : exact_materializer
            ? !policy.has_approximation() &&
                resources.candidate_rows() == 0 &&
                resources.candidate_bytes() == 0 &&
                resources.fill_keys() != 0 &&
                resources.object_store_read_bytes() != 0
            : policy.has_approximation() &&
                policy.approximation().candidate_limit() != 0;
    if (!common_policy_valid || !workload_policy_valid) {
      throw std::runtime_error(
          "OperatorBinding execution policy is incomplete or unsafe");
    }
    if (!background_artifact && !ai_invocation && !exact_materializer &&
        resources.candidate_rows() !=
            policy.approximation().candidate_limit()) {
      throw std::runtime_error(
          "OperatorBinding candidate policy and resource envelope differ");
    }
    if (governed_model &&
        (resources.provider_concurrency() == 0 ||
         resources.provider_items() == 0 || resources.provider_attempts() == 0 ||
         resources.provider_request_bytes() == 0 || resources.provider_response_bytes() == 0 ||
         !binding.model().has_request_limits() || binding.model().request_limits().max_input_tokens() == 0 ||
         binding.model().request_limits().max_request_bytes() == 0 ||
         binding.model().request_limits().max_response_bytes() == 0)) {
      throw std::runtime_error(
          "Governed model OperatorBinding has no provider resource budget");
    }
    if (!governed_model &&
        (resources.provider_concurrency() != 0 ||
         resources.provider_items() != 0 || resources.provider_attempts() != 0 ||
         resources.provider_request_bytes() != 0 || resources.provider_response_bytes() != 0 ||
         resources.media_bytes() != 0)) {
      throw std::runtime_error(
          "Non-model OperatorBinding requests provider resources");
    }
    add_bounded(requested_candidate_rows, resources.candidate_rows(),
                "candidate_rows");
    add_bounded(requested_candidate_bytes, resources.candidate_bytes(),
                "candidate_bytes");
    add_bounded(requested_fill_keys, resources.fill_keys(), "fill_keys");
    add_bounded(requested_provider_concurrency,
                resources.provider_concurrency(), "provider_concurrency");
    add_bounded(requested_provider_items, resources.provider_items(), "provider_items");
    add_bounded(requested_provider_attempts, resources.provider_attempts(), "provider_attempts");
    add_bounded(requested_provider_request_bytes, resources.provider_request_bytes(), "provider_request_bytes");
    add_bounded(requested_provider_response_bytes, resources.provider_response_bytes(), "provider_response_bytes");
    add_bounded(requested_media_bytes, resources.media_bytes(), "media_bytes");
    add_bounded(requested_object_store_read_bytes,
                resources.object_store_read_bytes(), "object_store_read_bytes");
    add_bounded(requested_object_store_write_bytes,
                resources.object_store_write_bytes(), "object_store_write_bytes");
    for (const auto& artifact : binding.artifacts()) {
      const bool generated_overlay = artifact.artifact_type() == "GENERATED_COLUMN_VALUES" &&
          pangrova::capability::isAnyGeneratedValuesOverlay(binding.capability());
      if (generated_overlay && isArtifactTask(request.task_kind()) &&
          !pangrova::capability::isGeneratedValuesBackgroundOverlay(binding.capability())) {
        throw std::runtime_error("Background generated overlay requires its independently advertised capability");
      }
      if (generated_overlay && pangrova::capability::isGeneratedValuesBackgroundOverlay(binding.capability())) {
        if (artifact.format().SerializeAsString() !=
            pangrova::capability::generatedValuesArtifactFormat().SerializeAsString()) {
          throw std::runtime_error("Background generated overlay requires the current v3 publication");
        }
        if (!artifact.has_original_generated_values_storage()) {
          for (const auto& object : artifact.split_objects()) {
            const auto& uri = object.opaque_uri();
            if (uri.starts_with("file:")) {
              (void)pangrova::split::decodeLocalFileUri(uri);
            } else if (!uri.starts_with("/") || uri.starts_with("//")) {
              throw std::runtime_error("Background generated overlay cannot read legacy unversioned remote objects");
            }
          }
        }
      }
      validateArtifact(artifact, request, generated_overlay);
      if (artifact.has_original_generated_values_storage() &&
          !config.generated_read_storage_by_node.emplace(binding.plan_node_id(),
              requireGeneratedValuesRead(request, binding, artifact, originalAdmissionDigest)).second) {
        throw std::invalid_argument("Published generated read has duplicate Worker routes");
      }
      if (artifact.has_original_index_storage() &&
          !config.index_read_storage_by_node.emplace(binding.plan_node_id(),
              requireNativeIndexRead(request, binding, artifact.original_index_storage(),
                  originalAdmissionDigest)).second) {
        throw std::invalid_argument("Published index read has duplicate Worker routes");
      }
    }
    if (binding.has_output_artifact()) {
      ++output_artifact_count;
      if (!background_artifact) {
        throw std::runtime_error(
            "Output artifact binding is only valid for a background artifact task");
      }
      const auto& target = binding.output_artifact();
      const bool typed = target.tabular_output_logical_types_size() != 0;
      if (typed != pangrova::capability::isTypedTabularExport(binding.capability()) ||
          (typed && (target.tabular_output_cohort() != proto::TABULAR_OUTPUT_COHORT_ORDERED_CHUNKS_V1 ||
                     !target.has_tabular_output_schema()))) {
        throw std::runtime_error("Typed tabular output requires its exact Native vector role");
      }
      validateArtifactWrite(target, policy, request.attempt(), request);
      if (isNativeIndexBuild(binding.output_artifact(), request)) {
        config.artifact_output_storage_binding = requireNativeIndexOutput(request, binding, originalAdmissionDigest);
      } else if (isVersionedGeneratedOutput(binding.output_artifact())) {
        config.artifact_output_storage_binding = requireGeneratedValueOutput(request, binding, originalAdmissionDigest);
      } else if (binding.output_artifact().has_storage_authority()) {
        const auto& output = binding.output_artifact();
        if (output.artifact_type() != "TABULAR_EXPORT") {
          throw std::runtime_error("Scoped storage authority is currently supported only for TABULAR_EXPORT");
        }
        config.artifact_output_storage_binding = resource::resolveArtifactStorage(
            request.worker_local_storage_bindings(), output.storage_authority(),
            request.security().tenant_id(), output.staging_uri(), true);
      }
      const auto kind = binding.output_artifact().work_kind();
      const bool source_map = kind == proto::ARTIFACT_WORK_KIND_SOURCE_MAP;
      const bool relational_partition = kind == proto::ARTIFACT_WORK_KIND_RELATIONAL_PARTITION;
      if (((source_map || relational_partition) && binding.artifacts_size() != 0) ||
          (!source_map && !relational_partition && binding.artifacts_size() != 1)) {
        throw std::runtime_error(
            "Artifact work kind differs from its dependency binding count");
      }
    }
    for (const auto& policy_binding : binding.policies()) {
      if (policy_binding.policy_id().empty() ||
          policy_binding.version().empty() ||
          policy_binding.policy_sha256().size() != 32) {
        throw std::runtime_error(
            "OperatorBinding contains an invalid governance policy");
      }
    }
    if (!config.operator_bindings.emplace(
            binding.plan_node_id(), binding).second) {
      throw std::runtime_error(
          "TaskRequest contains duplicate OperatorBinding plan_node_id");
    }
  }
  const auto index_roles = std::count_if(request.worker_local_storage_bindings().begin(),
      request.worker_local_storage_bindings().end(), [](const auto& storage) {
        return storage.has_qualified_native_index_output();
      });
  const auto index_outputs = std::count_if(request.operator_bindings().begin(), request.operator_bindings().end(),
      [&request](const auto& binding) {
        return binding.has_output_artifact() && isNativeIndexBuild(binding.output_artifact(), request);
      });
  size_t read_roles = 0;
  for (const auto& storage : request.worker_local_storage_bindings()) {
    read_roles += static_cast<size_t>(storage.qualified_native_index_reads_size());
  }
  if (read_roles != config.index_read_storage_by_node.size()) {
    throw std::invalid_argument("Native index read requires matching Worker-local qualifications");
  }
  size_t generated_read_roles = 0;
  for (const auto& storage : request.worker_local_storage_bindings()) {
    generated_read_roles += static_cast<size_t>(storage.qualified_generated_values_reads_size());
  }
  if (generated_read_roles != config.generated_read_storage_by_node.size()) {
    throw std::invalid_argument("Generated value read requires matching independent Worker qualification");
  }
  const auto generated_roles = std::count_if(request.worker_local_storage_bindings().begin(),
      request.worker_local_storage_bindings().end(), [](const auto& storage) {
        return storage.has_qualified_generated_value_output();
      });
  const auto generated_outputs = std::count_if(request.operator_bindings().begin(), request.operator_bindings().end(),
      [](const auto& binding) {
        return binding.has_output_artifact() && isVersionedGeneratedOutput(binding.output_artifact());
      });
  if (generated_roles != generated_outputs || generated_roles > 1) {
    throw std::invalid_argument("Generated value write requires one matching Worker-local qualification");
  }
  if (index_roles != index_outputs || index_roles > 1) {
    throw std::invalid_argument("Native index write requires one matching Worker-local qualification");
  }
  if (background_artifact && output_artifact_count != 1) {
    throw std::runtime_error(
        "Background artifact task requires exactly one fenced output binding");
  }
  if (background_artifact &&
      (!request.has_resource_grant() ||
       config.resource_limit.max_memory_bytes <= 0 ||
       config.resource_limit.max_spill_bytes <= 0 ||
       config.resource_limit.max_object_store_read_bytes <= 0 ||
       config.resource_limit.max_object_store_write_bytes <= 0)) {
    throw std::runtime_error(
        "Background artifact task requires bounded memory, spill and object-store grants");
  }
  if (request.operator_bindings_size() == 0) {
    return;
  }
  if (!request.has_resource_grant() ||
      request.resource_grant().grant_id().empty() ||
      request.resource_grant().candidate_rows() < requested_candidate_rows ||
      request.resource_grant().candidate_bytes() < requested_candidate_bytes ||
      request.resource_grant().fill_keys() < requested_fill_keys ||
      request.resource_grant().provider_concurrency() <
          requested_provider_concurrency ||
      request.resource_grant().provider_items() < requested_provider_items ||
      request.resource_grant().provider_attempts() < requested_provider_attempts ||
      request.resource_grant().provider_request_bytes() < requested_provider_request_bytes ||
      request.resource_grant().provider_response_bytes() < requested_provider_response_bytes ||
      request.resource_grant().media_bytes() < requested_media_bytes ||
      request.resource_grant().object_store_read_bytes() <
          requested_object_store_read_bytes ||
      request.resource_grant().object_store_write_bytes() <
          requested_object_store_write_bytes ||
      (requested_candidate_rows > 0 &&
       (request.resource_grant().candidate_bytes() == 0 ||
        request.resource_grant().native_memory_bytes() == 0))) {
    throw std::runtime_error(
        "TaskRequest resource grant does not cover OperatorBinding budgets");
  }
}

void validateRuntimeFilterBindings(
    const proto::TaskRequest& request,
    executor::TaskExecutorConfig& config) {
  std::unordered_set<std::string> plan_node_ids;
  config.initial_runtime_filters.reserve(
      request.initial_runtime_filters_size());
  for (const auto& binding : request.initial_runtime_filters()) {
    const bool exact_node = binding.has_plan_node_id() && !binding.plan_node_id().empty();
    const bool sole_scan = binding.sole_table_scan() &&
        request.initial_runtime_filters_size() == 1;
    if ((!exact_node && !sole_scan) || binding.filters_size() == 0 ||
        !plan_node_ids.emplace(binding.plan_node_id()).second) {
      throw std::runtime_error(
          "TaskRequest initial runtime-filter binding is invalid or duplicated");
    }
    for (const auto& filter : binding.filters()) {
      if (filter.column_name().empty() ||
          filter.scope() == proto::RUNTIME_FILTER_SCOPE_UNSPECIFIED ||
          filter.predicate_case() == proto::RuntimeFilter::PREDICATE_NOT_SET) {
        throw std::runtime_error(
            "TaskRequest initial runtime filter is incomplete");
      }
    }
    config.initial_runtime_filters.push_back(binding);
  }
}

executor::WriteConfigInfo parseWriteOptions(
    const proto::WriteTaskOptions& options,
    const proto::TaskAttemptId& attempt) {
  if (options.output_binding().has_physical()) {
    return parsePhysicalWriteOptions(options, attempt);
  }
  executor::WriteConfigInfo config;
  config.target_table = options.target_table();
  config.write_mode = options.write_mode();
  config.partition_spec.assign(
      options.partition_spec().begin(), options.partition_spec().end());
  config.file_format = parseFileFormat(options.file_format());
  config.target_file_size = options.target_file_size();

  if (config.file_format != split::FileFormatType::LANCE) {
    if (!options.has_output_binding() ||
        options.output_binding().binding_case() !=
            proto::WriteOutputBinding::kConnector) {
      throw std::runtime_error(
          "Non-Lance write requires WriteOutputBinding.connector");
    }
    const auto& connector = options.output_binding().connector();
    const auto& catalog = connector.catalog();
    const auto& handle = connector.output_handle();
    if (!connector.has_catalog() || !connector.has_output_handle() ||
        catalog.catalog_name().empty() ||
        catalog.connector_provider().empty() ||
        catalog.catalog_incarnation_id().empty() ||
        catalog.catalog_revision() == 0 ||
        !catalog.has_configuration_fingerprint() ||
        catalog.configuration_fingerprint().algorithm() !=
            proto::Checksum::ALGORITHM_SHA256 ||
        catalog.configuration_fingerprint().digest().size() != 32 ||
        handle.type_url().empty() || handle.codec_version() == 0 ||
        handle.payload().empty() ||
        handle.payload().size() > 16 * 1024 * 1024 ||
        !handle.has_payload_checksum() ||
        handle.payload_checksum().algorithm() !=
            proto::Checksum::ALGORITHM_SHA256 ||
        handle.payload_checksum().digest().size() != 32 ||
        !constantTimeEqual(
            sha256(handle.payload().data(), handle.payload().size()),
            handle.payload_checksum().digest())) {
      throw std::runtime_error(
          "ConnectorWriteBinding is incomplete or has an invalid checksum");
    }
    return config;
  }
  if (!options.has_output_binding() ||
      options.output_binding().binding_case() !=
          proto::WriteOutputBinding::kLance) {
    throw std::runtime_error(
        "Lance write requires connector-owned WriteOutputBinding.lance");
  }
  const auto& lance = options.output_binding().lance();
  const bool originalInput = lance.has_original_input_allocation() || lance.has_original_input_task();
  if (originalInput && (!lance.has_original_input_allocation() || !lance.has_original_input_task())) {
    throw std::invalid_argument("Original Arrow input requires its complete private retained task");
  }
  if (lance.has_base_snapshot() && !pangrova::lance::closure_profile::legacy(lance.base_snapshot())) {
    // Original Arrow input only spools new rows, including an already verified retained FILE. The separately admitted stage
    // and observer own the exact extent successor and reopen the accepted base.
    if (lance.base_snapshot().closure_profile() != proto::LANCE_SOURCE_CLOSURE_PROFILE_EXTENT_PACK ||
        !originalInput || lance.operation() != proto::LANCE_WRITE_OPERATION_APPEND ||
        lance.expected_read_version() == 0 || lance.has_ordinary_file() ||
        (lance.original_input_allocation().has_retained_media() &&
         (lance.original_input_allocation().has_retained_file() ||
          lance.original_input_allocation().maximum_rows() != 1 ||
          !pangrova::lance::closure_profile::extentRetainedMedia(lance.original_input_allocation().retained_media(),
              lance.base_snapshot(), attempt.query_or_job_id()))) ||
        (lance.original_input_allocation().has_retained_file() &&
         (!lance.dataset_uri().starts_with("s3://") ||
          !pangrova::lance::closure_profile::legacy(lance.original_input_allocation().retained_file().source_snapshot()) ||
          lance.original_input_allocation().retained_file().source_snapshot().table_id().empty() ||
          lance.base_snapshot().table_id().empty() ||
          lance.original_input_allocation().retained_file().source_snapshot().table_id() == lance.base_snapshot().table_id() ||
          lance.original_input_allocation().retained_file().source_snapshot().dataset_uri() == lance.dataset_uri())) ||
        lance.base_snapshot().exact_revision_scope_sha256().size() != 32) {
      throw std::invalid_argument("Extent-pack base requires its original eager or qualified retained Arrow APPEND task");
    }
  }
  const auto& catalog = lance.catalog();
  const auto& handle = lance.output_handle();
  std::unordered_set<std::string> column_names;
  if (!lance.has_catalog() || !lance.has_output_handle() ||
      catalog.catalog_name().empty() || catalog.connector_provider().empty() ||
      catalog.catalog_incarnation_id().empty() || catalog.catalog_revision() == 0 ||
      catalog.configuration_fingerprint().algorithm() != proto::Checksum::ALGORITHM_SHA256 ||
      catalog.configuration_fingerprint().digest().size() != 32 ||
      handle.type_url().empty() || handle.codec_version() == 0 ||
      handle.payload().empty() || handle.payload().size() > 16 * 1024 * 1024 ||
      handle.payload_checksum().algorithm() != proto::Checksum::ALGORITHM_SHA256 ||
      !constantTimeEqual(sha256(handle.payload().data(), handle.payload().size()),
                         handle.payload_checksum().digest()) ||
      lance.write_column_names_size() == 0 ||
      lance.write_column_names_size() != handle.write_column_names_size()) {
    throw std::runtime_error("Lance binding requires an exact catalog and output handle");
  }
  for (int i = 0; i < lance.write_column_names_size(); ++i) {
    const auto& name = lance.write_column_names(i);
    if (name.empty() || name != handle.write_column_names(i) ||
        !column_names.emplace(name).second ||
        std::all_of(name.begin(), name.end(), [](unsigned char c) { return std::isspace(c) != 0; })) {
      throw std::runtime_error("Lance binding requires unique pinned write columns");
    }
  }
  const auto blank = [](const std::string& value) {
    return value.empty() || std::all_of(
        value.begin(), value.end(), [](unsigned char character) {
          return std::isspace(character) != 0;
        });
  };
  const auto normalized_relative_prefix = [](const std::string& value) {
    if (value.empty() || value.size() > 2048 || value.front() == '/' ||
        value.back() == '/' || value.find("//") != std::string::npos ||
        value.find('\\') != std::string::npos ||
        value.find("://") != std::string::npos) {
      return false;
    }
    size_t start = 0;
    while (start < value.size()) {
      const auto end = value.find('/', start);
      const auto segment = value.substr(
          start, end == std::string::npos ? std::string::npos : end - start);
      if (segment.empty() || segment == "." || segment == ".." ||
          !std::all_of(segment.begin(), segment.end(), [](unsigned char ch) {
            return std::isalnum(ch) != 0 || ch == '-' || ch == '_' ||
                ch == '.' || ch == '=';
          })) {
        return false;
      }
      if (end == std::string::npos) break;
      start = end + 1;
    }
    return true;
  };
  if (blank(lance.dataset_uri()) || blank(lance.write_id()) ||
      blank(lance.generation()) ||
      !normalized_relative_prefix(lance.transaction_staging_prefix()) ||
      !normalized_relative_prefix(lance.allocation_staging_prefix()) ||
      lance.operation() == proto::LANCE_WRITE_OPERATION_UNSPECIFIED ||
      !lance.has_schema_fence_sha256() ||
      lance.schema_fence_sha256().algorithm() !=
          proto::Checksum::ALGORITHM_SHA256 ||
      lance.schema_fence_sha256().digest().size() != 32) {
    throw std::runtime_error(
        "Lance output binding is incomplete or has an invalid SHA-256 schema fence");
  }
  const bool create =
      lance.operation() == proto::LANCE_WRITE_OPERATION_CREATE;
  if ((create && lance.expected_read_version() != 0) ||
      (!create && lance.expected_read_version() == 0)) {
    throw std::runtime_error(
        "Lance CREATE requires read version 0; APPEND/OVERWRITE require a non-zero version");
  }
  const bool mode_matches =
      (lance.operation() == proto::LANCE_WRITE_OPERATION_CREATE &&
       (config.write_mode == "CREATE" || config.write_mode == "INSERT" ||
        config.write_mode == "OVERWRITE")) ||
      (lance.operation() == proto::LANCE_WRITE_OPERATION_APPEND &&
       (config.write_mode == "INSERT" || config.write_mode == "APPEND")) ||
      (lance.operation() == proto::LANCE_WRITE_OPERATION_OVERWRITE &&
       config.write_mode == "OVERWRITE") ||
      (lance.has_ordinary_file() &&
       ((lance.operation() == proto::LANCE_WRITE_OPERATION_UPDATE && config.write_mode == "UPDATE") ||
        (lance.operation() == proto::LANCE_WRITE_OPERATION_MERGE && config.write_mode == "MERGE")));
  if (!mode_matches) {
    throw std::runtime_error(
        "Lance output operation does not match canonical write_mode");
  }

  const auto eventProfile = lance.schema_profile() == proto::LANCE_DATASET_SCHEMA_PROFILE_REALTIME_EVENT;
  const auto vectorProfile = lance.schema_profile() == proto::LANCE_DATASET_SCHEMA_PROFILE_ORDINARY_VECTOR;
  if (lance.schema_profile() != proto::LANCE_DATASET_SCHEMA_PROFILE_STANDARD &&
      !(eventProfile && create && !originalInput && config.write_mode == "INSERT") &&
      !(vectorProfile && lance.has_ordinary_file() && !originalInput && config.write_mode == "INSERT")) {
    throw std::invalid_argument("Native schema profile differs from its original write allocation");
  }
  if (vectorProfile != !lance.ordinary_file_vectors().empty() ||
      lance.ordinary_file_vectors_size() > lance.write_column_names_size()) {
    throw std::invalid_argument("Ordinary VECTOR columns differ from their original schema profile");
  }
  executor::WriteConfigInfo::LanceWriteTarget binding;
  binding.realtime_event_schema = eventProfile;
  binding.dataset_uri = lance.dataset_uri();
  binding.operation = lance.operation();
  binding.expected_read_version = lance.expected_read_version();
  if ((lance.expected_read_version() == 0) != !lance.has_base_snapshot()) {
    throw std::invalid_argument("Native Dataset write requires its exact accepted positive base");
  }
  if (lance.has_base_snapshot()) {
    const auto& base = lance.base_snapshot();
    if (base.dataset_uri() != lance.dataset_uri() || base.version() != lance.expected_read_version()
        || base.catalog().SerializeAsString() != lance.catalog().SerializeAsString()
        || base.physical_schema_sha256().SerializeAsString() != lance.schema_fence_sha256().SerializeAsString()) {
      throw std::invalid_argument("Native Dataset accepted base differs from its allocation");
    }
    binding.accepted_base_snapshot = base.SerializeAsString();
  }
  std::copy(
      lance.schema_fence_sha256().digest().begin(),
      lance.schema_fence_sha256().digest().end(),
      binding.schema_fence_sha256.begin());
  binding.write_id = lance.write_id();
  binding.transaction_staging_prefix = lance.transaction_staging_prefix();
  binding.generation = lance.generation();
  binding.write_column_names.assign(lance.write_column_names().begin(),
                                    lance.write_column_names().end());
  std::string serialized_attempt;
  serialized_attempt.resize(attempt.ByteSizeLong());
  google::protobuf::io::ArrayOutputStream output(
      serialized_attempt.data(),
      static_cast<int>(serialized_attempt.size()));
  google::protobuf::io::CodedOutputStream coded(&output);
  coded.SetSerializationDeterministic(true);
  if (!attempt.SerializeToCodedStream(&coded) || coded.HadError() ||
      serialized_attempt.empty()) {
    throw std::runtime_error("Failed to serialize canonical TaskAttemptId");
  }
  binding.task_attempt.assign(
      serialized_attempt.begin(), serialized_attempt.end());
  if (lance.transaction_staging_prefix() != lance.allocation_staging_prefix() +
          "/attempt-" + hex(sha256(serialized_attempt.data(), serialized_attempt.size()))) {
    throw std::runtime_error("Lance staging prefix does not match the exact task attempt");
  }
  if (lance.has_ordinary_file()) {
    const auto& file = lance.ordinary_file();
    const auto provider = pangrova::resource::ordinaryFileProviderFromRoot(lance.dataset_uri());
    const auto name = "attempt-" + hex(sha256(serialized_attempt.data(), serialized_attempt.size()));
    const bool ordinaryExisting = (lance.operation() == proto::LANCE_WRITE_OPERATION_APPEND ||
        pangrova::resource::ordinaryReplacement(lance, provider) ||
        pangrova::resource::ordinaryRowMutation(lance, provider)) &&
        lance.has_base_snapshot() && file.has_base_manifest() &&
        file.base_manifest().relative_path() == lance.base_snapshot().manifest_relative_path() &&
        file.base_manifest().content_sha256().SerializeAsString() ==
            lance.base_snapshot().manifest_sha256().SerializeAsString() &&
        file.base_manifest().has_revision() &&
        file.base_manifest().revision().provider() == provider &&
        file.base_manifest().revision().scope_sha256() == lance.base_snapshot().exact_revision_scope_sha256() &&
        file.base_manifest().revision().has_size_bytes() &&
        file.base_manifest().revision().size_bytes() == lance.base_snapshot().size_bytes() &&
        file.base_manifest().revision().size_bytes() > 0 && file.base_manifest().revision().size_bytes() <= 8 * 1024 * 1024;
    if (originalInput || !(create ? !file.has_base_manifest() : ordinaryExisting)
        || !file.has_task_attempt() || file.task_attempt().SerializeAsString() != serialized_attempt
        || !file.maximum_file_bytes() || file.maximum_file_bytes() > 64ULL * 1024 * 1024
        || !file.maximum_transaction_bytes() || file.maximum_transaction_bytes() > 1024 * 1024
        || !file.writer_cache_bytes() || file.writer_cache_bytes() > file.maximum_file_bytes()) {
      throw std::invalid_argument("Ordinary write requires its exact original bounded allocation");
    }
    (void)pangrova::resource::requireOrdinaryFileUris(lance, name);
    binding.ordinary_file = lance.SerializeAsString();
  }
  if (originalInput) {
    const auto& input = lance.original_input_allocation();
    if ((input.has_retained_media() &&
         !(lance.has_base_snapshot() && pangrova::lance::closure_profile::extentRetainedMedia(
              input.retained_media(), lance.base_snapshot(), attempt.query_or_job_id())) &&
         (!pangrova::lance::closure_profile::legacy(input.retained_media().selection()) ||
          input.retained_media().has_payload_member_proof())) ||
        (input.has_retained_file() &&
         !pangrova::lance::closure_profile::legacy(input.retained_file().source_snapshot()))) {
      throw std::invalid_argument("Extent-pack retained input cannot enter the original legacy writer");
    }
    const auto& issued = lance.original_input_task();
    const auto& authority = issued.storage_authority();
    const auto inputBytes = input.SerializeAsString();
    const auto& schema = input.logical_schema_ipc();
    const auto root = lance.dataset_uri() + "/" + lance.transaction_staging_prefix() + "/original-arrow";
    const bool originalCreate = create && !lance.has_base_snapshot();
    const bool originalAppend = lance.operation() == proto::LANCE_WRITE_OPERATION_APPEND &&
        lance.has_base_snapshot() && lance.expected_read_version() > 0;
    const bool oss = lance.dataset_uri().starts_with("oss://");
    if ((!originalCreate && !originalAppend) || (input.has_retained_media() && !originalAppend) ||
        (input.has_retained_file() && (!originalAppend || !lance.dataset_uri().starts_with("s3://") ||
            input.has_retained_media() || input.maximum_rows() != 1)) ||
        (oss && input.has_retained_media() && (input.maximum_rows() != 1 ||
            input.retained_media().selection().accepted_snapshot().SerializeAsString() !=
                lance.base_snapshot().SerializeAsString())) ||
        (oss && originalAppend && (lance.base_snapshot().exact_revision_scope_sha256().size() != 32 ||
            lance.base_snapshot().dataset_uri() != lance.dataset_uri() ||
            lance.base_snapshot().version() != lance.expected_read_version() ||
            lance.base_snapshot().catalog().SerializeAsString() != catalog.SerializeAsString())) ||
        issued.task_attempt().SerializeAsString() != serialized_attempt ||
        !issued.has_storage_authority() ||
        (oss ? !pangrova::resource::isQualifiedOssArtifact(authority) : !authority.require_s3_version()) ||
        authority.exact_revision_scope_sha256().size() != 32 || authority.root_uri() != root ||
        authority.catalog().SerializeAsString() != catalog.SerializeAsString() ||
        issued.logical_allocation_sha256().algorithm() != proto::Checksum::ALGORITHM_SHA256 ||
        !constantTimeEqual(sha256(inputBytes.data(), inputBytes.size()), issued.logical_allocation_sha256().digest()) ||
        input.write_id() != lance.write_id() || input.generation() != lance.generation() ||
        input.dataset_schema_fence_sha256().SerializeAsString() != lance.schema_fence_sha256().SerializeAsString() ||
        input.write_column_names_size() != lance.write_column_names_size() ||
        !std::equal(input.write_column_names().begin(), input.write_column_names().end(),
            lance.write_column_names().begin()) ||
        input.maximum_rows() == 0 || input.maximum_rows() > pangrova::lance::blob_input::kMaxRows ||
        input.maximum_objects() == 0 || input.maximum_objects() > pangrova::lance::blob_input::kMaxInputs ||
        issued.object_uris_size() != static_cast<int>(input.maximum_objects()) ||
        input.maximum_object_bytes() == 0 || input.maximum_object_bytes() > 64ULL * 1024 * 1024 - 64 * 1024 ||
        input.maximum_total_bytes() < input.maximum_object_bytes() ||
        input.maximum_total_bytes() > pangrova::lance::blob_input::kMaxInputBytes ||
        schema.empty() || schema.size() > pangrova::lance::blob_input::kMaxSchemaBytes ||
        input.logical_schema_sha256().algorithm() != proto::Checksum::ALGORITHM_SHA256 ||
        !constantTimeEqual(sha256(schema.data(), schema.size()), input.logical_schema_sha256().digest())) {
      throw std::invalid_argument("Original Arrow producer differs from its exact allocation and task");
    }
    for (int ordinal = 0; ordinal < issued.object_uris_size(); ++ordinal) {
      if (issued.object_uris(ordinal) != root + "/segment-" + std::to_string(ordinal) + ".arrow") {
        throw std::invalid_argument("Original Arrow producer differs from its issued immutable slots");
      }
    }
    binding.original_input.emplace(lance);
  }
  config.lance_output = std::move(binding);
  return config;
}

bool isBlank(std::string_view value) {
  return value.empty() || std::all_of(
      value.begin(), value.end(), [](unsigned char character) {
        return std::isspace(character) != 0;
      });
}

bool sameExecutionOwner(
    const proto::ExecutionOwnerIdentity& left,
    const proto::ExecutionOwnerIdentity& right) {
  return left.owner_id() == right.owner_id() &&
      left.owner_incarnation() == right.owner_incarnation() &&
      left.fencing_token() == right.fencing_token();
}

executor::ShuffleExecutionConfig parseShuffleExecution(
    const proto::ShuffleExecutionBinding& binding,
    const proto::TaskAttemptId& attempt,
    int32_t partition_count) {
  const auto now_millis = std::chrono::duration_cast<std::chrono::milliseconds>(
      std::chrono::system_clock::now().time_since_epoch()).count();
  if (isBlank(binding.shuffle_id()) || binding.endpoints_size() == 0 ||
      binding.plan_epoch() != attempt.plan_epoch() ||
      !binding.has_execution_owner() ||
      !sameExecutionOwner(binding.execution_owner(),
                          attempt.execution_owner()) ||
      !binding.has_write_capability() ||
      binding.write_capability().token().empty() ||
      binding.write_capability().expires_at_epoch_ms() <=
          static_cast<uint64_t>(now_millis)) {
    throw std::runtime_error(
        "TaskRequest shuffle execution binding is incomplete or inconsistent");
  }
  executor::ShuffleExecutionConfig config;
  config.shuffle_id = binding.shuffle_id();
  config.plan_epoch = binding.plan_epoch();
  config.owner_id = binding.execution_owner().owner_id();
  config.owner_incarnation = binding.execution_owner().owner_incarnation();
  config.owner_fencing_token = binding.execution_owner().fencing_token();
  config.write_access_token.assign(
      binding.write_capability().token().begin(),
      binding.write_capability().token().end());
  config.write_access_expires_at_epoch_ms =
      binding.write_capability().expires_at_epoch_ms();
  config.endpoints.reserve(binding.endpoints_size());
  std::vector<bool> covered(static_cast<size_t>(partition_count), false);
  for (const auto& endpoint : binding.endpoints()) {
    if (isBlank(endpoint.host()) || endpoint.port() <= 0 ||
        endpoint.port() > 65535 ||
        endpoint.partition_start() < 0 ||
        endpoint.partition_end() <= endpoint.partition_start() ||
        endpoint.partition_end() > partition_count ||
        (!endpoint.tls_identity().empty() &&
         isBlank(endpoint.tls_identity()))) {
      throw std::runtime_error(
          "TaskRequest shuffle service endpoint is invalid");
    }
    for (int32_t partition = endpoint.partition_start();
         partition < endpoint.partition_end(); ++partition) {
      if (covered[static_cast<size_t>(partition)]) {
        throw std::runtime_error(
            "TaskRequest shuffle service endpoint ranges overlap");
      }
      covered[static_cast<size_t>(partition)] = true;
    }
    config.endpoints.push_back({
        endpoint.host(), endpoint.port(), endpoint.partition_start(),
        endpoint.partition_end(), endpoint.tls_identity()});
  }
  if (std::find(covered.begin(), covered.end(), false) != covered.end()) {
    throw std::runtime_error(
        "TaskRequest shuffle service endpoint ranges have a gap");
  }
  return config;
}

void parseShuffleOptions(
    const proto::ShuffleTaskOptions& shuffle,
    const proto::TaskAttemptId& attempt,
    executor::TaskExecutorConfig& config) {
  if (shuffle.serde() != proto::BATCH_SERDE_ARROW_BATCH ||
      shuffle.partition_count() == 0 ||
      isBlank(shuffle.compression_codec()) || shuffle.batch_size() == 0 ||
      (shuffle.persistence_mode() != proto::SHUFFLE_PERSISTENCE_MODE_MEMORY_ONLY &&
       shuffle.persistence_mode() != proto::SHUFFLE_PERSISTENCE_MODE_MEMORY_AND_DISK &&
       shuffle.persistence_mode() != proto::SHUFFLE_PERSISTENCE_MODE_MEMORY_AND_REMOTE)) {
    throw std::runtime_error("TaskRequest shuffle options are incomplete");
  }
  if (shuffle.partition_count() > static_cast<uint32_t>(
          std::numeric_limits<int32_t>::max()) ||
      shuffle.batch_size() > static_cast<uint32_t>(std::numeric_limits<int32_t>::max())) {
    throw std::runtime_error("shuffle partition_count or batch_size exceeds int32 range");
  }
  if (shuffle.compression_codec() != "none" && shuffle.compression_codec() != "lz4" &&
      shuffle.compression_codec() != "zstd") {
    throw std::runtime_error("shuffle compression_codec requires exactly none, lz4 or zstd");
  }
  const bool remote = shuffle.persistence_mode() ==
      proto::SHUFFLE_PERSISTENCE_MODE_MEMORY_AND_REMOTE;
  if (remote != shuffle.has_execution_binding()) {
    throw std::runtime_error(
        "TaskRequest shuffle execution binding is incomplete or inconsistent");
  }
  config.num_shuffle_partitions =
      static_cast<int32_t>(shuffle.partition_count());
  config.shuffle_batch_serde = shuffle.serde();
  config.shuffle_compression_codec = shuffle.compression_codec();
  config.shuffle_batch_size = static_cast<int32_t>(shuffle.batch_size());
  config.shuffle_persistence_mode = shuffle.persistence_mode();
  config.shuffle_partition_key_indices.assign(
      shuffle.partition_key_indices().begin(),
      shuffle.partition_key_indices().end());
  if (remote) {
    config.shuffle_execution =
        parseShuffleExecution(
            shuffle.execution_binding(), attempt,
            config.num_shuffle_partitions);
  }
}

std::string serializeCallbackContext(const proto::TaskRequest& request) {
  proto::ExecutionCallbackContext context;
  *context.mutable_protocol() = request.protocol();
  *context.mutable_security() = request.security();
  *context.mutable_attempt() = request.attempt();
  *context.mutable_resource_grant() = request.resource_grant();
  context.set_deadline_epoch_ms(request.deadline_epoch_ms());
  if (request.has_trace_context()) *context.mutable_trace_context() = request.trace_context();
  const auto size = context.ByteSizeLong();
  if (size == 0 || size > 1'048'576) {
    throw std::runtime_error("Canonical callback context exceeds its byte bound");
  }
  std::string bytes(size, '\0');
  google::protobuf::io::ArrayOutputStream output(bytes.data(), static_cast<int>(size));
  google::protobuf::io::CodedOutputStream coded(&output);
  coded.SetSerializationDeterministic(true);
  if (!context.SerializeToCodedStream(&coded) || coded.HadError()) {
    throw std::runtime_error("Cannot serialize canonical callback context");
  }
  return bytes;
}

// The canonical admission carries only a retained FILE witness. Only the
// authenticated local Worker may attach a file for the sealed original task.
void bindRetainedFile(const proto::TaskRequest& request, executor::TaskExecutorConfig& config) {
  const auto& original = request.execution_options().write().output_binding().lance();
  const auto& file = original.original_input_allocation().retained_file();
  if (!pangrova::lance::closure_profile::legacy(file.source_snapshot())) {
    throw std::invalid_argument("Extent-pack snapshot cannot enter the original retained FILE writer");
  }
  const auto& local = request.worker_local_retained_file();
  const auto& revision = file.revision();
  const auto& tenant = request.security().tenant_id();
  const auto& execution = request.attempt().query_or_job_id();
  const auto bytes = file.SerializeAsString();
  const std::filesystem::path path(local.local_file_path());
  auto& limits = config.resource_limit;
  if (!local.GetReflection()->GetUnknownFields(local).empty() ||
      path.native().find('\0') != std::string::npos || !path.is_absolute() || path != path.lexically_normal() ||
      path.filename() != "source.blob" || !path.parent_path().filename().string().starts_with("retained-file-") ||
      local.input_sha256().algorithm() != proto::Checksum::ALGORITHM_SHA256 ||
      !constantTimeEqual(sha256(bytes.data(), bytes.size()), local.input_sha256().digest()) ||
      !pangrova::resource::validExactObjectRevisionEnvelope(revision) ||
      revision.provider() != proto::ExactObjectRevisionRef::PROVIDER_S3 || !revision.has_size_bytes() ||
      revision.size_bytes() == 0 || revision.size_bytes() > 8ULL * 1024 * 1024 ||
      local.pre_native_read_bytes() != revision.size_bytes() ||
      limits.max_object_store_read_bytes <= 0 || limits.max_spill_bytes <= 0 ||
      static_cast<uint64_t>(limits.max_object_store_read_bytes) < revision.size_bytes() ||
      static_cast<uint64_t>(limits.max_spill_bytes) < revision.size_bytes() ||
      tenant.empty() || file.source_snapshot().tenant_id() != tenant || original.base_snapshot().tenant_id() != tenant ||
      file.execution_id() != execution || file.source_hold_id() != "stage-file-read:" + execution ||
      !file.exact_locator().starts_with("pangrova-blob://exact/") || file.destination_column().empty() ||
      file.content_sha256().algorithm() != proto::Checksum::ALGORITHM_SHA256 ||
      file.content_sha256().digest().size() != 32) {
    throw std::invalid_argument("Retained FILE differs from its issued task, private input or grant");
  }
  // The original network seal and grants are unchanged. Only the remaining
  // local budget is available while the Worker owns the private file.
  limits.max_object_store_read_bytes -= static_cast<int64_t>(revision.size_bytes());
  limits.max_spill_bytes -= static_cast<int64_t>(revision.size_bytes());
  config.write_config.lance_output->retained_file_path = local.local_file_path();
}

// The entire direct tensor task is an original selected cohort, not a per-split
// flag. Validate before dispatch loops: a zero or ordinary first split cannot
// skip this proof, and an unused Worker-local tensor marker cannot confer access.
void requireOriginalOssTensorTask(const proto::TaskRequest& request, std::string_view admissionDigest) {
  size_t tensorMarkers = 0;
  for (const auto& local : request.worker_local_storage_bindings()) {
    if (!local.qualified_lance_oss_selected_read().tensor_acceptance_sha256().empty()) ++tensorMarkers;
  }
  if (!request.has_lance_oss_tensor_snapshot()) {
    if (tensorMarkers != 0) throw std::runtime_error("Unused original OSS tensor storage marker");
    return;
  }
  const auto& admission = request.lance_oss_tensor_snapshot();
  const auto& options = request.execution_options();
  if (admissionDigest.size() != 32 || request.splits_size() == 0 || request.splits_size() > 128 ||
      request.task_kind() != proto::TASK_KIND_READ || !options.direct_result_output() || options.has_shuffle() ||
      options.has_write() || request.worker_local_storage_bindings_size() != 1 || tensorMarkers != 1 ||
      request.has_worker_local_copy_input() || request.has_cdc_ingest() || request.has_compaction_stage() ||
      request.operator_bindings_size() != 0 || request.exchange_inputs_size() != 0 ||
      request.build_key_ordinals_size() != 0 || request.initial_runtime_filters_size() != 0 ||
      !request.source_manifest_sha256().empty() || request.resource_grant().native_memory_bytes() == 0 ||
      request.resource_grant().object_store_read_bytes() == 0 || request.resource_grant().object_store_write_bytes() != 0 ||
      !admission.GetReflection()->GetUnknownFields(admission).empty() ||
      admission.dataset_manifest_sha256().size() != 32 || admission.tensor_acceptance_sha256().size() != 32 ||
      admission.selected_split_roster_sha256().size() != 32 || admission.dataset_pin_owner().empty() ||
      admission.source_id().empty() || admission.read_lease_id().empty() ||
      admission.read_lease_id() != request.attempt().query_or_job_id()) {
    throw std::runtime_error("Original OSS tensor lacks its exact read-only task roster");
  }
  const auto& local = request.worker_local_storage_bindings(0).qualified_lance_oss_selected_read();
  if (local.tensor_acceptance_sha256() != admission.tensor_acceptance_sha256() ||
      local.task_sha256() != admissionDigest) {
    throw std::runtime_error("Original OSS tensor storage marker differs from the admitted task");
  }
  const auto& first = request.splits(0);
  const auto& accepted = first.file_detail().scan_partition().accepted_snapshot();
  std::unordered_set<uint64_t> partitions;
  std::vector<std::string> ids;
  ids.reserve(request.splits_size());
  uint64_t remaining = request.resource_grant().object_store_read_bytes();
  const auto consume = [&](const auto& revision) {
    if (!revision.has_size_bytes() || revision.provider() != proto::ExactObjectRevisionRef::PROVIDER_OSS ||
        revision.size_bytes() > remaining) {
      throw std::runtime_error("Original OSS tensor read exceeds its aggregate object grant");
    }
    remaining -= revision.size_bytes();
  };
  for (const auto& member : request.splits()) {
    const auto& detail = member.file_detail();
    const auto& page = detail.scan_partition();
    const auto& exact = page.exact_read_receipts();
    if (!pangrova::lance::closure_profile::legacy(page)) {
      throw std::invalid_argument("Extent-pack partition requires a qualified original reader");
    }
    if (detail.file_format() != proto::FILE_FORMAT_LANCE || !detail.has_scan_partition() ||
        !page.has_accepted_snapshot() || !page.accepted_snapshot().dataset_uri().starts_with("oss://") ||
        !page.has_exact_read_receipts() || !exact.has_manifest() ||
        page.accepted_snapshot().SerializeAsString() != accepted.SerializeAsString() ||
        member.catalog().SerializeAsString() != first.catalog().SerializeAsString() ||
        member.source_id() != admission.source_id() || !partitions.insert(page.partition_id()).second ||
        std::find(exact.physical_projection().begin(), exact.physical_projection().end(),
            "$pangrova$stable_row_id") != exact.physical_projection().end()) {
      throw std::runtime_error("Original OSS tensor stage contains another source or repeated partition");
    }
    ids.push_back(member.split_id());
    consume(exact.manifest().revision());
    for (const auto& object : exact.objects()) consume(object.revision());
  }
  // Exact Java roster parity: SHA-256 of UTF-8 length-framed sorted stable IDs.
  std::sort(ids.begin(), ids.end());
  std::string framed;
  appendLengthPrefixed(framed, "lance-oss-tensor-snapshot-roster-v1");
  for (const auto& id : ids) appendLengthPrefixed(framed, id);
  if (!constantTimeEqual(sha256(framed.data(), framed.size()), admission.selected_split_roster_sha256())) {
    throw std::runtime_error("Original OSS tensor split roster digest differs from its admitted task");
  }
}

// Ordinary typed extent SELECT keeps its own bounded grouping; the legacy
// OSS single-partition and signed tensor routes remain independently closed.
// The exact original task seal covers this entire physical split roster.
void requireTypedExtentScalarGroup(const proto::TaskRequest& request) {
  const auto typed = [](const auto& split) {
    return split.has_file_detail() && split.file_detail().has_scan_partition() &&
        split.file_detail().scan_partition().accepted_snapshot().closure_profile() ==
            proto::LANCE_SOURCE_CLOSURE_PROFILE_EXTENT_PACK;
  };
  if (std::none_of(request.splits().begin(), request.splits().end(), typed)) return;
  if (request.splits_size() > 128 || !typed(request.splits(0)) || request.task_kind() != proto::TASK_KIND_READ ||
      request.has_lance_oss_tensor_snapshot() || request.operator_bindings_size() != 0 ||
      request.execution_options().has_write() || request.resource_grant().object_store_write_bytes() != 0) {
    throw std::invalid_argument("Original typed scalar requires one bounded source-local READ roster");
  }
  const auto& first = request.splits(0);
  const auto& source = first.file_detail().scan_partition();
  const auto& accepted = source.accepted_snapshot();
  const auto& original = source.exact_read_receipts();
  std::unordered_set<uint64_t> partitions;
  uint64_t remaining = request.resource_grant().object_store_read_bytes();
  auto consume = [&](const proto::LanceReadObjectReceipt& receipt) {
    if (!receipt.has_revision() || !receipt.revision().has_size_bytes() || receipt.revision().size_bytes() == 0 ||
        receipt.revision().size_bytes() > remaining) {
      throw std::invalid_argument("Typed scalar roster exceeds its original cumulative task read grant");
    }
    remaining -= receipt.revision().size_bytes();
  };
  for (const auto& split : request.splits()) {
    const auto& partition = split.file_detail().scan_partition();
    // requireProtectedLanceTask already checked this roster against the complete
    // signed network request. Its exact local DATA receipts cannot be mixed with
    // the generic extent role or used to open any Blob attachment.
    if (pangrova::lance::hasSqlRead(source)) {
      if (!typed(split) || !pangrova::lance::hasSqlRead(partition) || partition.has_exact_read_receipts() ||
          !partitions.insert(partition.partition_id()).second) {
        throw std::invalid_argument("Changed signed extent SQL partition");
      }
      const auto purpose = pangrova::lance::sqlReadPurpose(partition);
      const auto mode = pangrova::lance::sqlReadPin(partition)[4];
      if (!((purpose == pangrova::lance::SqlReadPurpose::Protected && mode == 2) ||
            (purpose == pangrova::lance::SqlReadPurpose::Quality && mode == 5))) {
        throw std::invalid_argument("Wrong signed extent SQL purpose");
      }
      pangrova::lance::visitSqlRead(partition, [&](const auto& proof) {
        consume(proof.original_manifest());
        for (const auto& object : proof.original_data()) consume(object);
      });
      continue;
    }
    const auto& receipts = partition.exact_read_receipts();
    if (!typed(split) || !pangrova::lance::closure_profile::extentScalarPartition(partition, true) ||
        split.file_detail().file_format() != proto::FILE_FORMAT_LANCE ||
        partition.accepted_snapshot().SerializeAsString() != accepted.SerializeAsString() ||
        split.catalog().SerializeAsString() != first.catalog().SerializeAsString() ||
        split.source_id() != first.source_id() || !partitions.insert(partition.partition_id()).second ||
        receipts.extent_role_sha256() != original.extent_role_sha256() ||
        receipts.extent_root().SerializeAsString() != original.extent_root().SerializeAsString() ||
        receipts.extent_pack().SerializeAsString() != original.extent_pack().SerializeAsString() ||
        receipts.manifest().SerializeAsString() != original.manifest().SerializeAsString() ||
        receipts.physical_projection_size() != original.physical_projection_size() ||
        !std::equal(receipts.physical_projection().begin(), receipts.physical_projection().end(),
            original.physical_projection().begin())) {
      throw std::invalid_argument("Typed scalar roster contains another accepted source, projection or partition");
    }
    // Each partition independently reopens its manifest and selected carrier.
    // Count repeated immutable objects again rather than assume cache reuse;
    // the original live I/O grant still enforces actual repeated range bytes.
    consume(receipts.manifest());
    for (const auto& object : receipts.objects()) consume(object);
  }
}

executor::TaskExecutorConfig parseFromProto(const proto::TaskRequest& request,
    std::string_view originalAdmissionDigest = {}) {
  requireProtectedLanceTask(request, originalAdmissionDigest);
  requireOriginalOssTensorTask(request, originalAdmissionDigest);
  requireTypedExtentScalarGroup(request);
  validateWorkerCopyInput(request);
  const auto& lanceWrite = request.execution_options().write().output_binding().lance();
  if (request.has_worker_local_retained_file() != lanceWrite.original_input_allocation().has_retained_file() ||
      (request.has_worker_local_retained_file() && (request.task_kind() != proto::TASK_KIND_WRITE ||
          !lanceWrite.has_original_input_task() || request.has_worker_local_copy_input() ||
          request.has_cdc_ingest() || request.splits_size() != 0 || request.exchange_inputs_size() != 0))) {
    throw std::invalid_argument("Retained FILE requires a single original write with private input");
  }
  const auto& attempt = request.attempt();
  if (request.task_kind() == proto::TASK_KIND_UNSPECIFIED) {
    throw std::runtime_error("TaskRequest task_kind is unspecified");
  }
  if (request.task_kind() == proto::TASK_KIND_COMPACT_STAGE ||
      request.has_compaction_stage()) {
    throw std::runtime_error("Compaction stage requires its Worker JVM owner");
  }

  executor::TaskExecutorConfig config;
  config.task_id = attempt.task_id();
  config.query_id = attempt.query_or_job_id();
  config.stage_id = attempt.stage_id();
  config.partition_id = attempt.partition_id();
  config.plan_epoch = attempt.plan_epoch();
  config.attempt_id = attempt.attempt_id();
  config.fencing_token = attempt.fencing_token();
  config.control_epoch = attempt.control_epoch();
  config.owner_id = attempt.execution_owner().owner_id();
  config.owner_incarnation = attempt.execution_owner().owner_incarnation();
  config.owner_fencing_token = attempt.execution_owner().fencing_token();
  config.task_type = static_cast<int32_t>(request.task_kind());
  config.tenant_id = request.security().tenant_id();
  config.principal = request.security().principal();
  config.policy_context_hash = request.security().policy_context_hash();
  const auto [dependency_scope, dependency_version] =
      dependencyFingerprints(request);
  config.dependency_scope_hash = dependency_scope;
  config.dependency_version_hash = dependency_version;
  config.deadline_epoch_ms =
      checkedInt64(request.deadline_epoch_ms(), "deadline_epoch_ms");
  config.substrait_plan.assign(
      request.substrait_plan().begin(), request.substrait_plan().end());

  const bool materializationRead = qualifiedMaterializationRead(request, originalAdmissionDigest);
  const bool managedOssParquetRead = qualifiedManagedOssParquetRead(request, originalAdmissionDigest);
  requireRetainedExportReadBudget(request, managedOssParquetRead);
  for (const auto& local : request.worker_local_storage_bindings()) {
    if (local.has_oss() && local.has_qualified_lance_scalar_read() &&
        (request.splits_size() != 1 || !request.splits(0).file_detail().has_lance_scalar_index())) {
      throw std::invalid_argument("OSS BTree role is exclusive to its original scalar selection");
    }
  }
  requireExternalLanceRead(request, originalAdmissionDigest);
  requireExternalPaimonRead(request, originalAdmissionDigest);
  const bool paimonOssLogicalRead = qualifiedPaimonOssLogicalRead(request, originalAdmissionDigest);
  size_t icebergDependentSplits = 0;
  const auto* icebergEqualityStorage = qualifiedIcebergEqualityRead(
      request, originalAdmissionDigest, icebergDependentSplits);
  config.splits.reserve(request.splits_size());
  std::unordered_set<std::string> split_ids;
  std::unordered_set<std::string> manifest_partitions;
  std::unordered_map<const proto::ObjectStoreExecutionBinding*,
      std::shared_ptr<const facebook::velox::config::ConfigBase>> s3_read_configs;
  std::unordered_map<const proto::ObjectStoreExecutionBinding*,
      std::shared_ptr<const proto::ObjectStoreExecutionBinding>> exact_storage;
  size_t acceptedPaimonMetadataBytes = 0;
  std::unordered_map<std::string, std::string> paimonManifestVersions;
  for (const auto& split : request.splits()) {
    if (!split_ids.emplace(split.split_id()).second) {
      throw std::runtime_error("TaskRequest contains duplicate DataSplit split_id");
    }
    if (split.file_detail().system_table().has_paimon_accepted_snapshot()) {
      const auto& accepted = split.file_detail().system_table().paimon_accepted_snapshot();
      const auto bytes = accepted.has_manifest_revision() ? split.ByteSizeLong() : accepted.snapshot_json().size();
      if (bytes > 4 * 1024 * 1024 - acceptedPaimonMetadataBytes) {
        throw std::runtime_error("Task exceeds its bounded accepted Paimon metadata inventory");
      }
      acceptedPaimonMetadataBytes += bytes;
    }
    auto parsed = parseSplit(split, request, originalAdmissionDigest, paimonOssLogicalRead,
        icebergEqualityStorage != nullptr, managedOssParquetRead, materializationRead);
    const auto& detail = split.file_detail();
    if (detail.system_table().kind() == proto::SystemTableSplitDetail::PAIMON_ACCEPTED_FILES) {
      const auto [entry, added] = paimonManifestVersions.emplace(split.source_id(), split.source_snapshot());
      if (!added && entry->second != split.source_snapshot()) {
        throw std::runtime_error("Paimon manifest task mixes original publications");
      }
      const auto source = pangrova::split::requirePaimonManifestIdentity(split);
      const auto& tenant = request.security().tenant_id();
      const auto& storage = resource::requireWorkerLocalStorage(
          request.worker_local_storage_bindings(), split.catalog(), tenant, source.table_root);
      (void)pangrova::split::requireExactSourceStorageRoute(source, storage, tenant);
      auto [binding, inserted] = exact_storage.try_emplace(&storage);
      if (inserted) binding->second = std::make_shared<const proto::ObjectStoreExecutionBinding>(storage);
      parsed.exact_source = std::make_shared<const pangrova::split::ExactSourceReadContext>(
          split, binding->second, request.deadline_epoch_ms());
    } else if (icebergEqualityStorage && isIcebergEqualityCandidate(split)) {
      parsed.exact_iceberg_equality = pangrova::split::ExactIcebergEqualityReadContext::fromOriginal(
          split, std::make_shared<const proto::ObjectStoreExecutionBinding>(*icebergEqualityStorage),
          request.security().tenant_id(), request.deadline_epoch_ms(), originalAdmissionDigest, icebergDependentSplits);
    } else if (pangrova::split::requiresPaimonExactMorReader(split)) {
      const auto& tenant = request.security().tenant_id();
      const auto& storage = resource::requireWorkerLocalStorage(request.worker_local_storage_bindings(),
          split.catalog(), tenant, split.paimon_exact_table_root());
      auto [binding, inserted] = exact_storage.try_emplace(&storage);
      if (inserted) binding->second = std::make_shared<const proto::ObjectStoreExecutionBinding>(storage);
      parsed.exact_paimon_mor = pangrova::split::ExactPaimonMorReadContext::fromOriginal(
          split, binding->second, tenant, request.deadline_epoch_ms());
    } else if (split.has_iceberg_exact_table_root() || split.has_paimon_exact_table_root()) {
      const auto source = pangrova::split::requireExactSourceIdentity(split);
      const auto& tenant = request.security().tenant_id();
      const auto& storage = resource::requireWorkerLocalStorage(request.worker_local_storage_bindings(),
          split.catalog(), tenant, split.has_external_paimon_read() ? source.uri : source.table_root);
      (void)pangrova::split::requireExactSourceStorageRoute(source, storage, tenant);
      if (pangrova::split::isPaimonMow(split) && detail.physical_file_scan().has_deletion_vector()) {
        const auto vector = pangrova::split::requirePaimonExactDeletionVectorIdentity(split);
        (void)pangrova::split::requireExactSourceStorageRoute(vector, storage, tenant);
      }
      auto [binding, inserted] = exact_storage.try_emplace(&storage);
      if (inserted) binding->second = std::make_shared<const proto::ObjectStoreExecutionBinding>(storage);
      parsed.exact_source = std::make_shared<const pangrova::split::ExactSourceReadContext>(
          split, binding->second, request.deadline_epoch_ms());
    } else if (split.has_catalog() && parsed.file_format != split::FileFormatType::LANCE
        && split::normalizeToS3Uri(parsed.file_path).starts_with("s3://")) {
      const auto& storage = pangrova::resource::requireWorkerLocalStorage(
          request.worker_local_storage_bindings(), split.catalog(), request.security().tenant_id(), parsed.file_path);
      if (parsed.iceberg) {
        for (const auto& deletion : parsed.iceberg->delete_files) {
          pangrova::resource::validateStorageLocation(storage, deletion.file_path);
          if (!deletion.dv_file_path.empty()) {
            pangrova::resource::validateStorageLocation(storage, deletion.dv_file_path);
          }
        }
      }
      if (parsed.paimon) {
        for (const auto& level : parsed.paimon->lsm_levels) {
          for (const auto& file : level.files) {
            pangrova::resource::validateStorageLocation(storage, file.file_path);
          }
        }
      }
      auto [found, inserted] = s3_read_configs.try_emplace(&storage);
      if (inserted) found->second = s3ReadConfig(storage);
      parsed.file_system_config = found->second;
    }
    for (const auto& hint : detail.index_eval_hints()) {
      if (!hint.has_original_revision() && hint.index_root_uri().empty()) continue;
      if (!parsed.exact_source || !parsed.exact_source->storage || originalAdmissionDigest.size() != 32 ||
          request.task_kind() != proto::TASK_KIND_READ || request.execution_options().has_write() ||
          request.deadline_epoch_ms() <= 0 || request.resource_grant().native_memory_bytes() <= 0 ||
          request.resource_grant().object_store_read_bytes() <= 0 ||
          !split.has_exact_source_revision() || detail.has_system_table() ||
          (!managedOssParquetRead && split.exact_source_revision().provider() !=
              proto::ExactObjectRevisionRef::PROVIDER_S3) ||
          hint.original_revision().provider() != split.exact_source_revision().provider() ||
          hint.data_file_path() != parsed.file_path || hint.original_revision().size_bytes() != hint.index_size_bytes()) {
        throw std::invalid_argument("Remote scalar index requires a sealed exact read and its original grant");
      }
      (void)resource::requireRetainedExactObjectRoute(hint.original_revision(), hint.index_file_path(),
          split.catalog(), hint.index_root_uri(), resource::ExactObjectRouteProfile::ScalarIndex,
          *parsed.exact_source->storage, request.security().tenant_id());
    }
    if (parsed.file_format == split::FileFormatType::LANCE) {
      const auto partition_key = split.source_id() + '\0' + split.source_snapshot() + '\0' +
          split.opaque_location() + '\0' + (detail.has_scan_partition()
          ? std::to_string(detail.scan_partition().partition_id())
          : detail.has_lance_scalar_index() ? detail.lance_scalar_index().SerializeAsString()
          : detail.has_lance_official_index() ? detail.lance_official_index().SerializeAsString()
                                             : detail.physical_file_scan().SerializeAsString());
      if (!manifest_partitions.emplace(partition_key).second) {
        throw std::runtime_error("TaskRequest repeats an immutable read unit");
      }
      parsed.storage_binding = pangrova::resource::workerLocalStorage(request.worker_local_storage_bindings(),
          split.catalog(), request.security().tenant_id(), split.opaque_location());
    }
    // Exact MOR validates every data and index receipt in its own task context above.
    if (parsed.paimon.has_value() && !parsed.exact_source && !parsed.exact_paimon_mor) {
      // One original task deadline covers both the direct scan and all of its LSM members.
      parsed.paimon_vector_deadline_epoch_ms = request.deadline_epoch_ms();
      if (parsed.deletion_vector) {
        if (parsed.deletion_vector->has_exact_revision()) {
          throw std::invalid_argument("Paimon ordinary vector cannot use an exact source");
        }
        const auto& storage = resource::requireWorkerLocalStorage(request.worker_local_storage_bindings(),
            split.catalog(), request.security().tenant_id(), parsed.deletion_vector->opaque_location());
        resource::validateStorageLocation(storage, split.opaque_location());
        parsed.storage_binding = storage.SerializeAsString();
      }
      for (const auto& level : detail.paimon().lsm_levels()) {
        for (const auto& file : level.files()) {
          const auto& scan = file.scan();
          if (file.file_format() == proto::FILE_FORMAT_LANCE || scan.has_deletion_vector()) {
            parsed.storage_binding = pangrova::resource::workerLocalStorage(request.worker_local_storage_bindings(),
                split.catalog(), request.security().tenant_id(), file.opaque_location());
            if (scan.has_deletion_vector()) {
              if (scan.deletion_vector().has_exact_revision()) {
                throw std::invalid_argument("Paimon ordinary member cannot use an exact deletion vector");
              }
              pangrova::resource::workerLocalStorage(request.worker_local_storage_bindings(), split.catalog(),
                  request.security().tenant_id(), scan.deletion_vector().opaque_location());
            }
          }
        }
      }
    }
    config.splits.push_back(std::move(parsed));
  }
  config.resource_limit = parseResourceGrant(request.resource_grant());
  applyWorkerCopyInput(request, config);
  validateOperatorBindings(request, config, originalAdmissionDigest);
  validateRuntimeFilterBindings(request, config);
  if (const auto& ordinals = request.build_key_ordinals(); !ordinals.empty()) {
    if (ordinals.size() > executor::TaskExecutorConfig::kMaximumBuildKeyColumns ||
        request.task_kind() != proto::TASK_KIND_READ || !request.execution_options().has_shuffle() ||
        request.execution_options().direct_result_output() || request.exchange_inputs_size() != 0) {
      throw std::invalid_argument("Runtime-filter build keys require a bounded leaf shuffle producer");
    }
    config.build_key_ordinals.reserve(ordinals.size());
    for (const auto ordinal : ordinals) {
      if (ordinal > static_cast<uint32_t>(std::numeric_limits<int32_t>::max()) ||
          (!config.build_key_ordinals.empty() && ordinal <= config.build_key_ordinals.back())) {
        throw std::invalid_argument("Runtime-filter build key ordinals must be sorted and distinct");
      }
      config.build_key_ordinals.push_back(ordinal);
    }
  }
  if (request.has_execution_options()) {
    const auto& options = request.execution_options();
    config.session_properties.insert(
        options.session_properties().begin(),
        options.session_properties().end());
    if (options.has_write()) {
      config.write_config = parseWriteOptions(options.write(), attempt);
      if (config.write_config.physical_output) {
        auto& output = *config.write_config.physical_output;
        output.storage_binding = pangrova::resource::workerLocalStorage(request.worker_local_storage_bindings(),
            output.binding.catalog(), request.security().tenant_id(), output.binding.files(0).opaque_location());
      }
      if (config.write_config.lance_output) {
        const auto& binding = options.write().output_binding().lance();
        auto& output = *config.write_config.lance_output;
        output.storage_binding = pangrova::resource::workerLocalStorage(
            request.worker_local_storage_bindings(), binding.catalog(), request.security().tenant_id(),
            binding.dataset_uri());
        if (output.ordinary_file) {
          const auto& file = binding.ordinary_file();
          const auto count = file.data_uris_size() == 0 ? 1ULL : static_cast<uint64_t>(file.data_uris_size());
          const auto stageBytes = file.maximum_file_bytes() * count;
          const auto total = stageBytes + file.maximum_transaction_bytes();
          const auto readBytes = total + (file.has_base_manifest() ? file.base_manifest().revision().size_bytes() : 0);
          // The cache has drained before metadata construction. Bound the
          // two small SDK/control buffers and one verification window by the
          // same existing task grant as the encoder.
          const auto metadataMemory = 2 * file.maximum_transaction_bytes() + 64 * 1024;
          proto::ObjectStoreExecutionBinding storage;
          if (!storage.ParseFromString(output.storage_binding)) {
            throw std::invalid_argument("Ordinary initial output lacks its admitted local route");
          }
          const auto provider = pangrova::resource::ordinaryFileProvider(storage);
          const auto scope = pangrova::resource::originalOrdinaryFileScope(binding, storage, request.security().tenant_id());
          const auto deliveryMemory = provider == proto::ExactObjectRevisionRef::PROVIDER_S3
              ? file.maximum_file_bytes() + metadataMemory : metadataMemory;
          if (file.has_base_manifest() && file.base_manifest().revision().scope_sha256() != scope) {
            throw std::invalid_argument("Ordinary APPEND base differs from its original local scope");
          }
          if (request.task_kind() != proto::TASK_KIND_WRITE ||
              config.resource_limit.max_spill_bytes <= 0 || config.resource_limit.max_memory_bytes <= 0 ||
              config.resource_limit.max_object_store_read_bytes <= 0 ||
              config.resource_limit.max_object_store_write_bytes <= 0 ||
              static_cast<uint64_t>(config.resource_limit.max_spill_bytes) < stageBytes ||
              static_cast<uint64_t>(config.resource_limit.max_memory_bytes) <
                  std::max(file.writer_cache_bytes(), deliveryMemory) ||
              static_cast<uint64_t>(config.resource_limit.max_object_store_read_bytes) < readBytes ||
              static_cast<uint64_t>(config.resource_limit.max_object_store_write_bytes) < total) {
            throw std::invalid_argument("Ordinary initial output lacks its original Worker-local write grant");
          }
        }
        if (output.original_input) {
          if (request.has_worker_local_retained_file()) bindRetainedFile(request, config);
          const auto& original = *output.original_input;
          const auto& input = original.original_input_allocation();
          const auto& issued = original.original_input_task();
          const auto& authority = issued.storage_authority();
          if (original.has_base_snapshot() &&
              original.base_snapshot().closure_profile() == proto::LANCE_SOURCE_CLOSURE_PROFILE_EXTENT_PACK &&
              original.base_snapshot().tenant_id() != request.security().tenant_id()) {
            throw std::invalid_argument("Extent-pack Arrow APPEND differs from its original tenant");
          }
          if (request.task_kind() != proto::TASK_KIND_WRITE || config.resource_limit.max_object_store_write_bytes <= 0 ||
              config.resource_limit.max_spill_bytes <= 0 ||
              static_cast<uint64_t>(config.resource_limit.max_spill_bytes) < input.maximum_total_bytes() ||
              static_cast<uint64_t>(config.resource_limit.max_object_store_write_bytes) < input.maximum_total_bytes()) {
            throw std::invalid_argument("Original Arrow producer requires its local task resource grant");
          }
          // The ordinary Java output gate is still closed. An actual private
          // host must supply its authenticated Worker-local catalog settings.
          for (const auto& uri : issued.object_uris()) {
            const auto& local = pangrova::resource::requireWorkerLocalStorage(
                request.worker_local_storage_bindings(), authority.catalog(), request.security().tenant_id(), uri);
            if (pangrova::resource::isQualifiedOssArtifact(authority)) {
              const auto bytes = issued.SerializeAsString();
              const pangrova::resource::OriginalOssBlobRoute route{original.dataset_uri(),
                  sha256(bytes.data(), bytes.size()), proto::QualifiedLanceOssBlobWrite::ORIGINAL_INPUT, authority};
              (void)pangrova::resource::requireOriginalOssBlobRoute(route, uri, local, request.security().tenant_id());
              if (original.has_base_snapshot() && (original.base_snapshot().tenant_id() != request.security().tenant_id() ||
                  original.base_snapshot().exact_revision_scope_sha256() !=
                      local.qualified_lance_oss_blob_write().scope_sha256())) {
                throw std::invalid_argument("Original OSS Blob task differs from its accepted parent scope");
              }
            } else {
              constexpr auto provider = proto::ExactObjectRevisionRef::PROVIDER_S3;
              const auto location = pangrova::resource::requireExactObjectLocation(provider, uri, false);
              pangrova::resource::requireExactObjectRoute({provider, uri, std::string(location.second),
                  authority.exact_revision_scope_sha256(), authority.catalog().SerializeAsString(), authority.root_uri(),
                  pangrova::resource::ExactObjectRouteProfile::ArtifactGeneration},
                  local, request.security().tenant_id());
            }
          }
        }
      }
    }
    if (options.has_shuffle()) {
      if (!request.has_resource_grant() ||
          config.resource_limit.max_shuffle_buffer_bytes <
          static_cast<int64_t>(pangrova::shuffle::kCanonicalShuffleBatchBytes +
                               sizeof(folly::IOBuf) + 128)) {
        throw std::runtime_error(
            "Shuffle task requires a complete positive buffer byte grant");
      }
      parseShuffleOptions(options.shuffle(), attempt, config);
    }
    config.is_result_task = options.direct_result_output();
    if (config.is_result_task && config.resource_limit.max_shuffle_buffer_bytes <= 0) {
      throw std::runtime_error(
          "Serialized output requires a positive serialized-buffer grant");
    }
  }
  config.training_read_admitted =
      request.task_kind() == proto::TASK_KIND_READ && config.is_result_task &&
      !request.execution_options().has_write() && !request.execution_options().has_shuffle() &&
      request.splits_size() == 0 && request.operator_bindings_size() == 0 &&
      request.exchange_inputs_size() == 0 && request.initial_runtime_filters_size() == 0 &&
      request.build_key_ordinals_size() == 0 && !request.has_cdc_ingest() &&
      !request.has_worker_local_copy_input() &&
      config.resource_limit.max_object_store_read_bytes > 0 &&
      config.resource_limit.max_memory_bytes > 0;
  if (config.training_read_admitted && !request.has_worker_local_generated_input_witness_read()) {
    substrait::Plan plan;
    proto::RelationDetailEnvelope envelope;
    if (plan.ParseFromString(request.substrait_plan()) && plan.relations_size() == 1 &&
        plan.relations(0).has_root() && plan.relations(0).root().input().has_extension_leaf() &&
        plan.relations(0).root().input().extension_leaf().detail().UnpackTo(&envelope) &&
        envelope.has_generated_input_witness_read()) {
      throw std::invalid_argument("Generated input witness read has no original Worker-local qualification");
    }
  }
  if (request.has_worker_local_generated_input_witness_read()) {
    substrait::Plan plan;
    proto::RelationDetailEnvelope envelope;
    const bool direct = plan.ParseFromString(request.substrait_plan()) &&
        plan.relations_size() == 1 && plan.relations(0).has_root() &&
        plan.relations(0).root().input().has_extension_leaf() &&
        !plan.relations(0).root().input().extension_leaf().has_common() &&
        plan.relations(0).root().input().extension_leaf().detail().UnpackTo(&envelope) &&
        envelope.schema_version() == 1 && envelope.has_generated_input_witness_read();
    const auto& marker = request.worker_local_generated_input_witness_read();
    const auto& grant = request.resource_grant();
    if (!direct || !config.training_read_admitted || !attempt.has_worker_execution_identity() ||
        attempt.stage_id() != 0 || attempt.partition_id() != 0 ||
        request.has_worker_local_retained_file() ||
        request.has_function_requirements() || request.has_copy_source_staging_command_sha256() ||
        request.has_lance_oss_tensor_snapshot() || request.schema_descriptors_size() != 0 ||
        request.result_column_types_size() != 0 || !request.execution_options().session_properties().empty() ||
        grant.object_store_write_bytes() != 0 || grant.shuffle_send_bytes() != 0 ||
        grant.shuffle_receive_bytes() != 0 || grant.provider_concurrency() != 0 ||
        grant.provider_attempts() != 0 || grant.provider_items() != 0 ||
        grant.provider_request_bytes() != 0 || grant.provider_response_bytes() != 0 || grant.media_bytes() != 0 ||
        !marker.GetReflection()->GetUnknownFields(marker).empty() || originalAdmissionDigest.size() != 32 ||
        !constantTimeEqual(marker.task_sha256(), std::string(originalAdmissionDigest))) {
      throw std::invalid_argument("Generated input witness requires its independently admitted current direct task");
    }
    const auto& read = envelope.generated_input_witness_read();
    const auto wire = read.SerializeAsString();
    const auto& expected = artifact::generatedInputWitnessReadSchema();
    const auto& root = plan.relations(0).root();
    if (root.names_size() != expected.names_size() ||
        !std::equal(root.names().begin(), root.names().end(), expected.names().begin()) ||
        !constantTimeEqual(marker.detail_sha256(), sha256(wire.data(), wire.size())) ||
        marker.row_count() != read.row_count() || marker.object_read_bytes() != read.object_read_bytes() ||
        grant.fill_keys() != read.row_count() || grant.object_store_read_bytes() != read.object_read_bytes()) {
      throw std::invalid_argument("Generated input witness differs from its original exact proof or resource grant");
    }
    if (read.artifact().has_original_generated_values_storage()) {
      const auto& authority = read.artifact().original_generated_values_storage();
      if (request.worker_local_storage_bindings_size() != 1 ||
          marker.original_generation_root() != authority.root_uri() ||
          marker.original_remote_scope_sha256().size() != 32 ||
          !constantTimeEqual(marker.original_remote_scope_sha256(), authority.exact_revision_scope_sha256())) {
        throw std::invalid_argument("Generated input witness lacks the original versioned private route");
      }
      const auto provider = resource::qualifiedArtifactProvider(authority);
      const auto& local = resource::requireWorkerLocalStorage(request.worker_local_storage_bindings(),
          authority.catalog(), config.tenant_id, authority.root_uri());
      proto::ObjectStoreExecutionBinding plain;
      *plain.mutable_catalog() = local.catalog();
      plain.set_warehouse_uri(local.warehouse_uri());
      plain.set_tenant_id(local.tenant_id());
      if (local.has_s3()) *plain.mutable_s3() = local.s3();
      if (local.has_oss()) *plain.mutable_oss() = local.oss();
      if (local.has_s3() != (provider == proto::ExactObjectRevisionRef::PROVIDER_S3) ||
          local.has_oss() != (provider == proto::ExactObjectRevisionRef::PROVIDER_OSS) ||
          plain.SerializeAsString() != local.SerializeAsString()) {
        throw std::invalid_argument("Generated input witness cannot borrow any ordinary Worker-local role");
      }
      config.generated_input_witness_storage = local.SerializeAsString();
    } else if (request.worker_local_storage_bindings_size() != 0 ||
               !marker.original_remote_scope_sha256().empty()) {
      throw std::invalid_argument("Generated input witness local mode cannot borrow remote storage");
    }
    artifact::requireGeneratedInputWitnessRead(read, marker.original_generation_root(), config.tenant_id);
    config.generated_input_witness_root = marker.original_generation_root();
    config.training_read_admitted = false;
  }
  if (config.training_read_admitted && request.worker_local_storage_bindings_size() > 0) {
    substrait::Plan plan;
    if (!plan.ParseFromString(request.substrait_plan())) {
      throw std::runtime_error("Invalid Native result plan");
    }
    proto::RelationDetailEnvelope envelope;
    const bool direct_leaf = plan.relations_size() == 1 && plan.relations(0).has_root() &&
        plan.relations(0).root().input().has_extension_leaf() &&
        plan.relations(0).root().input().extension_leaf().detail().UnpackTo(&envelope);
    if (direct_leaf && envelope.has_training_read() && envelope.training_read().has_storage_authority()) {
      const auto& read = envelope.training_read();
      for (const auto& range : read.object_ranges()) {
        auto resolved = resource::resolveArtifactStorage(request.worker_local_storage_bindings(),
            read.storage_authority(), request.security().tenant_id(),
            range.object().opaque_uri(), false);
        if (!config.training_read_storage_binding.empty() &&
            config.training_read_storage_binding != resolved) {
          throw std::runtime_error("Training read spans incompatible storage authorities");
        }
        config.training_read_storage_binding = std::move(resolved);
      }
    } else if (direct_leaf && envelope.has_retained_blob_read()) {
      config.training_read_admitted = false;
      if (request.worker_local_storage_bindings_size() != 1) {
        throw std::invalid_argument("Retained Blob task requires one Worker-local deployment");
      }
      const auto& root = plan.relations(0).root();
      const auto& read = envelope.retained_blob_read();
      const auto& selection = read.selection();
      const auto& snapshot = selection.accepted_snapshot();
      if (!pangrova::lance::closure_profile::legacy(selection) &&
          !pangrova::lance::closure_profile::extentSelection(selection)) {
        throw std::invalid_argument("Extent-pack Blob selection requires a qualified original reader");
      }
      if (pangrova::lance::closure_profile::extentSelection(selection)
              ? read.has_payload() != read.has_payload_member_proof() || read.extent_role_sha256().size() != 32 ||
                  read.extent_role_sha256() != selection.extent_role_sha256()
              : read.has_payload_member_proof() || !read.extent_role_sha256().empty()) {
        throw std::invalid_argument("Retained Blob payload lacks its original selected member proof");
      }
      const auto& task_grant = request.resource_grant();
      const auto& expected = lance::retainedBlobResultSchema();
      const bool oss = snapshot.dataset_uri().starts_with("oss://");
      if (envelope.schema_version() != 1 || root.input().extension_leaf().has_common() ||
          root.names_size() != expected.names_size() ||
          !std::equal(root.names().begin(), root.names().end(), expected.names().begin()) ||
          read.output_schema().SerializeAsString() != expected.SerializeAsString() ||
          request.result_column_types_size() != 0 || attempt.stage_id() != 0 || attempt.partition_id() != 0 ||
          !attempt.has_worker_execution_identity() || !snapshot.has_catalog() ||
          (!oss && !snapshot.dataset_uri().starts_with("s3://")) ||
          snapshot.tenant_id() != request.security().tenant_id() ||
          selection.object_read_budget_bytes() != task_grant.object_store_read_bytes() ||
          task_grant.object_store_write_bytes() != 0 || task_grant.shuffle_send_bytes() != 0 ||
          task_grant.shuffle_receive_bytes() != 0 || task_grant.native_memory_bytes() <= read.range_length() ||
          task_grant.shuffle_buffer_bytes() <= read.range_length()) {
        throw std::invalid_argument("Retained Blob task differs from the original direct Worker output");
      }
      const auto& local = resource::requireWorkerLocalStorage(
          request.worker_local_storage_bindings(), snapshot.catalog(), snapshot.tenant_id(), snapshot.dataset_uri());
      const auto& marker = local.qualified_lance_retained_blob_result();
      const auto wire = read.SerializeAsString();
      const auto detailDigest = sha256(wire.data(), wire.size());
      if (!local.has_qualified_lance_retained_blob_result() || local.has_oss() != oss || local.has_s3() == oss ||
          local.has_ordinary_oss_write_policy() || local.has_qualified_lance_oss_blob_write() ||
          local.has_qualified_lance_oss_blob_read() || local.has_qualified_lance_oss_selected_read() ||
          local.has_qualified_lance_realtime_history_read() || local.has_qualified_lance_scalar_read() ||
          local.has_qualified_lance_official_index_read() || local.has_qualified_paimon_oss_logical_read() ||
          local.has_qualified_iceberg_equality_read() || local.has_qualified_generated_value_output() ||
          local.has_qualified_native_index_output() ||
          local.qualified_native_index_reads_size() != 0 ||
          marker.has_oss_read_scope() != oss || !marker.GetReflection()->GetUnknownFields(marker).empty() ||
          (oss && (marker.oss_read_scope().enrolled_worker_id().empty() ||
              marker.oss_read_scope().enrolled_worker_id().size() > 128 ||
              !marker.oss_read_scope().GetReflection()->GetUnknownFields(marker.oss_read_scope()).empty())) ||
          originalAdmissionDigest.size() != 32 ||
          !constantTimeEqual(marker.task_sha256(), std::string(originalAdmissionDigest)) ||
          !constantTimeEqual(marker.detail_sha256(), detailDigest) ||
          marker.dataset_manifest_sha256().size() != 32 ||
          !constantTimeEqual(marker.dataset_manifest_sha256(), read.dataset_manifest_sha256()) ||
          marker.exact_revision_scope_sha256().size() != 32 ||
          !constantTimeEqual(marker.exact_revision_scope_sha256(), snapshot.exact_revision_scope_sha256())) {
        throw std::invalid_argument("Retained Blob result has no original, qualified Worker-local read proof");
      }
      config.retained_blob_read_storage_binding = resource::workerLocalStorage(
          request.worker_local_storage_bindings(), snapshot.catalog(), snapshot.tenant_id(), snapshot.dataset_uri());
      if (config.retained_blob_read_storage_binding.empty()) {
        throw std::invalid_argument("Retained Blob task has no matching local deployment");
      }
    }
  }
  if (request.result_column_types_size() > 0 && !config.is_result_task) {
    throw std::runtime_error(
        "Result column logical types require direct result output");
  }
  std::unordered_set<uint32_t> result_indices;
  for (const auto& column : request.result_column_types()) {
    if (!result_indices.emplace(column.column_index()).second) {
      throw std::runtime_error("Duplicate result column logical type index");
    }
    if (!column.has_logical_type()) {
      throw std::runtime_error("Result column has no logical type");
    }
    const auto dimension =
        pangrova::capability::requireStorageVectorDimension(column.logical_type());
    config.result_column_types.push_back(
        {column.column_index(), dimension, column.logical_type()});
  }
  config.callback_context = serializeCallbackContext(request);
  return config;
}

}  // namespace

executor::TaskExecutorConfig parseTaskConfig(
    const std::vector<uint8_t>& data) {
  return parseFromProto(parseTaskRequest(data));
}

protocol::v2::TaskRequest parseTaskRequest(const std::vector<uint8_t>& data) {
  if (data.empty()) {
    throw std::runtime_error("TaskRequest payload must not be empty");
  }
  proto::TaskRequest request;
  if (data.size() > static_cast<size_t>(std::numeric_limits<int>::max()) ||
      !request.ParseFromArray(data.data(), static_cast<int>(data.size()))) {
    throw std::runtime_error("Failed to parse canonical v2 TaskRequest");
  }
  if (!request.has_protocol() || !request.has_attempt() ||
      !request.GetReflection()->GetUnknownFields(request).empty()) {
    throw std::runtime_error("TaskRequest requires known protocol and attempt identity");
  }
  validateWorkerCopyInput(request);
  const auto& lanceWrite = request.execution_options().write().output_binding().lance();
  if (request.has_worker_local_retained_file() != lanceWrite.original_input_allocation().has_retained_file() ||
      (request.has_worker_local_retained_file() && (request.task_kind() != proto::TASK_KIND_WRITE ||
          !lanceWrite.has_original_input_task() || request.has_worker_local_copy_input() ||
          request.has_cdc_ingest() || request.splits_size() != 0 || request.exchange_inputs_size() != 0))) {
    throw std::invalid_argument("Retained FILE requires a single original write with private input");
  }
  validateProtocol(request.protocol());
  validatePlanChecksum(request);
  validateCallbackAuthority(request);
  return request;
}

executor::TaskExecutorConfig taskConfigFromRequest(const proto::TaskRequest& request,
    std::string_view originalAdmissionDigest) {
  return parseFromProto(request, originalAdmissionDigest);
}

void validateCreationIdentity(const proto::ExecutorCreationRecoveryRequest& identity) {
  const auto& seal = identity.admission_seal();
  const auto& checksum = seal.canonical_request_checksum();
  if (!identity.has_admission_seal() || !identity.has_security() ||
      !seal.has_protocol() || !seal.has_attempt() || !seal.has_canonical_request_checksum() ||
      !identity.GetReflection()->GetUnknownFields(identity).empty() ||
      !seal.GetReflection()->GetUnknownFields(seal).empty() ||
      !checksum.GetReflection()->GetUnknownFields(checksum).empty() ||
      checksum.algorithm() != proto::Checksum::ALGORITHM_SHA256 || checksum.digest().size() != 32) {
    throw std::runtime_error("Creation recovery requires exact canonical identity and SHA-256");
  }
  validateProtocol(seal.protocol());
  proto::TaskRequest authority;
  *authority.mutable_attempt() = seal.attempt();
  *authority.mutable_security() = identity.security();
  authority.set_deadline_epoch_ms(seal.deadline_epoch_ms());
  validateCallbackAuthority(authority);
}

}  // namespace pangrova::jni
