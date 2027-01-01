#include <type_traits>
#include "lance/LanceClosureProfile.h"
#include "lance/LanceDatasetPublication.h"
#include "lance/RetainedBlobWindowPlan.h"
#include "lance/LanceBlobCandidateVersion.h"
#include "lance/LanceOssBlobRead.h"
#include "lance/LanceStorageContext.h"

#include <algorithm>
#include <chrono>
#include <charconv>
#include <cctype>
#include <limits>
#include <set>
#include <stdexcept>
#include <string>
#include <unordered_set>
#include <vector>

#include <openssl/crypto.h>
#include <openssl/evp.h>

#include "google/protobuf/io/coded_stream.h"
#include "google/protobuf/io/zero_copy_stream_impl_lite.h"
#include "google/protobuf/descriptor.h"
#include "google/protobuf/unknown_field_set.h"
#include "lance_c_ffi.h"
#include "engine/observability/PangrovaLog.h"
#include "engine/resource/BoundedCallVersionReader.h"
#include "engine/resource/ExactRangePlan.h"
#include "engine/resource/TaskObjectReadBudget.h"
#include "lance/LanceRetainedS3Reader.h"
#include "lance/LanceOriginalReadOwners.h"
#include "pangrova/protocol/v2/runtime.pb.h"
#include "pangrova/protocol/v2/plan_extension.pb.h"

namespace pangrova::lance {
namespace {
namespace proto = protocol::v2;
constexpr size_t kMaxMetadataBytes = 16 * 1024 * 1024;
constexpr size_t kMaxFragmentBytes = 64 * 1024;
constexpr uint64_t kMaxTransactionBytes = 64 * 1024 * 1024;
constexpr int kMaxFragments = 4096;

void require(bool condition, const char* message) {
  if (!condition) throw std::invalid_argument(message);
}

bool text(const std::string& value, size_t maximum = 4096) {
  return !value.empty() && value.size() <= maximum &&
      std::any_of(value.begin(), value.end(), [](unsigned char ch) {
        return !std::isspace(ch);
      }) && std::none_of(value.begin(), value.end(), [](unsigned char ch) {
        return ch < 32 || ch == 127;
      });
}

void validateDeadline(uint64_t deadline) {
  const auto now = std::chrono::duration_cast<std::chrono::milliseconds>(
      std::chrono::system_clock::now().time_since_epoch()).count();
  require(deadline > static_cast<uint64_t>(now),
          "Dataset control deadline is missing or expired");
}

bool checksum(const proto::Checksum& value) {
  return value.algorithm() == proto::Checksum::ALGORITHM_SHA256 &&
      value.digest().size() == 32;
}

std::string sha256(const std::string& input) {
  std::array<unsigned char, 32> digest{};
  unsigned int size = 0;
  if (EVP_Digest(input.data(), input.size(), digest.data(), &size,
                 EVP_sha256(), nullptr) != 1 || size != digest.size()) {
    throw std::runtime_error("Dataset metadata SHA-256 calculation failed");
  }
  return {reinterpret_cast<const char*>(digest.data()), digest.size()};
}

bool equal(const std::string& left, const std::string& right) {
  return left.size() == right.size() &&
      CRYPTO_memcmp(left.data(), right.data(), left.size()) == 0;
}

std::string hex(const std::string& bytes) {
  constexpr char digits[] = "0123456789abcdef";
  std::string result;
  result.reserve(bytes.size() * 2);
  for (unsigned char byte : bytes) {
    result.push_back(digits[byte >> 4]);
    result.push_back(digits[byte & 15]);
  }
  return result;
}

std::string canonical(const google::protobuf::Message& message) {
  require(message.ByteSizeLong() <= kMaxMetadataBytes,
          "Dataset metadata exceeds the 16 MiB limit");
  std::string bytes(message.ByteSizeLong(), '\0');
  google::protobuf::io::ArrayOutputStream output(bytes.data(), bytes.size());
  google::protobuf::io::CodedOutputStream coded(&output);
  coded.SetSerializationDeterministic(true);
  if (!message.SerializeToCodedStream(&coded) || coded.HadError()) {
    throw std::runtime_error("Dataset metadata serialization failed");
  }
  return bytes;
}

void validateKnownFields(const google::protobuf::Message& message) {
  const auto* reflection = message.GetReflection();
  require(reflection->GetUnknownFields(message).empty(),
      "Dataset control metadata contains fields outside the canonical protocol epoch");
  std::vector<const google::protobuf::FieldDescriptor*> fields;
  reflection->ListFields(message, &fields);
  for (const auto* field : fields) {
    if (field->cpp_type() != google::protobuf::FieldDescriptor::CPPTYPE_MESSAGE) continue;
    if (field->is_repeated()) {
      for (int index = 0; index < reflection->FieldSize(message, field); ++index) {
        validateKnownFields(reflection->GetRepeatedMessage(message, field, index));
      }
    } else {
      validateKnownFields(reflection->GetMessage(message, field));
    }
  }
}

void validateCatalog(const proto::CatalogExecutionBinding& catalog) {
  require(text(catalog.catalog_name()) && text(catalog.connector_provider()) &&
      text(catalog.catalog_incarnation_id()) && catalog.catalog_revision() != 0 &&
      checksum(catalog.configuration_fingerprint()),
      "Dataset control requires an exact catalog deployment");
}

void validateSecurity(const proto::SecurityContext& security) {
  require(text(security.tenant_id()) && text(security.principal()),
      "Dataset control requires a tenant and principal");
}

bool relativePrefix(const std::string& prefix) {
  if (!text(prefix, 2048) || prefix.front() == '/' || prefix.back() == '/') return false;
  size_t start = 0;
  while (start < prefix.size()) {
    const auto end = prefix.find('/', start);
    const auto segment = prefix.substr(start, end == std::string::npos
        ? std::string::npos : end - start);
    if (segment.empty() || segment == "." || segment == ".." ||
        !std::all_of(segment.begin(), segment.end(), [](unsigned char ch) {
          return (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') ||
              (ch >= '0' && ch <= '9') || ch == '-' || ch == '_' || ch == '.' || ch == '=';
        })) return false;
    if (end == std::string::npos) break;
    start = end + 1;
  }
  return true;
}

void validateOwner(const proto::ExecutionOwnerIdentity& owner) {
  require(text(owner.owner_id()) && text(owner.owner_incarnation()) &&
      owner.fencing_token() != 0, "Dataset publication requires a fenced execution owner");
}

void validateAllocation(const proto::LanceWriteBinding& binding) {
  validateCatalog(binding.catalog());
  require(text(binding.dataset_uri(), 8192) && text(binding.write_id()) &&
      text(binding.generation()) && relativePrefix(binding.allocation_staging_prefix()) &&
      binding.transaction_staging_prefix() == binding.allocation_staging_prefix() &&
      checksum(binding.schema_fence_sha256()),
      "Dataset publication requires the original connector allocation");
  require(binding.operation() == proto::LANCE_WRITE_OPERATION_CREATE ||
      binding.operation() == proto::LANCE_WRITE_OPERATION_APPEND ||
      binding.operation() == proto::LANCE_WRITE_OPERATION_OVERWRITE,
      "Dataset publication operation is invalid");
  require((binding.operation() == proto::LANCE_WRITE_OPERATION_CREATE) ==
      (binding.expected_read_version() == 0), "Dataset publication base version is invalid");
  require(binding.expected_read_version() < std::numeric_limits<uint64_t>::max(),
      "Dataset publication base version cannot advance");
  const auto& handle = binding.output_handle();
  require(text(handle.type_url()) && handle.codec_version() > 0 &&
      !handle.payload().empty() && handle.payload().size() <= kMaxMetadataBytes &&
      checksum(handle.payload_checksum()) &&
      equal(sha256(handle.payload()), handle.payload_checksum().digest()) &&
      binding.write_column_names_size() > 0 && binding.write_column_names_size() <= 4096 &&
      handle.write_column_names_size() == binding.write_column_names_size(),
      "Dataset allocation requires its exact checksummed output handle");
  std::unordered_set<std::string> names;
  for (int index = 0; index < binding.write_column_names_size(); ++index) {
    const auto& name = binding.write_column_names(index);
    require(text(name) && name == handle.write_column_names(index) &&
        names.insert(name).second, "Dataset allocation write columns are inconsistent");
  }
}

void validateAttempt(const proto::TaskAttemptId& attempt,
                     const proto::PrepareDistributedWriteRequest& request) {
  require(attempt.query_or_job_id() == request.execution_id() &&
      text(attempt.task_id()) && attempt.stage_id() >= 0 && attempt.partition_id() >= 0 &&
      attempt.plan_epoch() > 0 && attempt.fencing_token() > 0 &&
      attempt.control_epoch() > 0 && attempt.control_epoch() <= request.control_epoch() &&
      attempt.has_execution_owner() &&
      equal(canonical(attempt.execution_owner()), canonical(request.intent_execution_owner())),
      "Dataset winner attempt differs from the execution owner/control fence");
}

std::string validateFragment(const proto::DistributedWriteFragment& winner,
                            const proto::PrepareDistributedWriteRequest& request) {
  const auto& binding = request.output_binding().lance();
  validateAttempt(winner.task_attempt(), request);
  require(!winner.commit_metadata().empty() && winner.commit_metadata().size() <= kMaxFragmentBytes &&
      checksum(winner.sha256()) &&
      equal(sha256(winner.commit_metadata()), winner.sha256().digest()),
      "Dataset winner commit metadata is missing, oversized or has an invalid SHA-256");
  proto::LanceWriteFragment fragment;
  require(fragment.ParseFromString(winner.commit_metadata()) &&
      fragment.GetReflection()->GetUnknownFields(fragment).empty() &&
      equal(canonical(fragment), winner.commit_metadata()),
      "Dataset winner commit metadata is not canonical LanceWriteFragment");
  validateKnownFields(fragment);
  require(fragment.contract_version() == 2 && fragment.dataset_uri() == binding.dataset_uri() &&
      fragment.write_id() == binding.write_id() && fragment.operation() == binding.operation() &&
      fragment.read_version() == binding.expected_read_version() &&
      equal(fragment.schema_fence_sha256(), binding.schema_fence_sha256().digest()) &&
      equal(canonical(fragment.task_attempt()), canonical(winner.task_attempt())),
      "Dataset winner metadata differs from its allocation or exact attempt");
  const auto prefix = binding.allocation_staging_prefix() +
      "/attempt-" + hex(sha256(canonical(winner.task_attempt())));
  const auto& transaction = fragment.transaction();
  require(checksum(transaction.sha256()) && transaction.size_bytes() > 0 &&
      transaction.size_bytes() <= kMaxTransactionBytes &&
      transaction.tenant_id() == request.security().tenant_id() &&
      transaction.generation() == binding.generation() && transaction.write_id() == binding.write_id() &&
      equal(canonical(transaction.task_attempt()), canonical(winner.task_attempt())) &&
      transaction.relative_object_key() == prefix +
          "/transaction-" + hex(transaction.sha256().digest()) + ".pb",
      "Dataset transaction reference violates its tenant/generation/attempt namespace");
  return prefix;
}

std::vector<std::string> validatePublication(const proto::PrepareDistributedWriteRequest& request) {
  validateKnownFields(request);
  require(request.invocation_id().size() == 32 && std::all_of(request.invocation_id().begin(),
      request.invocation_id().end(), [](char value) { return (value >= '0' && value <= '9') || (value >= 'a' && value <= 'f'); }),
      "Dataset preparation requires its durable invocation nonce");
  validateSecurity(request.security());
  validateOwner(request.execution_owner());
  validateOwner(request.intent_execution_owner());
  const auto& authority = request.execution_owner();
  const auto& intent_owner = request.intent_execution_owner();
  require(authority.fencing_token() >= intent_owner.fencing_token() &&
      (authority.fencing_token() != intent_owner.fencing_token() ||
       equal(canonical(authority), canonical(intent_owner))),
      "Dataset current execution authority is older than or conflicts with the durable intent");
  validateDeadline(request.deadline_epoch_ms());
  require(request.has_output_binding() && request.output_binding().has_lance() &&
      text(request.execution_id()) && text(request.commit_fingerprint()) && request.control_epoch() > 0 &&
      request.ByteSizeLong() <= kMaxMetadataBytes && request.fragments_size() > 0 &&
      request.fragments_size() <= kMaxFragments, "Dataset publication request is incomplete or oversized");
  validateAllocation(request.output_binding().lance());
  const auto& reservation = request.reservation();
  const auto& binding = request.output_binding().lance();
  require(request.has_reservation() && text(reservation.table_id()) && reservation.table_generation() > 0 &&
      reservation.tenant_id() == request.security().tenant_id() && request.commit_fingerprint().size() == 64 &&
      std::all_of(request.commit_fingerprint().begin(), request.commit_fingerprint().end(), [](unsigned char ch) {
        return (ch >= '0' && ch <= '9') || (ch >= 'a' && ch <= 'f');
      }) && reservation.manifest_relative_path() == "_pangrova/prepared/" + request.commit_fingerprint() + ".manifest" &&
      reservation.has_base_snapshot() == binding.has_base_snapshot() &&
      (binding.expected_read_version() == 0) == !binding.has_base_snapshot() &&
      (!binding.has_base_snapshot() || canonical(reservation.base_snapshot()) == canonical(binding.base_snapshot())) &&
      request.object_page_size() == 512 && request.object_page_index() < 4096 &&
      ((request.object_page_index() == 0) == request.after_object_path().empty()),
      "Dataset preparation requires its exact reservation, accepted base and bounded page cursor");
  std::set<std::pair<int32_t, int32_t>> partitions;
  std::unordered_set<std::string> tasks;
  std::vector<std::string> prefixes;
  prefixes.reserve(request.fragments_size());
  uint64_t plan_epoch = 0;
  for (const auto& winner : request.fragments()) {
    const auto& attempt = winner.task_attempt();
    require(partitions.emplace(attempt.stage_id(), attempt.partition_id()).second &&
        tasks.emplace(attempt.task_id()).second &&
        (plan_epoch == 0 || attempt.plan_epoch() == plan_epoch),
        "Dataset publication repeats a winner or mixes plan epochs");
    plan_epoch = attempt.plan_epoch();
    prefixes.push_back(validateFragment(winner, request));
  }
  return prefixes;
}

// The Worker compares selected object paths in UTF-16 code-unit order, so the
// same ordering is enforced here rather than a byte-wise approximation.
std::u16string utf16(const std::string& value) {
  std::u16string units;
  units.reserve(value.size());
  size_t index = 0;
  while (index < value.size()) {
    const auto lead = static_cast<unsigned char>(value[index]);
    size_t extra = 0;
    uint32_t code = lead;
    if (lead >= 0xF0) { extra = 3; code = lead & 0x07u; }
    else if (lead >= 0xE0) { extra = 2; code = lead & 0x0Fu; }
    else if (lead >= 0xC0) { extra = 1; code = lead & 0x1Fu; }
    else if (lead >= 0x80) { throw std::invalid_argument("Selected object path is not valid UTF-8"); }
    if (index + extra >= value.size()) {
      throw std::invalid_argument("Selected object path is not valid UTF-8");
    }
    for (size_t offset = 1; offset <= extra; ++offset) {
      const auto continuation = static_cast<unsigned char>(value[index + offset]);
      if ((continuation & 0xC0) != 0x80) {
        throw std::invalid_argument("Selected object path is not valid UTF-8");
      }
      code = (code << 6) | (continuation & 0x3Fu);
    }
    index += extra + 1;
    if (code >= 0x10000) {
      code -= 0x10000;
      units.push_back(static_cast<char16_t>(0xD800 + (code >> 10)));
      units.push_back(static_cast<char16_t>(0xDC00 + (code & 0x3FF)));
    } else {
      units.push_back(static_cast<char16_t>(code));
    }
  }
  return units;
}

void requireAscendingObjects(
    const google::protobuf::RepeatedPtrField<proto::LancePartitionObjectRequirement>& objects,
    const std::string& manifestPath) {
  require(objects.size() <= 256, "Selected partition objects exceed their bound");
  bool first = true;
  std::u16string previous;
  for (const auto& object : objects) {
    require(text(object.relative_path(), 2048) && object.relative_path() != manifestPath,
        "Selected partition object violates its canonical contract");
    const auto units = utf16(object.relative_path());
    require(first || previous < units, "Selected partition objects are not strictly ascending");
    previous = units;
    first = false;
  }
}

void ensureRuntime() {
  if (lance_ffi_abi_version() != PANGROVA_LANCE_C_FFI_ABI_VERSION ||
      lance_ffi_runtime_init() != 0) {
    throw std::runtime_error("Dataset control Lance runtime/ABI initialization failed");
  }
}

void consumeNames(const substrait::Type& type, const substrait::NamedStruct& schema,
                  int& position, unsigned depth) {
  require(depth <= 64, "Dataset schema nesting exceeds 64 levels");
  if (type.has_struct_()) {
    std::unordered_set<std::string> names;
    for (const auto& child : type.struct_().types()) {
      require(position < schema.names_size() && text(schema.names(position)) &&
          names.emplace(schema.names(position)).second,
          "Dataset schema must contain exact unique flattened field names");
      ++position;
      consumeNames(child, schema, position, depth + 1);
    }
  } else if (type.has_list()) {
    consumeNames(type.list().type(), schema, position, depth + 1);
  } else if (type.has_map()) {
    consumeNames(type.map().key(), schema, position, depth + 1);
    consumeNames(type.map().value(), schema, position, depth + 1);
  }
}

void validateStorageVector(const proto::LogicalType& logical) {
  const auto& physical = logical.substrait_type();
  require(physical.has_list() && logical.constraints_size() == 2 &&
      physical.list().nullability() == substrait::Type_Nullability_NULLABILITY_NULLABLE,
      "Dataset VECTOR physical list and constraints are incomplete");
  const auto& element = physical.list().type();
  const bool is_double = element.has_fp64();
  require((is_double && element.fp64().nullability() == substrait::Type_Nullability_NULLABILITY_REQUIRED) ||
      (element.has_fp32() && element.fp32().nullability() == substrait::Type_Nullability_NULLABILITY_REQUIRED),
      "Dataset VECTOR requires FLOAT32 or FLOAT64 elements");
  uint32_t dimension = 0;
  const auto& sql = logical.canonical_sql();
  const auto end = sql.find_first_of(",)", 7);
  require(end != std::string::npos, "Dataset VECTOR canonical dimension is missing");
  const auto [parsed, error] = std::from_chars(sql.data() + 7, sql.data() + end, dimension);
  require(error == std::errc{} && parsed == sql.data() + end && dimension > 0 && dimension <= 65'535,
      "Dataset VECTOR dimension is invalid");
  const auto canonical_sql = "VECTOR(" + std::to_string(dimension) + (is_double ? ",DOUBLE)" : ")");
  require(sql == canonical_sql, "Dataset VECTOR SQL spelling differs from its element precision");
  bool has_dimension = false;
  bool has_element = false;
  for (const auto& constraint : logical.constraints()) {
    if (constraint.name() == "dimension" && constraint.integer_value() == dimension && !has_dimension) {
      has_dimension = true;
    } else if (constraint.name() == "element_type" &&
               constraint.string_value() == (is_double ? "FLOAT64" : "FLOAT32") && !has_element) {
      has_element = true;
    } else {
      throw std::invalid_argument("Dataset VECTOR contains inconsistent or duplicate constraints");
    }
  }
  require(has_dimension && has_element, "Dataset VECTOR dimension or element constraint is missing");
}

std::array<uint8_t, 16> eventTransactionUuid(const std::string& text) {
  constexpr auto invalid = "Expected a canonical nonzero realtime event transaction UUID";
  require(text.size() == 36, invalid);
  std::array<uint8_t, 16> bytes{};
  size_t position = 0;
  for (size_t i = 0; i < bytes.size(); ++i) {
    if (i == 4 || i == 6 || i == 8 || i == 10) require(text[position++] == '-', invalid);
    for (int nibble = 0; nibble < 2; ++nibble) {
      const auto c = text[position++];
      require((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f'), invalid);
      bytes[i] = static_cast<uint8_t>(bytes[i] * 16 + (c <= '9' ? c - '0' : c - 'a' + 10));
    }
  }
  require(std::any_of(bytes.begin(), bytes.end(), [](uint8_t byte) { return byte != 0; }), invalid);
  return bytes;
}

}  // namespace

void LanceDatasetPublication::validateSchemaRequest(const proto::DatasetSchemaFingerprintRequest& request) {
  validateKnownFields(request);
  validateCatalog(request.catalog());
  validateSecurity(request.security());
  validateDeadline(request.deadline_epoch_ms());
  const auto& schema = request.schema();
  require(request.ByteSizeLong() <= kMaxMetadataBytes && schema.has_struct_() &&
      schema.struct_().types_size() > 0 && schema.struct_().types_size() <= 4096 &&
      schema.names_size() <= 65536 && request.column_types_size() == schema.struct_().types_size(),
      "Dataset schema requires bounded physical and logical column types");
  const bool vectorProfile = request.schema_profile() == proto::LANCE_DATASET_SCHEMA_PROFILE_ORDINARY_VECTOR;
  require(request.schema_profile() == proto::LANCE_DATASET_SCHEMA_PROFILE_STANDARD ||
      ((request.schema_profile() == proto::LANCE_DATASET_SCHEMA_PROFILE_REALTIME_EVENT || vectorProfile) &&
       request.managed_blob_columns().empty()), "Invalid Native dataset schema profile");
  if (request.has_event_genesis()) {
    const auto& intent = request.event_genesis();
    validateOwner(intent.execution_owner());
    require(text(intent.execution_id()) && intent.control_epoch() > 0 && text(intent.target_worker_id()) &&
        text(intent.target_worker().admission_domain_id()) && text(intent.target_worker().incarnation_id()),
        "Realtime event genesis requires its original execution and target Worker");
    require(request.schema_profile() == proto::LANCE_DATASET_SCHEMA_PROFILE_REALTIME_EVENT &&
        !request.include_input_arrow_schema() && intent.schema_sha256().size() == 32 &&
        intent.intent_sha256().size() == 32 && intent.intent_sha256().find_first_not_of('\0') != std::string::npos &&
        intent.timestamp_millis() > 0 && intent.timestamp_millis() < request.deadline_epoch_ms() &&
        intent.timestamp_millis() <= static_cast<uint64_t>(std::numeric_limits<int64_t>::max()) / 1'000'000 &&
        intent.metadata_budget_bytes() > 0 && intent.metadata_budget_bytes() <= 8 * 1024 * 1024,
        "Realtime event genesis requires its bounded original event intent");
  }
  if (vectorProfile) {
    require(std::any_of(request.column_types().begin(), request.column_types().end(), [](const auto& column) {
      return column.canonical_sql().starts_with("VECTOR(");
    }), "Original ordinary VECTOR schema lacks its exact declaration");
  }
  if (!request.managed_blob_columns().empty()) {
    require(request.include_input_arrow_schema() && request.managed_blob_columns_size() <= request.column_types_size(),
        "Managed Blob fields require a bounded logical input observation");
    std::unordered_set<std::string> seen;
    for (const auto& name : request.managed_blob_columns()) {
      require(!name.empty() && name.size() <= 1024 && name.find('\0') == std::string::npos &&
              seen.insert(name).second, "Managed Blob requires distinct explicit field names");
    }
  }
  substrait::Type root;
  *root.mutable_struct_() = schema.struct_();
  int position = 0;
  consumeNames(root, schema, position, 0);
  require(position == schema.names_size(), "Dataset schema contains unused flattened field names");
  for (int index = 0; index < request.column_types_size(); ++index) {
    const auto& logical = request.column_types(index);
    require(text(logical.canonical_sql()) && logical.has_substrait_type() &&
        equal(canonical(logical.substrait_type()), canonical(schema.struct_().types(index))),
        "Dataset logical column type differs from its physical schema");
    if (logical.canonical_sql().starts_with("VECTOR(")) {
      validateStorageVector(logical);
    }
  }
}

std::array<uint8_t, 32> LanceDatasetPublication::schemaFingerprint(const ArrowSchema& schema) {
  ensureRuntime();
  std::array<uint8_t, 32> result{};
  if (lance_ffi_schema_fingerprint(&schema, result.data(), result.size()) != 0) {
    const char* error = lance_ffi_last_error();
    throw std::runtime_error(std::string("Dataset physical schema fingerprint failed: ") +
        (error ? error : "no FFI diagnostic"));
  }
  return result;
}

std::array<uint8_t, 32> LanceDatasetPublication::realtimeEventTableSchema(
    const ArrowSchema& input, ArrowSchema& exact) {
  ensureRuntime();
  std::array<uint8_t, 32> result{};
  if (lance_ffi_realtime_event_table_schema(&input, &exact, result.data(), result.size()) != 0) {
    const char* error = lance_ffi_last_error();
    throw std::invalid_argument(std::string("Realtime event schema observation failed: ") +
        (error ? error : "no FFI diagnostic"));
  }
  return result;
}

void LanceDatasetPublication::prepareRealtimeEventGenesis(
    const proto::DatasetSchemaFingerprintRequest& request, const ArrowSchema& exact,
    proto::DatasetSchemaFingerprintResult& result) {
  const auto& intent = request.event_genesis();
  require(request.schema_profile() == proto::LANCE_DATASET_SCHEMA_PROFILE_REALTIME_EVENT &&
      exact.release != nullptr && checksum(result.physical_schema_sha256()) &&
      equal(intent.schema_sha256(), result.physical_schema_sha256().digest()) &&
      intent.intent_sha256().size() == 32, "Realtime event intent does not match the normalized schema");
  const auto transaction = eventTransactionUuid(intent.transaction_uuid());
  const auto budget = intent.metadata_budget_bytes();
  struct Metadata final {
    LanceCBuffer transaction{};
    LanceCBuffer manifest{};
    ~Metadata() {
      if (transaction.data) lance_ffi_buffer_free(transaction);
      if (manifest.data) lance_ffi_buffer_free(manifest);
    }
  } metadata;
  if (lance_ffi_realtime_event_initial_prepare(&exact,
          reinterpret_cast<const uint8_t*>(intent.schema_sha256().data()),
          reinterpret_cast<const uint8_t*>(intent.intent_sha256().data()),
          intent.timestamp_millis(), transaction.data(), budget, &metadata.transaction, &metadata.manifest) != 0) {
    const char* error = lance_ffi_last_error();
    throw std::invalid_argument(std::string("Realtime event candidate preparation failed: ") +
        (error ? error : "no FFI diagnostic"));
  }
  require(metadata.transaction.data && metadata.transaction.len > 0 && metadata.transaction.len <= budget &&
      metadata.manifest.data && metadata.manifest.len > 0 && metadata.manifest.len <= budget - metadata.transaction.len,
      "Realtime event metadata is empty or exceeds its combined grant");
  validateDeadline(request.deadline_epoch_ms());
  auto* candidate = result.mutable_event_genesis();
  candidate->set_transaction_bytes(metadata.transaction.data, metadata.transaction.len);
  candidate->set_manifest_bytes(metadata.manifest.data, metadata.manifest.len);
}

std::array<uint8_t, 32> LanceDatasetPublication::managedBlobInputSchema(
    const ArrowSchema& input, const std::vector<const char*>& columns, ArrowSchema& logical) {
  ensureRuntime();
  std::array<uint8_t, 32> result{};
  if (lance_ffi_managed_blob_fields_input_schema(&input, columns.data(), columns.size(), &logical,
      result.data(), result.size()) != 0) {
    const char* error = lance_ffi_last_error();
    throw std::invalid_argument(std::string("Managed Blob target schema observation failed: ") +
        (error ? error : "no FFI diagnostic"));
  }
  return result;
}

proto::PrepareDistributedWriteResult LanceDatasetPublication::prepareWrite(
    const proto::PrepareDistributedWriteRequest& request, const std::string& storageBinding) {
  validatePublication(request);
  ensureRuntime();
  validateDeadline(request.deadline_epoch_ms());
  LanceStorageContext storage(storageBinding);
  const auto bytes = canonical(request);
  LanceCBuffer response{};
  const int32_t rc = lance_ffi_prepare_write(storage.get(),
      reinterpret_cast<const uint8_t*>(bytes.data()), bytes.size(), &response);
  proto::PrepareDistributedWriteResult result;
  result.set_commit_fingerprint(request.commit_fingerprint());
  if (rc != 0) {
    lance_ffi_buffer_free(response);
    const char* error = lance_ffi_last_error();
    PANGROVA_LOG(ERROR) << "event=dataset_preparation_outcome_unknown execution_id=" << request.execution_id()
        << " control_epoch=" << request.control_epoch() << " ffi_code=" << rc
        << " diagnostic=" << (error ? error : "no preparation evidence");
    result.set_outcome(proto::WRITE_PREPARATION_OUTCOME_UNKNOWN);
    return result;
  }
  const bool parsed = response.len <= kMaxMetadataBytes && result.ParseFromArray(response.data, response.len);
  lance_ffi_buffer_free(response);
  require(parsed && result.commit_fingerprint() == request.commit_fingerprint() &&
      result.invocation_id() == request.invocation_id(),
      "SDK preparation did not return its exact actual join evidence");
  validateKnownFields(result);
  if (result.outcome() == proto::WRITE_PREPARATION_OUTCOME_UNKNOWN) {
    require(!result.has_publication() && !result.has_object_page(), "UNKNOWN preparation contains candidate evidence");
    const char* error = lance_ffi_last_error();
    PANGROVA_LOG(ERROR) << "event=dataset_preparation_outcome_unknown execution_id=" << request.execution_id()
        << " control_epoch=" << request.control_epoch() << " ffi_code=" << rc
        << " diagnostic=" << (error ? error : "no preparation evidence");
    return result;
  }
  require(result.outcome() == proto::WRITE_PREPARATION_OUTCOME_PREPARED && result.sdk_joined() && result.has_publication() &&
      result.publication().has_candidate() && result.has_object_page(),
      "SDK preparation did not return bounded canonical candidate evidence");
  validateKnownFields(result);
  const auto& candidate = result.publication().candidate();
  const auto& binding = request.output_binding().lance();
  require(canonical(candidate.catalog()) == canonical(binding.catalog()) &&
      candidate.tenant_id() == request.security().tenant_id() && candidate.table_id() == request.reservation().table_id() &&
      candidate.table_generation() == request.reservation().table_generation() &&
      candidate.dataset_uri() == binding.dataset_uri() && candidate.version() == binding.expected_read_version() + 1 &&
      candidate.membership_id() == request.commit_fingerprint() &&
      candidate.accepted_origin_catalog_revision() == binding.catalog().catalog_revision() &&
      candidate.exact_revision_scope_sha256() == request.reservation().exact_revision_scope_sha256() &&
      candidate.manifest_relative_path() == request.reservation().manifest_relative_path() &&
      candidate.size_bytes() > 0 && checksum(candidate.manifest_sha256()) &&
      canonical(candidate.physical_schema_sha256()) == canonical(binding.schema_fence_sha256()) &&
      checksum(result.publication().objects_sha256()) && result.publication().objects_count() > 0 &&
      result.publication().objects_count() <= 512ULL * 4096 && result.object_page().objects_size() > 0 &&
      result.object_page().objects_size() <= 512 && checksum(result.object_page().sha256()) &&
      result.object_page().page_index() == request.object_page_index() &&
      result.object_page().after_path() == request.after_object_path(),
      "SDK preparation evidence differs from the reserved source identity");
  return result;
}

proto::CleanupSourceObjectsResult LanceDatasetPublication::cleanupObjects(
    const proto::CleanupSourceObjectsRequest& request, const std::string& storageBinding) {
  validateKnownFields(request); validateSecurity(request.security()); validateCatalog(request.catalog());
  validateOwner(request.execution_owner()); validateDeadline(request.deadline_epoch_ms());
  require(request.exact_revision_scope_sha256().empty() && request.exact_revisions_size() == 0 &&
      !request.has_exact_receipt_sha256(), "Typed winner cleanup requires shared filesystem exact reclaim");
  require(request.objects_size() > 0 && request.objects_size() <= 512 && request.control_epoch() > 0 &&
      text(request.execution_id()) && request.commit_fingerprint().size() == 64 && request.cleanup_id().size() == 32 &&
      checksum(request.objects_sha256()), "Incomplete authoritative source cleanup");
  ensureRuntime(); LanceStorageContext storage(storageBinding);
  const auto bytes = canonical(request); LanceCBuffer response{};
  const int32_t rc = lance_ffi_cleanup_objects(storage.get(), reinterpret_cast<const uint8_t*>(bytes.data()), bytes.size(), &response);
  if (rc != 0) {
    lance_ffi_buffer_free(response);
    throw std::runtime_error(std::string("Source cleanup outcome unknown: ") +
        (lance_ffi_last_error() ? lance_ffi_last_error() : "missing SDK evidence"));
  }
  proto::CleanupSourceObjectsResult result;
  const bool parsed = response.len <= kMaxMetadataBytes && result.ParseFromArray(response.data, response.len);
  lance_ffi_buffer_free(response);
  require(parsed && result.cleanup_id() == request.cleanup_id() && result.sdk_joined() &&
      result.deleted_count() == static_cast<uint32_t>(request.objects_size()) &&
      canonical(result.objects_sha256()) == canonical(request.objects_sha256()), "Source cleanup differs from its exact joined deletion proof");
  validateKnownFields(result); return result;
}

namespace {
void requireOssSelectedMetadataOwner(const proto::LanceOssSelectedPartitionPlanOwner& owner) {
  require(text(owner.execution_id()) && owner.has_execution_owner()
      && text(owner.execution_owner().owner_id()) && text(owner.execution_owner().owner_incarnation())
      && owner.execution_owner().fencing_token() > 0 && owner.control_epoch() > 0
      && text(owner.worker_id()) && owner.has_worker() && text(owner.worker().admission_domain_id())
      && text(owner.worker().incarnation_id()), "Original OSS Dataset requires its registered read owner");
}
}  // namespace

proto::DatasetPlanPartitionReadResult LanceDatasetPublication::planPartitionRead(
    const proto::DatasetPlanPartitionReadRequest& request, const std::string& storageBinding) {
  validateKnownFields(request);
  validateCatalog(request.catalog());
  validateSecurity(request.security());
  validateDeadline(request.deadline_epoch_ms());
  const bool blob = request.has_blob_field_id();
  require(request.has_manifest_partition() && request.metadata_budget_bytes() > 0 &&
      (blob ? request.blob_field_id() >= 0 && request.physical_projection_size() == 0 &&
              request.metadata_budget_bytes() <= 8 * 1024 * 1024
            : request.physical_projection_size() > 0 && request.physical_projection_size() <= 256),
      "Partition read planning requires a bounded accepted partition request");
  const auto& partition = request.manifest_partition();
  const auto& accepted = partition.accepted_snapshot();
  require(partition.has_accepted_snapshot() && partition.has_exact_read_receipts() &&
      canonical(accepted.catalog()) == canonical(request.catalog()) &&
      accepted.tenant_id() == request.security().tenant_id() && accepted.table_generation() > 0 &&
      text(accepted.table_id()) && text(accepted.dataset_uri(), 8192) && accepted.size_bytes() > 0 &&
      checksum(accepted.manifest_sha256()) && checksum(accepted.physical_schema_sha256()) &&
      canonical(partition.manifest_sha256()) == canonical(accepted.manifest_sha256()) &&
      canonical(partition.physical_schema_sha256()) == canonical(accepted.physical_schema_sha256()),
      "Partition read planning requires its exact accepted catalog membership");
  const auto& receipts = partition.exact_read_receipts();
  const bool typedScalar = !blob && pangrova::lance::closure_profile::extentScalarPartition(partition, false);
  require(pangrova::lance::closure_profile::legacy(partition) || typedScalar,
      "Extent-pack partition requires the original qualified scalar planning route");
  require(receipts.has_manifest() && receipts.objects_size() == 0 && receipts.physical_projection_size() == 0 &&
      text(receipts.manifest().relative_path()) &&
      receipts.manifest().relative_path() == accepted.manifest_relative_path() &&
      canonical(receipts.manifest().content_sha256()) == canonical(accepted.manifest_sha256()),
      "Partition read planning requires its original manifest-only selection");
  std::unordered_set<std::string> columns;
  for (const auto& column : request.physical_projection()) {
    require(text(column, 8192) && columns.insert(column).second,
        "Partition read planning requires a unique bounded physical projection");
  }
  ensureRuntime();
  const auto bytes = canonical(request);
  proto::DatasetPlanPartitionReadResult result;
  bool parsed = false;
  if (request.has_original_oss_selected_owner()) {
    require(!blob && !request.has_original_oss_blob_owner() && accepted.dataset_uri().starts_with("oss://"),
        "Original OSS Dataset plan requires its independent non-Blob projection");
    requireOssSelectedMetadataOwner(request.original_oss_selected_owner());
    const std::vector<const proto::LanceReadObjectReceipt*> members{&receipts.manifest()};
    const auto response = runQualifiedOssSelectedMetadata(accepted, members, request.security(),
        request.deadline_epoch_ms(), request.metadata_budget_bytes(), bytes, sha256(bytes), storageBinding,
        [](const uint8_t* input, size_t len, LanceCJoinedReadOwner* owners, size_t count, LanceCBuffer* output) {
          if (count != 1) return int32_t{-1};
          return lance_ffi_plan_oss_selected_manifest_from_joined(input, len, owners, output);
        }, nullptr, typedScalar);
    parsed = result.ParseFromString(response);
  } else if (request.has_original_oss_blob_owner()) {
    const auto& owner = request.original_oss_blob_owner();
    require(blob && accepted.dataset_uri().starts_with("oss://") && text(owner.execution_id())
        && owner.has_execution_owner() && owner.execution_owner().fencing_token() > 0
        && owner.control_epoch() > 0 && owner.has_target() && text(owner.target().worker_id())
        && owner.target().has_worker() && text(owner.target().worker().admission_domain_id())
        && text(owner.target().worker().incarnation_id()),
        "Original OSS Blob manifest requires its current execution and registered read owner");
    const auto& receipt = partition.exact_read_receipts().manifest();
    const std::vector<const proto::LanceReadObjectReceipt*> members{&receipt};
    const auto response = runQualifiedOssBlobRead(accepted, members, request.security(),
        request.deadline_epoch_ms(), request.metadata_budget_bytes(), bytes, sha256(bytes), storageBinding,
        [](const uint8_t* input, size_t len, LanceCJoinedReadOwner* owners, size_t count, LanceCBuffer* output) {
          if (count != 1) return int32_t{-1};
          return lance_ffi_plan_oss_blob_manifest_from_joined(input, len, owners, output);
        });
    parsed = result.ParseFromString(response);
  } else {
    require(!accepted.dataset_uri().starts_with("oss://"),
        "Original OSS Blob manifest must use its independent read owner");
    LanceStorageContext storage(storageBinding);
    LanceCBuffer planned{};
    const auto rc = lance_ffi_plan_partition_read(storage.get(),
        reinterpret_cast<const uint8_t*>(bytes.data()), bytes.size(), &planned);
    if (rc != 0) {
      lance_ffi_buffer_free(planned);
      const char* error = lance_ffi_last_error();
      throw std::runtime_error(std::string("Partition read planning failed: ") +
          (error ? error : "no FFI diagnostic"));
    }
    parsed = planned.len <= kMaxMetadataBytes && result.ParseFromArray(planned.data, planned.len);
    lance_ffi_buffer_free(planned);
  }
  require(parsed && result.sdk_joined() &&
      canonical(result.manifest_partition()) == canonical(request.manifest_partition()) &&
      result.physical_projection_size() == request.physical_projection_size() && result.has_blob_field() == blob,
      "Partition read plan result violates the bounded accepted contract");
  if (blob) {
    const auto& field = result.blob_field();
    require(field.has_field_id() && field.field_id() == request.blob_field_id() &&
        checksum(field.semantic_schema_v3_sha256()) && result.objects_size() > 0 && result.objects_size() <= 3,
        "Blob plan lacks its matched semantic field or bounded descriptor dependencies");
  }
  for (int index = 0; index < request.physical_projection_size(); ++index) {
    require(result.physical_projection(index) == request.physical_projection(index),
        "Partition read plan result differs from the requested physical projection");
  }
  validateKnownFields(result);
  requireAscendingObjects(result.objects(), accepted.manifest_relative_path());
  return result;
}

// The only caller verified the enrolled Coordinator proof. This function has no
// storage parameter. The SDK sees only these immutable, receipt-selected bytes.
proto::DatasetScanPartitionsResult LanceDatasetPublication::scanProtectedManifest(
    const proto::DatasetScanPartitionsRequest& request) {
  validateKnownFields(request);
  validateCatalog(request.catalog());
  validateSecurity(request.security());
  validateDeadline(request.deadline_epoch_ms());
  const bool scalar=request.has_ordinary_scalar_manifest();
  const bool quality=request.has_quality_manifest();
  const auto& protectedMode=request.protected_manifest_input();
  const auto& ordinary=request.ordinary_scalar_manifest();
  const auto& qualityMode=request.quality_manifest();
  const auto& pin=quality ? qualityMode.original_quality_pin() : scalar ? ordinary.original_scalar_pin() : protectedMode.original_policy_pin();
  const auto& proof=quality ? qualityMode.coordinator_approval() : scalar ? ordinary.coordinator_approval() : protectedMode.coordinator_approval();
  const auto& acceptance=quality ? qualityMode.original_parent_acceptance_sha256() : scalar ? ordinary.original_acceptance_sha256() : protectedMode.original_acceptance_sha256();
  const auto& document=quality ? qualityMode.manifest_document() : scalar ? ordinary.manifest_document() : protectedMode.manifest_document();
  require(static_cast<int>(request.has_protected_manifest_input())+static_cast<int>(scalar)+static_cast<int>(quality)==1 && !request.has_accepted_snapshot() &&
              request.has_retained_manifest() && request.has_physical_schema_sha256() &&
              !request.has_delete_selection() && !request.include_original_fields() &&
              !request.has_original_oss_blob_owner() && !request.has_original_oss_blob_location() &&
              !request.has_original_oss_selected_owner() && request.original_schema_authorization_scope().empty() &&
              pin.size() == 125 && proof.size() <= 3072 &&
              acceptance.size() == 32 && !document.empty() &&
              document.size() <= 8U * 1024 * 1024 &&
              request.metadata_budget_bytes() == document.size() &&
              request.retained_manifest().revision().has_size_bytes() &&
              request.retained_manifest().revision().size_bytes() == request.metadata_budget_bytes() &&
              checksum(request.retained_manifest().content_sha256()) &&
              equal(sha256(document), request.retained_manifest().content_sha256().digest()),
          "Invalid original protected SQL manifest document");
  ensureRuntime();
  auto bytes = canonical(request);
  LanceCBuffer page{};
  if (lance_ffi_scan_partitions(nullptr, reinterpret_cast<const uint8_t*>(bytes.data()), bytes.size(), &page) != 0) {
    const char* error = lance_ffi_last_error();
    throw std::runtime_error(std::string("Protected manifest observation failed: ") +
                             (error ? error : "no FFI diagnostic"));
  }
  proto::DatasetScanPartitionsResult result;
  bool parsed = page.len <= 128U * 1024 && result.ParseFromArray(page.data, page.len);
  lance_ffi_buffer_free(page);
  require(parsed && result.version() == request.version() &&
              result.partitions_size() <= static_cast<int>(request.page_size()) &&
              canonical(result.manifest_sha256()) == canonical(request.retained_manifest().content_sha256()) &&
              canonical(result.physical_schema_sha256()) == canonical(request.physical_schema_sha256()) &&
              !result.has_accepted_snapshot() && !result.has_retained_manifest() &&
              !result.has_retained_metadata_read_bytes() && !result.has_selected_rows() &&
              !result.has_original_oss_blob_location() && result.original_fields_size() > 0,
          "Invalid protected manifest SDK observation");
  for (const auto& partition : result.partitions()) {
    require((quality ? partition.lance_quality_pin()==pin && partition.ordinary_lance_scalar_pin().empty() && partition.protected_lance_sql_pin().empty()
                    : partition.lance_quality_pin().empty() && (scalar ? partition.ordinary_lance_scalar_pin()==pin && partition.protected_lance_sql_pin().empty()
                    : partition.protected_lance_sql_pin()==pin && partition.ordinary_lance_scalar_pin().empty())) &&
                !partition.has_lance_quality_read() &&
                !partition.has_ordinary_lance_scalar_read() && !partition.has_protected_lance_scalar_read() &&
                !partition.has_exact_read_receipts() && !partition.has_accepted_snapshot() &&
                !partition.has_external_lance(), "Protected fragment page cannot issue an object read");
  }
  validateKnownFields(result);
  return result;
}

proto::DatasetScanPartitionsResult LanceDatasetPublication::scanPartitions(
    const proto::DatasetScanPartitionsRequest& request, const std::string& storageBinding) {
  validateKnownFields(request);
  validateCatalog(request.catalog());
  validateSecurity(request.security());
  validateDeadline(request.deadline_epoch_ms());
  require(text(request.dataset_uri(), 8192) && request.version() > 0 &&
      request.page_size() > 0 && request.page_size() <= 256 && checksum(request.physical_schema_sha256()),
      "Dataset scan requires a bounded immutable manifest partition request");
  require(!request.has_protected_manifest_input() && !request.has_ordinary_scalar_manifest() && !request.has_quality_manifest(), "SQL metadata cannot borrow a storage binding");
  const auto& accepted = request.accepted_snapshot();
  require(pangrova::lance::closure_profile::legacy(accepted), "Extent-pack snapshot requires a qualified original reader");
  require(request.has_accepted_snapshot() && canonical(accepted.catalog()) == canonical(request.catalog()) &&
      accepted.tenant_id() == request.security().tenant_id() && accepted.dataset_uri() == request.dataset_uri() &&
      accepted.version() == request.version() && accepted.table_generation() > 0 && text(accepted.table_id()) &&
      accepted.size_bytes() > 0 && checksum(accepted.manifest_sha256()) &&
      canonical(accepted.physical_schema_sha256()) == canonical(request.physical_schema_sha256()),
      "Dataset scan requires its exact accepted catalog membership");
  const bool retained = !accepted.exact_revision_scope_sha256().empty();
  require(request.has_retained_manifest() == retained &&
      (retained ? request.metadata_budget_bytes() > 0 && request.metadata_budget_bytes() <= 8 * 1024 * 1024
                : request.metadata_budget_bytes() == 0),
      "Retained partition listing requires its original manifest receipt and bounded grant");
  require(!(request.include_original_fields() && request.has_delete_selection()),
      "Schema discovery and stable row selection are separate operations");
  require(request.original_schema_authorization_scope().empty() ||
      (request.include_original_fields() && request.has_original_oss_selected_owner()),
      "Schema authority belongs only to original OSS field observation");
  if (request.has_original_oss_blob_location()) {
    const auto& target = request.original_oss_blob_location();
    require(retained && request.has_original_oss_blob_owner() && !request.has_original_oss_selected_owner()
        && !request.include_original_fields() && !request.has_delete_selection()
        && !request.has_cursor() && request.after_partition_id() == 0 && request.page_size() == 1
        && target.row_ordinal() < target.expected_rows()
        && target.max_fragments() > 0 && target.max_fragments() <= 100000,
        "OSS Blob location requires its original owned first manifest and fragment budget");
  }
  require((!request.include_original_fields() && !request.has_delete_selection()) ||
        (retained && ((accepted.dataset_uri().starts_with("s3://") && !request.has_original_oss_selected_owner())
            || (accepted.dataset_uri().starts_with("oss://") && request.has_original_oss_selected_owner()
                && (request.has_delete_selection() || request.include_original_fields())))
        && !request.has_original_oss_blob_owner() && request.page_size() == 1
        && !request.has_cursor() && request.after_partition_id() == 0),
        "Original observation requires its authorized first retained manifest page");
  if (request.has_delete_selection()) {
    const auto& selection = request.delete_selection();
    const auto& receipts = selection.receipts();
    require(pangrova::lance::closure_profile::legacy(receipts), "Extent-pack receipts require a qualified original reader");
    require((selection.all_visible() || (selection.has_bigint_equality() &&
                text(selection.bigint_equality().field_name()))) &&
            canonical(receipts.manifest()) == canonical(request.retained_manifest()) &&
            receipts.objects_size() <= 256 && receipts.physical_projection_size() == 0 &&
            receipts.complete_data_objects() == static_cast<uint64_t>(receipts.objects_size()) &&
            checksum(receipts.complete_membership_sha256()) &&
            canonical(receipts.selected_membership_sha256()) == canonical(receipts.complete_membership_sha256()),
        "Row selection requires an explicit predicate and its complete bounded source");
  }
  if (retained) {
    const auto& receipt = request.retained_manifest();
    require(receipt.relative_path() == accepted.manifest_relative_path() &&
        canonical(receipt.content_sha256()) == canonical(accepted.manifest_sha256()) &&
        receipt.has_revision() && receipt.revision().has_size_bytes() &&
        receipt.revision().size_bytes() == accepted.size_bytes() &&
        receipt.revision().scope_sha256() == accepted.exact_revision_scope_sha256(),
        "Retained partition listing differs from its original manifest identity");
  }
  ensureRuntime();
  const auto bytes = canonical(request);
  proto::DatasetScanPartitionsResult result;
  bool parsed = false;
  if (request.has_original_oss_selected_owner() && request.has_delete_selection()) {
    requireOssSelectedMetadataOwner(request.original_oss_selected_owner());
    uint64_t consumed = 0;
    const auto response = runQualifiedOssRowDelete(proto::RUNTIME_COMMAND_TYPE_DATASET_SCAN_PARTITIONS,
        accepted, request.delete_selection().receipts(), request.security(), request.deadline_epoch_ms(),
        request.metadata_budget_bytes(), bytes, sha256(bytes), storageBinding, &consumed, nullptr);
    parsed = result.ParseFromString(response) && !result.has_retained_metadata_read_bytes();
    if (parsed) result.set_retained_metadata_read_bytes(consumed);
  } else if (request.has_original_oss_selected_owner()) {
    require(retained && !request.has_original_oss_blob_owner()
        && accepted.dataset_uri().starts_with("oss://")
        && (request.has_cursor() || request.after_partition_id() == 0)
        && request.after_partition_id() < std::numeric_limits<uint32_t>::max(),
        "Original OSS Dataset scan requires its independent bounded manifest page");
    requireOssSelectedMetadataOwner(request.original_oss_selected_owner());
    const std::vector<const proto::LanceReadObjectReceipt*> members{&request.retained_manifest()};
    uint64_t consumed = 0;
    const auto response = runQualifiedOssSelectedMetadata(accepted, members, request.security(),
        request.deadline_epoch_ms(), request.metadata_budget_bytes(), bytes, sha256(bytes), storageBinding,
        [](const uint8_t* input, size_t len, LanceCJoinedReadOwner* owners, size_t count, LanceCBuffer* output) {
          if (count != 1) return int32_t{-1};
          return lance_ffi_scan_oss_selected_manifest_from_joined(input, len, owners, output);
        }, &consumed);
    parsed = result.ParseFromString(response) && !result.has_retained_metadata_read_bytes();
    if (parsed) result.set_retained_metadata_read_bytes(consumed);
  } else if (request.has_original_oss_blob_owner()) {
    const auto& owner = request.original_oss_blob_owner();
    require(retained && accepted.dataset_uri().starts_with("oss://") && request.page_size() == 1
        && text(owner.execution_id()) && owner.has_execution_owner() && owner.execution_owner().fencing_token() > 0
        && owner.control_epoch() > 0 && owner.has_target() && text(owner.target().worker_id())
        && owner.target().has_worker() && text(owner.target().worker().admission_domain_id())
        && text(owner.target().worker().incarnation_id()),
        "Original OSS held-media scan requires its registered read owner");
    const std::vector<const proto::LanceReadObjectReceipt*> members{&request.retained_manifest()};
    uint64_t consumed = 0;
    const auto response = runQualifiedOssBlobRead(accepted, members, request.security(),
        request.deadline_epoch_ms(), request.metadata_budget_bytes(), bytes, sha256(bytes), storageBinding,
        [](const uint8_t* input, size_t len, LanceCJoinedReadOwner* owners, size_t count, LanceCBuffer* output) {
          if (count != 1) return int32_t{-1};
          return lance_ffi_scan_oss_blob_manifest_from_joined(input, len, owners, output);
        }, &consumed);
    parsed = result.ParseFromString(response) && !result.has_retained_metadata_read_bytes();
    if (parsed) result.set_retained_metadata_read_bytes(consumed);
  } else {
    require(!accepted.dataset_uri().starts_with("oss://") || !retained,
        "Original retained OSS discovery requires its independent read owner");
    LanceStorageContext storage(storageBinding);
    LanceCBuffer page{};
    const auto rc = lance_ffi_scan_partitions(storage.get(), reinterpret_cast<const uint8_t*>(bytes.data()),
                                            bytes.size(), &page);
    if (rc != 0) {
      const char* error = lance_ffi_last_error();
      throw std::runtime_error(std::string("Dataset partition enumeration failed: ") +
                               (error ? error : "no FFI diagnostic"));
    }
    parsed = page.len <= kMaxMetadataBytes && result.ParseFromArray(page.data, page.len);
    lance_ffi_buffer_free(page);
  }
  if (!parsed || result.partitions_size() > static_cast<int>(request.page_size()) ||
      result.version() != request.version() || !checksum(result.manifest_sha256()) ||
      canonical(result.accepted_snapshot()) != canonical(request.accepted_snapshot()) ||
      canonical(result.manifest_sha256()) != canonical(request.accepted_snapshot().manifest_sha256()) ||
      canonical(result.physical_schema_sha256()) != canonical(request.physical_schema_sha256())) {
    throw std::runtime_error("Dataset partition result violates the bounded manifest contract");
  }
  validateKnownFields(result);
  require(result.has_original_oss_blob_location() == request.has_original_oss_blob_location(),
      "OSS Blob location differs from its request");
  if (result.has_original_oss_blob_location()) {
    const auto& target = request.original_oss_blob_location();
    const auto& location = result.original_oss_blob_location();
    require(result.partitions_size() == 1 && !result.has_more() && result.next_partition_id() == 0
        && location.row_ordinal() == target.row_ordinal() && location.inspected_fragments() > 0
        && location.inspected_fragments() <= target.max_fragments()
        && location.inspected_fragments() <= result.total_partitions()
        && result.partitions(0).has_visible_rows()
        && result.partitions(0).visible_rows() == result.partitions(0).physical_rows()
        && location.physical_offset() < result.partitions(0).physical_rows(),
        "OSS Blob location is not one bounded physical candidate");
  }
  require(result.has_selected_rows() == request.has_delete_selection(),
      "Stable row observation differs from its request");
  if (result.has_selected_rows()) {
    const auto& rows = result.selected_rows();
    const auto& ids = rows.stable_row_ids();
    require(rows.visible_rows() <= 4096 && static_cast<uint64_t>(ids.size()) <= rows.visible_rows() &&
            (!request.delete_selection().all_visible() || static_cast<uint64_t>(ids.size()) == rows.visible_rows()) &&
            std::adjacent_find(ids.begin(), ids.end(), [](auto a, auto b) { return a >= b; }) == ids.end(),
        "Stable row observation is not an ordered bounded selection");
  }
  require(request.include_original_fields() ? result.original_fields_size() > 0 &&
            result.original_fields_size() <= 256 : result.original_fields_size() == 0,
        "Original field observation differs from its bounded request");
  require(!result.has_next_field_id() || (request.include_original_fields() && result.next_field_id() > 0),
      "Unexpected or exhausted original field allocator");
  std::unordered_set<int32_t> fieldIds;
  std::unordered_set<std::string> fieldNames;
  for (const auto& field : result.original_fields()) {
    require(field.has_field_id() && field.field_id() >= 0 && text(field.name(), 1024)
        && (!result.has_next_field_id() || field.field_id() < result.next_field_id())
        && fieldIds.insert(field.field_id()).second && fieldNames.insert(field.name()).second,
        "Original manifest field identity is invalid or duplicated");
  }
  const bool visibility = result.partitions_size() != 0 && result.partitions(0).has_visible_rows();
  for (const auto& part : result.partitions()) {
    require(part.has_visible_rows() == visibility &&
        (!visibility || part.visible_rows() <= part.physical_rows()),
        "Partition listing requires consistent bounded logical visibility");
  }
  require(result.has_retained_manifest() == retained &&
      (!retained || canonical(result.retained_manifest()) == canonical(request.retained_manifest())),
      "Partition listing differs from its joined original manifest receipt");
  require(result.has_retained_metadata_read_bytes() == retained &&
      (!retained || (result.retained_metadata_read_bytes() >= accepted.size_bytes() &&
          result.retained_metadata_read_bytes() <= request.metadata_budget_bytes())),
      "Partition listing lacks its actual bounded joined read receipt");
  if (retained) {
    require(result.total_partitions() >= static_cast<uint64_t>(result.partitions_size()) &&
        (!result.has_more() || result.partitions_size() == static_cast<int>(request.page_size())) &&
        (result.has_more() || result.next_partition_id() == 0),
        "Retained partition continuation is inconsistent with its bounded page");
    bool havePrevious = request.has_cursor();
    uint64_t previous = request.after_partition_id();
    for (const auto& part : result.partitions()) {
      require((!havePrevious || part.partition_id() > previous) && !part.has_exact_read_receipts() &&
          canonical(part.accepted_snapshot()) == canonical(accepted) &&
          canonical(part.manifest_sha256()) == canonical(accepted.manifest_sha256()) &&
          canonical(part.physical_schema_sha256()) == canonical(accepted.physical_schema_sha256()),
          "Retained partition coordinates differ from their frozen source");
      previous = part.partition_id();
      havePrevious = true;
    }
    require(!result.has_more() || (havePrevious && result.next_partition_id() == previous),
        "Retained partition continuation is not the last returned fragment");
  }
  return result;
}

namespace {
template <typename Request, typename Result>
void validateMutationCandidate(const Request& request, const Result& result) {
  validateKnownFields(result);
  const auto& candidate = result.candidate();
  constexpr size_t kMaxCandidateBytes = 8 * 1024 * 1024;
  require(result.has_candidate() && result.sdk_joined() &&
      result.new_version() == request.version() + 1 &&
      checksum(result.manifest_sha256()) && checksum(candidate.source_manifest_sha256()) &&
      checksum(candidate.candidate_manifest_sha256()) && checksum(candidate.transaction_sha256()) &&
      canonical(result.manifest_sha256()) == canonical(request.manifest_sha256()) &&
      canonical(candidate.source_manifest_sha256()) == canonical(request.manifest_sha256()) &&
      canonical(candidate.intent()) == canonical(request.source().intent()) &&
      !result.transaction_bytes().empty() && !candidate.candidate_manifest_bytes().empty() &&
      result.transaction_bytes().size() + candidate.candidate_manifest_bytes().size() <= kMaxCandidateBytes &&
      result.transaction_bytes().size() + candidate.candidate_manifest_bytes().size() <=
          request.source().metadata_budget_bytes() &&
      equal(sha256(result.transaction_bytes()), candidate.transaction_sha256().digest()) &&
      equal(sha256(candidate.candidate_manifest_bytes()), candidate.candidate_manifest_sha256().digest()) &&
      candidate.source_manifest_sha256().digest() != candidate.candidate_manifest_sha256().digest() &&
      candidate.transaction_relative_path() == "_transactions/" +
          std::to_string(request.version()) + "-" + request.source().intent().transaction_uuid() + ".txn",
      "Mutation result violates the exact bounded candidate contract");
}

template <typename Request>
void validateMutationSource(const Request& request) {
  validateKnownFields(request);
  validateCatalog(request.catalog());
  validateSecurity(request.security());
  validateDeadline(request.deadline_epoch_ms());
  require(request.version() > 0 && request.version() < std::numeric_limits<uint64_t>::max() &&
      text(request.dataset_uri(), 8192) && checksum(request.manifest_sha256()) &&
      text(request.execution_id()) && request.has_source() &&
      request.source().has_accepted_snapshot() && request.source().has_exact_receipts() &&
      request.source().has_intent() && request.source().metadata_budget_bytes() > 0 &&
      request.source().metadata_budget_bytes() <= 8 * 1024 * 1024 &&
      request.source().physical_row_budget() > 0 && request.source().physical_row_budget() <= 4096 &&
      request.source().decoded_byte_budget() > 0 &&
      request.source().decoded_byte_budget() <= 64 * 1024 * 1024,
      "Mutation requires its original bounded exact retained source and owner");
}
} // namespace

proto::PrepareRowDeleteResult LanceDatasetPublication::prepareRowDelete(
    const proto::PrepareRowDeleteRequest& request, const std::string& storageBinding) {
  validateMutationSource(request);
  require(request.stable_row_ids_size() > 0 && request.stable_row_ids_size() <= 4096,
      "Row deletion requires its bounded stable row selection");
  ensureRuntime();
  if (request.dataset_uri().starts_with("oss://")) {
    const auto bytes = canonical(request);
    const auto& source = request.source();
    const auto response = runQualifiedOssRowDelete(proto::RUNTIME_COMMAND_TYPE_PREPARE_ROW_DELETE,
        source.accepted_snapshot(), source.exact_receipts(), request.security(), request.deadline_epoch_ms(),
        source.metadata_budget_bytes(), bytes, sha256(bytes), storageBinding, nullptr, nullptr);
    proto::PrepareRowDeleteResult result;
    require(result.ParseFromString(response), "Invalid OSS deletion preparation");
    validateMutationCandidate(request, result);
    return result;
  }
  LanceStorageContext storage(storageBinding);
  const auto bytes = canonical(request);
  LanceCBuffer response{};
  const int32_t rc = lance_ffi_prepare_row_delete(storage.get(),
      reinterpret_cast<const uint8_t*>(bytes.data()), bytes.size(), &response);
  if (rc != 0) {
    lance_ffi_buffer_free(response);
    const char* error = lance_ffi_last_error();
    throw std::runtime_error(std::string("Row deletion failed: ") +
        (error ? error : "no FFI diagnostic"));
  }
  proto::PrepareRowDeleteResult result;
  const bool parsed = response.len <= kMaxMetadataBytes && result.ParseFromArray(response.data, response.len);
  lance_ffi_buffer_free(response);
  require(parsed, "Row deletion returned an invalid candidate envelope");
  validateMutationCandidate(request, result);
  return result;
}

proto::PrepareSchemaEvolutionResult LanceDatasetPublication::prepareSchemaEvolution(
    const proto::PrepareSchemaEvolutionRequest& request, const std::string& storageBinding) {
  validateMutationSource(request);
  require(request.has_rename_field() || request.has_drop_field() ||
      (request.has_change_column_type() &&
       request.operation() == proto::SCHEMA_EVOLUTION_OPERATION_CHANGE_COLUMN_TYPE &&
       request.column_names_size() == 1 && request.new_field_schema().empty() &&
       request.column_names(0) == request.change_column_type().source_name()) ||
      (request.has_add_nullable_field() &&
       request.operation() == proto::SCHEMA_EVOLUTION_OPERATION_ADD_NULL_COLUMN &&
       request.column_names_size() == 1 && request.new_field_schema().empty()),
      "Schema mutation requires a qualified typed field change");
  ensureRuntime();
  LanceStorageContext storage(storageBinding);
  const auto bytes = canonical(request);
  LanceCBuffer response{};
  const int32_t rc = lance_ffi_prepare_schema_evolution(storage.get(),
      reinterpret_cast<const uint8_t*>(bytes.data()), bytes.size(), &response);
  if (rc != 0) {
    lance_ffi_buffer_free(response);
    const char* error = lance_ffi_last_error();
    throw std::runtime_error(std::string("Schema mutation failed: ") +
        (error ? error : "no FFI diagnostic"));
  }
  proto::PrepareSchemaEvolutionResult result;
  const bool parsed = response.len <= kMaxMetadataBytes && result.ParseFromArray(response.data, response.len);
  lance_ffi_buffer_free(response);
  require(parsed && request.has_change_column_type() == !result.rewrite_data().empty() &&
      result.rewrite_data().size() <= 512 * 1024,
      "Schema mutation returned an invalid bounded candidate or DATA file");
  validateMutationCandidate(request, result);
  return result;
}

namespace {
template <typename Request, typename Result, typename Observe>
Result observeMutation(const Request& request, const std::string& storageBinding, Observe observe) {
  validateKnownFields(request);
  validateDeadline(request.deadline_epoch_ms());
  require(request.has_preparation() && request.has_candidate_manifest() &&
      request.has_candidate_transaction() && checksum(request.joined_response_sha256()),
      "Mutation observation requires its original joined intent and exact candidate");
  const auto& original = request.preparation();
  // The prior command may be expired. Only the fresh observation deadline
  // governs this independently admitted read-only operation.
  validateCatalog(original.catalog());
  validateSecurity(original.security());
  require(original.has_source() && original.source().has_exact_receipts() &&
      original.source().has_intent() && text(original.dataset_uri(), 8192) &&
      original.version() > 0 && original.version() < std::numeric_limits<uint64_t>::max() &&
      request.candidate_version() == original.version() + 1 &&
      checksum(original.manifest_sha256()) &&
      checksum(request.candidate_manifest().content_sha256()) &&
      checksum(request.candidate_transaction().content_sha256()),
      "Mutation observation requires the original exact retained snapshot");
  ensureRuntime();
  const auto bytes = canonical(request);
  Result result;
  bool parsed = false;
  if (original.dataset_uri().starts_with("oss://")) {
    if constexpr (std::is_same_v<Request, proto::ObserveRowDeletionRequest>) {
      const auto& source = original.source();
      const auto response = runQualifiedOssRowDelete(proto::RUNTIME_COMMAND_TYPE_OBSERVE_ROW_DELETION,
          source.accepted_snapshot(), source.exact_receipts(), original.security(), request.deadline_epoch_ms(),
          source.metadata_budget_bytes(), bytes, sha256(bytes), storageBinding, nullptr, &request);
      parsed = response.size() <= 8 * 1024 * 1024 && result.ParseFromString(response);
    }
  } else {
    LanceStorageContext storage(storageBinding);
    LanceCBuffer response{};
    const int32_t rc = observe(storage.get(),
        reinterpret_cast<const uint8_t*>(bytes.data()), bytes.size(), &response);
    if (rc != 0) {
      lance_ffi_buffer_free(response);
      const char* error = lance_ffi_last_error();
      throw std::runtime_error(std::string("Mutation observation failed: ") +
          (error ? error : "no FFI diagnostic"));
    }
    parsed = response.len <= 8 * 1024 * 1024 &&
        result.ParseFromArray(response.data, response.len);
    lance_ffi_buffer_free(response);
  }
  require(parsed, "Mutation observation returned an invalid bounded envelope");
  validateKnownFields(result);
  const auto& base = result.base();
  const auto& candidate = result.candidate();
  require(result.has_base() && result.has_candidate() && result.sdk_joined() &&
      base.version() == original.version() && candidate.version() == request.candidate_version() &&
      base.fields_size() > 0 && base.fields_size() <= 4096 &&
      candidate.fields_size() > 0 && candidate.fields_size() <= 4096 &&
      base.members_size() <= 256 && candidate.members_size() <= base.members_size() &&
      checksum(base.schema_sha256()) && checksum(candidate.schema_sha256()) &&
      checksum(base.field_codec_sha256()) && checksum(candidate.field_codec_sha256()) &&
      canonical(base.field_codec_sha256()) == canonical(candidate.field_codec_sha256()) &&
      canonical(result.joined_response_sha256()) == canonical(request.joined_response_sha256()) &&
      canonical(base.manifest()) == canonical(original.source().exact_receipts().manifest()) &&
      canonical(candidate.manifest()) == canonical(request.candidate_manifest()) &&
      canonical(result.transaction()) == canonical(request.candidate_transaction()),
      "Mutation observation differs from original exact candidate evidence");
  return result;
}
}  // namespace

proto::ObserveSchemaMutationResult LanceDatasetPublication::observeSchemaMutation(
    const proto::ObserveSchemaMutationRequest& request, const std::string& storageBinding) {
  const auto& preparation = request.preparation();
  require(preparation.has_change_column_type() == request.has_candidate_data() &&
      (!request.has_candidate_data() ||
       (checksum(request.candidate_data().content_sha256()) &&
        request.candidate_data().relative_path() ==
            "data/" + preparation.source().intent().transaction_uuid() + ".lance")),
      "Schema observation differs from its allocated DATA file");
  auto result = observeMutation<proto::ObserveSchemaMutationRequest, proto::ObserveSchemaMutationResult>(
      request, storageBinding, lance_ffi_observe_schema_mutation);
  const auto& original = request.preparation();
  require(result.base().rows() == result.candidate().rows() &&
      result.base().members_size() == result.candidate().members_size() &&
      ((original.has_rename_field() && result.has_rename_field() &&
          canonical(result.rename_field()) == canonical(original.rename_field())) ||
       (original.has_drop_field() && result.has_drop_field() &&
          canonical(result.drop_field()) == canonical(original.drop_field())) ||
       (original.has_change_column_type() && result.has_change_column_type() &&
          canonical(result.change_column_type()) == canonical(original.change_column_type()) &&
          result.candidate().members_size() == 1 &&
          result.candidate().members(0).relative_path() == request.candidate_data().relative_path()) ||
       (original.has_add_nullable_field() && result.has_add_nullable_field() &&
          canonical(result.add_nullable_field()) == canonical(original.add_nullable_field()))),
      "Schema observation differs from its original typed operation");
  return result;
}

proto::ObserveRowDeletionResult LanceDatasetPublication::observeRowDeletion(
    const proto::ObserveRowDeletionRequest& request, const std::string& storageBinding) {
  auto result = observeMutation<proto::ObserveRowDeletionRequest, proto::ObserveRowDeletionResult>(
      request, storageBinding, lance_ffi_observe_row_deletion);
  const auto& original = request.preparation();
  std::vector<uint64_t> requested(original.stable_row_ids().begin(), original.stable_row_ids().end());
  std::sort(requested.begin(), requested.end());
  require(!requested.empty() && requested.size() <= 4096 &&
      std::adjacent_find(requested.begin(), requested.end()) == requested.end() &&
      result.removed_stable_ids_size() == static_cast<int>(requested.size()) &&
      std::equal(requested.begin(), requested.end(), result.removed_stable_ids().begin()) &&
      result.base().rows() >= requested.size() &&
      result.candidate().rows() == result.base().rows() - requested.size() &&
      canonical(result.base().schema_sha256()) == canonical(result.candidate().schema_sha256()),
      "Row deletion observation differs from its original selected stable visibility");
  return result;
}

namespace {
constexpr uint64_t kMaxBlobPageBytes = 4 * 1024 * 1024;

template <typename Request>
void validateBlobSelection(const Request& request) {
  validateKnownFields(request);
  validateCatalog(request.catalog());
  validateSecurity(request.security());
  validateDeadline(request.deadline_epoch_ms());
  const auto& selection = request.selection();
  const auto& accepted = selection.accepted_snapshot();
  const bool extent = pangrova::lance::closure_profile::extentSelection(selection);
  require(pangrova::lance::closure_profile::legacy(selection) || extent,
      "Extent-pack Blob selection requires a qualified original reader");
  const bool oss = accepted.dataset_uri().starts_with("oss://");
  require(oss == request.has_original_oss_blob_target(),
      "Original OSS Blob requires its independent registered read target");
  if (oss) {
    const auto& target = request.original_oss_blob_target();
    require(text(target.worker_id()) && target.has_worker()
        && text(target.worker().admission_domain_id()) && text(target.worker().incarnation_id()),
        "Original OSS Blob target registration is incomplete");
  }
  require(request.has_selection() && selection.has_accepted_snapshot() && selection.has_manifest() &&
      canonical(accepted.catalog()) == canonical(request.catalog()) &&
      accepted.tenant_id() == request.security().tenant_id() && text(accepted.dataset_uri(), 8192) &&
      accepted.version() > 0 && accepted.exact_revision_scope_sha256().size() == 32 &&
      text(request.execution_id()) && selection.field_id() >= 0 &&
      selection.descriptor_objects_size() > 0 && selection.descriptor_objects_size() <= 3 &&
      (extent || selection.complete_data_objects() >= static_cast<uint64_t>(selection.descriptor_objects_size())) &&
      selection.metadata_budget_bytes() > 0 && selection.metadata_budget_bytes() <= 64 * 1024 * 1024 &&
      selection.decoded_byte_budget() > 0 && selection.decoded_byte_budget() <= 64 * 1024 * 1024 &&
      selection.object_read_budget_bytes() > 0 && selection.object_read_budget_bytes() <= 128 * 1024 * 1024 &&
      checksum(selection.semantic_schema_sha256()) && checksum(selection.selected_membership_sha256()) &&
      (extent || checksum(selection.complete_membership_sha256())),
      "Blob command requires its exact original selected retained scope");
}

void validateBlobPlan(const proto::LanceBlobSelection& selection, const proto::LanceBlobPlanResult& plan) {
  validateKnownFields(plan);
  require(plan.sdk_joined() && checksum(plan.selection_sha256()) &&
      equal(sha256(canonical(selection)), plan.selection_sha256().digest()) &&
      plan.is_null() == !plan.has_blob_descriptor(), "Blob plan differs from exact selected identity");
  if (!plan.has_blob_descriptor()) return;
  const auto& descriptor = plan.blob_descriptor();
  const bool external = descriptor.placement() == proto::LANCE_BLOB_PLACEMENT_EXTERNAL;
  require(external == descriptor.has_retained_receipt_sha256() &&
      (!external || (selection.accepted_snapshot().dataset_uri().starts_with("s3://") &&
          descriptor.relative_path().starts_with("_blobs/") && descriptor.length() > 0 &&
          !descriptor.has_expected_object_bytes() && checksum(descriptor.retained_receipt_sha256()))),
      "External Blob requires its original Managed S3 receipt");
  require(!descriptor.has_base_id() && text(descriptor.relative_path(), 8192) &&
      (external || (descriptor.placement() >= proto::LANCE_BLOB_PLACEMENT_INLINE &&
          descriptor.placement() <= proto::LANCE_BLOB_PLACEMENT_MANAGED)) &&
      descriptor.length() <= std::numeric_limits<uint64_t>::max() - descriptor.object_offset() &&
      (!descriptor.has_expected_object_bytes() ||
       descriptor.object_offset() + descriptor.length() <= descriptor.expected_object_bytes()),
      "Blob plan returned an unsupported selected range");
}

template <typename Request, typename Result, typename Call>
Result blobCommand(const Request& request, const std::string& storageBinding, Call call) {
  ensureRuntime();
  LanceStorageContext storage(storageBinding);
  const auto bytes = canonical(request);
  LanceCBuffer response{};
  const auto rc = call(storage.get(), reinterpret_cast<const uint8_t*>(bytes.data()), bytes.size(), &response);
  if (rc != 0) {
    lance_ffi_buffer_free(response);
    const char* error = lance_ffi_last_error();
    throw std::runtime_error(std::string("Blob command failed: ") + (error ? error : "no FFI diagnostic"));
  }
  Result result;
  const bool parsed = response.len <= kMaxMetadataBytes && result.ParseFromArray(response.data, response.len);
  lance_ffi_buffer_free(response);
  require(parsed, "Blob command returned an invalid bounded envelope");
  validateKnownFields(result);
  return result;
}
auto blobReadRoster(const proto::LanceBlobSelection& selection, const proto::LanceReadObjectReceipt* payload) {
  std::vector<const proto::LanceReadObjectReceipt*> members{&selection.manifest()};
  for (const auto& descriptor : selection.descriptor_objects()) members.push_back(&descriptor);
  if (payload) {
    const auto carrier = std::find_if(members.begin(), members.end(),
        [&](auto* original) { return original->relative_path() == payload->relative_path(); });
    if (carrier == members.end()) members.push_back(payload);
    else require(canonical(**carrier) == canonical(*payload),
        "Original Blob payload differs from its retained descriptor carrier");
  }
  return members;
}

template <typename Request, typename Result>
Result ossBlobCommand(const Request& request, const std::string& storageBinding,
    const proto::LanceReadObjectReceipt* payload, const OssBlobJoinedCall& call) {
  ensureRuntime();
  const auto& selection = request.selection();
  const auto members = blobReadRoster(selection, payload);
  const auto bytes = canonical(request);
  const auto response = pangrova::lance::closure_profile::extentSelection(selection)
      ? runQualifiedOssExtentBlobRead(selection.accepted_snapshot(), members, request.security(),
          request.deadline_epoch_ms(), selection.object_read_budget_bytes(), bytes, sha256(bytes), storageBinding, call, false)
      : runQualifiedOssBlobRead(selection.accepted_snapshot(), members, request.security(),
          request.deadline_epoch_ms(), selection.object_read_budget_bytes(), bytes, sha256(bytes), storageBinding, call);
  Result result;
  require(result.ParseFromString(response), "Original OSS Blob returned an invalid bounded result");
  validateKnownFields(result);
  return result;
}
template <typename Request, typename Result>
Result joinedRetainedBlobCommand(const Request& request, const std::string& storageBinding,
    const proto::LanceReadObjectReceipt* payload,
    const std::shared_ptr<resource::TaskObjectReadBudget>& live, decltype(&lance_ffi_blob_plan_from_joined) call) {
  using namespace resource;
  ensureRuntime();
  proto::ObjectStoreExecutionBinding storage;
  const auto& selection = request.selection();
  const auto& accepted = selection.accepted_snapshot();
  const bool extent = pangrova::lance::closure_profile::extentSelection(selection);
  require(pangrova::lance::closure_profile::legacy(selection) || extent,
      "Extent-pack Blob selection requires a qualified original reader");
  const bool oss = request.has_original_oss_blob_target();
  require(live && !live->stopped() && live->tenantId() == accepted.tenant_id() &&
      storage.ParseFromString(storageBinding) && storage.has_oss() == oss && storage.has_s3() != oss,
      "Retained Blob has no original Native task owner for its provider");
  const auto members = blobReadRoster(selection, payload);
  if (oss) {
    const auto bytes = canonical(request);
    const auto response = extent
        ? runQualifiedOssExtentBlobRead(accepted, members, request.security(), request.deadline_epoch_ms(),
            selection.object_read_budget_bytes(), bytes, sha256(bytes), storageBinding, call, false, live, true)
        : runQualifiedOssBlobResultRead(accepted, members, request.security(),
            request.deadline_epoch_ms(), selection.object_read_budget_bytes(), bytes, sha256(bytes), storageBinding, call, live);
    Result result;
    require(result.ParseFromString(response), "Retained OSS Blob returned an invalid bounded result");
    validateKnownFields(result);
    return result;
  }
  const LanceStorageContext authority(storageBinding);
  constexpr uint32_t kMaxBlobProviderCalls = 8192;
  const auto calls = std::make_shared<std::atomic_uint32_t>(kMaxBlobProviderCalls);
  const auto until = StorageReadLease::Deadline::max();
  const auto lease = std::make_shared<StorageReadLease>(live, until, 1, kExactReadRangeBytes);
  struct Response {
    LanceCBuffer buffer{};
    ~Response() { lance_ffi_buffer_free(buffer); }
  } response;
  try {
    LanceOriginalReadOwners owners(accepted, members, storage, accepted.tenant_id(), lease,
        request.deadline_epoch_ms(), until, [&](const auto& original) {
          auto reader = openRetainedS3Reader(authority.get(), accepted, original, storage, accepted.tenant_id());
          return std::make_unique<BoundedCallVersionReader>(std::move(reader), calls);
        });
    const auto bytes = canonical(request);
    auto slots = owners.slots();
    const auto result = call(reinterpret_cast<const uint8_t*>(bytes.data()), bytes.size(),
        slots.data(), slots.size(), &response.buffer);
    require(result == 0 && response.buffer.data && response.buffer.len > 0 &&
        response.buffer.len <= kMaxMetadataBytes, "Retained Blob exact read did not join");
  } catch (...) {
    lease->revokeAndDrain();
    throw;
  }
  lease->revokeAndDrain();
  Result result;
  require(!live->stopped() && result.ParseFromArray(response.buffer.data, response.buffer.len),
      "Retained Blob exact task has no current joined response");
  validateKnownFields(result);
  return result;
}

void validateBlobReadResult(const proto::LanceBlobReadRequest& request, const proto::LanceBlobReadResult& result) {
  const auto& original = request.original_plan();
  const auto size = original.blob_descriptor().length();
  require(result.sdk_joined() && checksum(result.selection_sha256()) && checksum(result.plan_sha256()) &&
      canonical(result.selection_sha256()) == canonical(original.selection_sha256()) &&
      equal(sha256(canonical(original)), result.plan_sha256().digest()) &&
      result.range_offset() == request.range_offset() && result.blob_size() == size &&
      result.data().size() == request.range_length() &&
      result.eof() == (request.range_offset() + request.range_length() == size),
      "Blob range result differs from its exact original plan");
}
} // namespace

proto::LanceBlobExtentProofResult LanceDatasetPublication::proveBlobExtent(
    const proto::LanceBlobExtentProofRequest& request, const std::string& storageBinding) {
  validateKnownFields(request);
  validateCatalog(request.catalog());
  validateSecurity(request.security());
  validateDeadline(request.deadline_epoch_ms());
  const bool manifestMode = request.has_manifest_plan();
  const bool dependencies = request.successor_dependencies();
  require(request.has_current() && request.current().has_snapshot() && request.current().has_root() &&
      (manifestMode ? !dependencies && !request.current().has_pack() && request.ancestors_size() == 0 &&
                          request.relative_path().empty()
                    : request.current().has_pack() && request.ancestors_size() <= 128 &&
                          (dependencies ? request.relative_path().empty() : text(request.relative_path(), 1024))) &&
      text(request.execution_id()) && request.has_execution_owner() && request.control_epoch() > 0 &&
      request.extent_role_sha256().size() == 32,
      "Original selected extent proof envelope differs");
  const auto& accepted = request.current().snapshot();
  const bool oss = accepted.dataset_uri().starts_with("oss://");
  require(accepted.closure_profile() == proto::LANCE_SOURCE_CLOSURE_PROFILE_EXTENT_PACK &&
      (oss || accepted.dataset_uri().starts_with("s3://")) && oss == request.has_original_oss_blob_target() &&
      canonical(accepted.catalog()) == canonical(request.catalog()) && accepted.tenant_id() == request.security().tenant_id() &&
      accepted.exact_revision_scope_sha256().size() == 32,
      "Original extent proof requires its exact selected provider scope");
  if (oss) {
    const auto& target = request.original_oss_blob_target();
    require(text(target.worker_id()) && target.has_worker() && text(target.worker().admission_domain_id()) &&
        text(target.worker().incarnation_id()), "Original OSS extent proof target is incomplete");
  }
  std::vector<const proto::LanceReadObjectReceipt*> members;
  uint64_t total = 0;
  const auto add = [&](const proto::LanceBlobExtentPackReference& reference) {
    const auto& snapshot = reference.snapshot();
    const auto& pack = reference.pack();
    const auto& root = reference.root();
    require(reference.has_snapshot() && reference.has_pack() && reference.has_root() && pack.has_revision() &&
        snapshot.closure_profile() == proto::LANCE_SOURCE_CLOSURE_PROFILE_EXTENT_PACK &&
        snapshot.dataset_uri() == accepted.dataset_uri() && snapshot.tenant_id() == accepted.tenant_id() &&
        canonical(snapshot.catalog()) == canonical(accepted.catalog()) &&
        snapshot.exact_revision_scope_sha256() == accepted.exact_revision_scope_sha256() &&
        root.version() == snapshot.version() && root.pack_bytes() == pack.revision().size_bytes() &&
        root.pack_bytes() > 0 && root.pack_bytes() <= 1024 * 1024 &&
        root.pack_bytes() <= 8 * 1024 * 1024 - total, "Original extent pack cohort exceeds the exact grant");
    total += root.pack_bytes();
    members.push_back(&pack);
  };
  if (manifestMode) {
    const auto& mode = request.manifest_plan();
    const auto& manifest = mode.manifest();
    require(mode.has_manifest() && manifest.has_revision() &&
        manifest.relative_path() == accepted.manifest_relative_path() &&
        manifest.revision().size_bytes() == accepted.size_bytes() && accepted.size_bytes() <= 8 * 1024 * 1024 &&
        checksum(manifest.content_sha256()) && checksum(accepted.manifest_sha256()) &&
        manifest.content_sha256().digest() == accepted.manifest_sha256().digest(),
        "Typed extent manifest mode requires its original exact immutable receipt");
    members.push_back(&manifest);
  } else {
    add(request.current());
    for (const auto& reference : request.ancestors()) add(reference);
  }
  const auto bytes = canonical(request);
  proto::LanceBlobExtentProofResult result;
  if (oss) {
    ensureRuntime();
    uint64_t consumed = 0;
    const auto response = runQualifiedOssExtentBlobRead(accepted,members,request.security(),
        request.deadline_epoch_ms(),8*1024*1024,bytes,sha256(bytes),storageBinding,
        lance_ffi_blob_extent_proof_from_joined,!manifestMode, {}, false, manifestMode ? &consumed : nullptr);
    require(result.ParseFromString(response), "Original OSS extent proof returned an invalid envelope");
    if (manifestMode) {
      require(result.has_manifest_plan() && result.manifest_plan().has_scan() &&
          !result.manifest_plan().scan().has_retained_metadata_read_bytes(),
          "Original OSS extent manifest has no independent joined byte receipt");
      result.mutable_manifest_plan()->mutable_scan()->set_retained_metadata_read_bytes(consumed);
    }
  } else {
    result = blobCommand<proto::LanceBlobExtentProofRequest,proto::LanceBlobExtentProofResult>(
        request,storageBinding,lance_ffi_blob_extent_proof);
  }
  validateKnownFields(result);
  require(result.sdk_joined() && equal(sha256(bytes),result.request_sha256()) &&
      (static_cast<int>(result.has_member()) + static_cast<int>(result.has_prior()) +
          static_cast<int>(result.absent()) + static_cast<int>(result.has_manifest_plan()) +
          static_cast<int>(result.dependencies_complete()) == 1) &&
      result.has_manifest_plan() == manifestMode &&
      (dependencies ? result.has_prior() || result.dependencies_complete() : !result.dependencies_complete()),
      "Original extent proof result differs from request");
  if (manifestMode) {
    const auto& scan = result.manifest_plan().scan();
    require(result.manifest_plan().has_scan() && scan.has_retained_metadata_read_bytes() &&
        scan.retained_metadata_read_bytes() > 0 && scan.retained_metadata_read_bytes() >= accepted.size_bytes() &&
        scan.retained_metadata_read_bytes() <= 8*1024*1024,
        "Original extent manifest differs from its actual joined byte grant");
  }
  return result;
}

proto::LanceBlobPlanResult LanceDatasetPublication::planBlob(
    const proto::LanceBlobPlanRequest& request, const std::string& storageBinding) {
  validateBlobSelection(request);
  auto result = request.has_original_oss_blob_target()
      ? ossBlobCommand<proto::LanceBlobPlanRequest, proto::LanceBlobPlanResult>(
          request, storageBinding, nullptr, lance_ffi_blob_plan_from_joined)
      : blobCommand<proto::LanceBlobPlanRequest, proto::LanceBlobPlanResult>(
          request, storageBinding, lance_ffi_blob_plan);
  validateBlobPlan(request.selection(), result);
  return result;
}

proto::LanceBlobReadResult LanceDatasetPublication::readBlob(
    const proto::LanceBlobReadRequest& request, const std::string& storageBinding) {
  validateBlobSelection(request);
  validateBlobPlan(request.selection(), request.original_plan());
  require(pangrova::lance::closure_profile::extentSelection(request.selection())
      ? request.has_payload_member_proof() : !request.has_payload_member_proof(),
      "Original typed Blob range requires its exact payload proof");
  const auto& descriptor = request.original_plan().blob_descriptor();
  require(!request.original_plan().is_null() && request.has_payload() &&
      request.payload().relative_path() == descriptor.relative_path() &&
      (!descriptor.has_retained_receipt_sha256() ||
          equal(sha256(canonical(request.payload())), descriptor.retained_receipt_sha256().digest())) &&
      request.range_length() <= kMaxBlobPageBytes &&
      request.range_length() <= request.selection().decoded_byte_budget() &&
      request.range_offset() <= descriptor.length() &&
      request.range_length() <= descriptor.length() - request.range_offset() &&
      (request.range_length() > 0 || request.range_offset() == descriptor.length()),
      "Blob range differs from its retained selected descriptor");
  auto result = request.has_original_oss_blob_target()
      ? ossBlobCommand<proto::LanceBlobReadRequest, proto::LanceBlobReadResult>(
          request, storageBinding, &request.payload(), lance_ffi_blob_read_from_joined)
      : blobCommand<proto::LanceBlobReadRequest, proto::LanceBlobReadResult>(
          request, storageBinding, lance_ffi_blob_read);
  validateBlobReadResult(request, result);
  return result;
}

std::optional<RetainedBlobWindowValue> LanceDatasetPublication::readRetainedBlobWindow(
    const proto::RetainedBlobReadDetail& read, const proto::ExecutionCallbackContext& task,
    const std::string& storageBinding, const std::shared_ptr<resource::TaskObjectReadBudget>& live) {
  validateKnownFields(read);
  const auto& selection = read.selection();
  const auto& snapshot = selection.accepted_snapshot();
  const auto& original = read.original_plan();
  const auto& attempt = task.attempt();
  const bool oss = snapshot.dataset_uri().starts_with("oss://");
  proto::ObjectStoreExecutionBinding storage;
  require(storage.ParseFromString(storageBinding) && storage.has_oss() == oss && storage.has_s3() != oss &&
      (!oss || storage.has_qualified_lance_retained_blob_result()),
      "Retained Blob result has no admitted provider proof");
  const auto& marker = storage.qualified_lance_retained_blob_result();
  require(marker.has_oss_read_scope() == oss &&
      (!oss || text(marker.oss_read_scope().enrolled_worker_id(), 128)),
      "Retained Blob result has no original enrolled Worker");
  require(read.has_selection() && read.has_original_plan() &&
      read.dataset_manifest_sha256().size() == 32 && text(selection.field_name(), 8192) &&
      selection.field_name() == original.field_name() && snapshot.has_catalog() &&
      (oss || snapshot.dataset_uri().starts_with("s3://")) &&
      snapshot.tenant_id() == task.security().tenant_id() &&
      text(task.security().principal()) && text(attempt.query_or_job_id()) && text(attempt.task_id()) &&
      attempt.has_worker_execution_identity() && attempt.has_execution_owner() &&
      attempt.stage_id() == 0 && attempt.partition_id() == 0 &&
      selection.object_read_budget_bytes() == task.resource_grant().object_store_read_bytes() &&
      live && selection.object_read_budget_bytes() == live->admittedReadBytes() && !live->stopped() &&
      task.resource_grant().object_store_write_bytes() == 0 &&
      read.range_length() <= 64 * 1024,
      "Retained Blob result differs from its admitted direct read task");
  validateBlobPlan(selection, original);

  const auto bind = [&](auto& request) {
    *request.mutable_catalog() = snapshot.catalog();
    *request.mutable_security() = task.security();
    request.set_execution_id(attempt.query_or_job_id());
    *request.mutable_execution_owner() = attempt.execution_owner();
    request.set_control_epoch(attempt.control_epoch());
    request.set_deadline_epoch_ms(task.deadline_epoch_ms());
    *request.mutable_selection() = selection;
    if (oss) {
      auto* target = request.mutable_original_oss_blob_target();
      target->set_worker_id(marker.oss_read_scope().enrolled_worker_id());
      *target->mutable_worker() = attempt.worker_execution_identity();
    }
  };
  const auto size = original.is_null() ? 0 : original.blob_descriptor().length();
  const auto plan = planRetainedBlobWindow(
      original.is_null(), size, read.range_offset(), read.range_length(), read.has_payload());
  require(plan.has_value(), "Retained Blob result differs from its original range or carrier");
  if (*plan != RetainedBlobWindowMode::Carrier) {
    // A NULL or zero-length interior window still proves its descriptor
    // from the retained snapshot; no second result owner or range read.
    proto::LanceBlobPlanRequest request;
    bind(request);
    validateBlobSelection(request);
    const auto observed = joinedRetainedBlobCommand<proto::LanceBlobPlanRequest, proto::LanceBlobPlanResult>(
        request, storageBinding, nullptr, live, lance_ffi_blob_plan_from_joined);
    require(canonical(observed) == canonical(original), "Retained Blob descriptor changed before delivery");
    if (*plan == RetainedBlobWindowMode::NullDescriptor) return std::nullopt;
    return RetainedBlobWindowValue{size, {}};
  }
  proto::LanceBlobReadRequest request;
  bind(request);
  *request.mutable_original_plan() = original;
  require(!original.blob_descriptor().has_retained_receipt_sha256() ||
      equal(sha256(canonical(read.payload())), original.blob_descriptor().retained_receipt_sha256().digest()),
      "External Blob result differs from its original retained receipt");
  *request.mutable_payload() = read.payload();
  if (read.has_payload_member_proof()) *request.mutable_payload_member_proof() = read.payload_member_proof();
  request.set_range_offset(read.range_offset());
  request.set_range_length(read.range_length());
  validateBlobSelection(request);
  auto result = joinedRetainedBlobCommand<proto::LanceBlobReadRequest, proto::LanceBlobReadResult>(
      request, storageBinding, &request.payload(), live, lance_ffi_blob_read_from_joined);
  validateBlobReadResult(request, result);
  return RetainedBlobWindowValue{result.blob_size(), std::move(*result.mutable_data())};
}

proto::LanceBlobCandidateObserveResult LanceDatasetPublication::observeBlobCandidate(
    const proto::LanceBlobCandidateObserveRequest& request, const std::string& storageBinding) {
  validateKnownFields(request);
  const bool successor = pangrova::lance::closure_profile::extentSuccessorObserver(request);
  const bool extent = successor || pangrova::lance::closure_profile::firstExtentObserver(request) ||
      pangrova::lance::closure_profile::extentCreateObserver(request);
  require(pangrova::lance::closure_profile::legacy(request) || extent,
      "Extent-pack candidate requires its qualified original observer");
  const auto& stage = request.stage();
  const auto& selection = request.selection();
  const auto& inventory = selection.inventory();
  const auto& observer = request.original_observer();
  require(request.has_original_observer() && observer.has_target_worker() &&
      text(observer.target_worker().admission_domain_id()) && text(observer.target_worker().incarnation_id()) &&
      observer.invocation_id().size() == 32 && observer.request_sha256().size() == 32,
      "Blob observation requires its original independent Worker invocation");
  auto unissued = request;
  unissued.mutable_original_observer()->clear_invocation_id();
  unissued.mutable_original_observer()->clear_request_sha256();
  require(equal(sha256(canonical(unissued)), observer.request_sha256()),
      "Blob observation differs from the original canonical observer request");
  const bool append = selection.has_append_base();
  require(!append || selection.append_base().has_snapshot(),
      "Blob APPEND candidate requires its original accepted parent version");
  const uint64_t baseVersion = append ? selection.append_base().snapshot().version() : 0;
  validateCatalog(stage.catalog());
  validateSecurity(stage.security());
  validateDeadline(stage.deadline_epoch_ms());
  require(request.has_stage() && request.has_selection() && selection.has_inventory() &&
      selection.has_manifest() && selection.has_transaction() && text(stage.execution_id()) &&
      stage.invocation_id().size() == 32 && stage.request_sha256().size() == 32 &&
      stage.exact_revision_scope_sha256().size() == 32 && stage.control_epoch() > 0 &&
      stage.has_execution_owner() && !stage.has_input() && stage.retirement_response_sha256().empty() &&
      stage.publication_intent_sha256() == inventory.publication_intent_sha256() &&
      inventory.publication_intent_sha256().size() == 32 && inventory.transaction_uuid().size() == 16 &&
      inventory.inventory_sha256().size() == 32 && inventory.physical_schema_sha256().size() == 32 &&
      inventory.semantic_schema_sha256().size() == 32 && inventory.blob_field_ids_size() == 1 &&
      inventory.blob_field_ids(0) >= 0 &&
      originalBlobCandidateVersionMatches(inventory.version(), append, baseVersion) &&
      inventory.rows() > 0 && inventory.rows() <= (successor ? (1ULL << 32) : 4096) &&
      selection.retirement_response_sha256().size() == 32 && selection.metadata_budget_bytes() >= 64 * 1024 &&
      selection.metadata_budget_bytes() <= 8 * 1024 * 1024 && selection.data_and_media_size() > 0 &&
      selection.data_and_media_size() <= 256 && inventory.members_size() == selection.data_and_media_size() + 2 + (selection.has_segment_manifest() ? 1 : 0) + (extent ? 1 : 0),
      "Blob candidate observation requires bounded original retained stage");
  proto::LanceBlobCandidateObserveResult result;
  if (stage.dataset_uri().starts_with("oss://")) {
    ensureRuntime();
    const auto bytes = canonical(request);
    const auto response = append ? runQualifiedOssBlobAppendCandidate(request, bytes, storageBinding)
                                 : runQualifiedOssBlobCandidate(request, bytes, storageBinding);
    require(result.ParseFromString(response), "Original OSS Blob candidate returned an invalid result");
    validateKnownFields(result);
  } else {
    result = blobCommand<proto::LanceBlobCandidateObserveRequest, proto::LanceBlobCandidateObserveResult>(
        request, storageBinding, lance_ffi_blob_observe_candidate);
  }
  require(result.sdk_joined() && result.has_original_observer() &&
      canonical(result.original_observer()) == canonical(observer) &&
      equal(sha256(canonical(selection)), result.selection_sha256()) &&
      result.inventory_sha256() == inventory.inventory_sha256() &&
      result.physical_schema_sha256() == inventory.physical_schema_sha256() &&
      result.semantic_schema_sha256() == inventory.semantic_schema_sha256() &&
      result.rows() == inventory.rows() && result.field_rows_size() == inventory.blob_field_ids_size() &&
      result.field_rows(0).has_field_id() && result.field_rows(0).field_id() == inventory.blob_field_ids(0) &&
      (extent ? result.closure_profile() == stage.closure_profile() && result.field_rows(0).has_extent_root() &&
          canonical(result.field_rows(0).extent_root()) == canonical(inventory.producer_extent_root()) &&
          result.field_rows(0).rows_sha256().empty() && !result.field_rows(0).has_segment_seal() && !result.field_rows(0).has_tree_seal()
          : result.closure_profile() == proto::LANCE_SOURCE_CLOSURE_PROFILE_LEGACY && result.field_rows(0).rows_sha256().size() == 32),
      "Blob candidate observation differs from original exact retained selection");
  return result;
}

proto::LanceExternalManifestObservationResult LanceDatasetPublication::observeExternalManifest(
    const proto::LanceExternalManifestObservationRequest& request) {
  constexpr size_t kMaxExternalManifest = 8 * 1024 * 1024;
  constexpr size_t kMaxExternalResponse = 1024 * 1024;
  validateKnownFields(request);
  validateCatalog(request.catalog());
  validateSecurity(request.security());
  validateDeadline(request.deadline_epoch_ms());
  require(request.version() > 0 && request.metadata_budget_bytes() > 0 &&
      request.metadata_budget_bytes() <= kMaxExternalManifest && !request.manifest_bytes().empty() &&
      request.manifest_bytes().size() <= request.metadata_budget_bytes() &&
      relativePrefix(request.manifest_relative_path()) && checksum(request.manifest_sha256()) &&
      equal(sha256(request.manifest_bytes()), request.manifest_sha256().digest()),
      "External observation requires exact bounded manifest bytes");
  ensureRuntime();
  const auto bytes = canonical(request);
  LanceCBuffer response{};
  const auto rc = lance_ffi_external_manifest_observe(
      reinterpret_cast<const uint8_t*>(bytes.data()), bytes.size(), &response);
  if (rc != 0) {
    lance_ffi_buffer_free(response);
    const char* error = lance_ffi_last_error();
    throw std::runtime_error(std::string("External manifest observation failed: ") +
        (error ? error : "no FFI diagnostic"));
  }
  proto::LanceExternalManifestObservationResult result;
  const bool parsed = response.len <= kMaxExternalResponse &&
      result.ParseFromArray(response.data, response.len);
  lance_ffi_buffer_free(response);
  require(parsed, "External manifest observation returned invalid metadata");
  validateKnownFields(result);
  require(result.version() == request.version() &&
      result.manifest_relative_path() == request.manifest_relative_path() &&
      checksum(result.manifest_sha256()) && checksum(result.physical_schema_sha256()) &&
      equal(result.manifest_sha256().digest(), request.manifest_sha256().digest()) &&
      result.required_relative_paths_size() > 0 && result.required_relative_paths_size() <= kMaxFragments,
      "External SDK observation differs from its exact selected manifest");
  std::string previous;
  bool includesManifest = false;
  for (const auto& path : result.required_relative_paths()) {
    require(relativePrefix(path) && previous < path &&
        (path == request.manifest_relative_path() || path.starts_with("data/") ||
         path.starts_with("_transactions/")),
        "External SDK metadata requires a unique ordered dependency inventory");
    includesManifest |= path == request.manifest_relative_path();
    previous = path;
  }
  require(includesManifest, "External SDK inventory lacks the observed manifest");
  validateDeadline(request.deadline_epoch_ms());
  return result;
}

}  // namespace pangrova::lance
