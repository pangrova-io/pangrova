// Copyright (c) Pangrova contributors. All rights reserved.
// Licensed under the Apache License, Version 2.0.

#include "capabilities/artifact/GeneratedInputWitnessReadOperator.h"

#include <algorithm>
#include <chrono>
#include <filesystem>
#include <map>
#include <stdexcept>
#include <unordered_set>
#include <utility>

#include "capabilities/artifact/GeneratedValueSegment.h"
#include "capabilities/capability/NativeCapabilityCatalog.h"
#include "engine/resource/ExactObjectRoute.h"
#include "engine/resource/FileContentIdentity.h"
#include "engine/resource/ImmutableArtifactCache.h"
#include "engine/resource/TaskObjectReadBudget.h"
#include "engine/velox/plan/OperatorMemoryResource.h"
#include "velox/exec/Operator.h"
#include "velox/vector/FlatVector.h"

namespace pangrova::artifact {
namespace {
namespace vx = facebook::velox;
namespace proto = protocol::v2;
namespace fs = std::filesystem;
constexpr uint64_t kMaxRows = GeneratedValueSegmentReader::kMaximumWitnessRows;
constexpr uint64_t kMaxBytes = 64ULL << 20;
constexpr size_t kMaxId = 2048;

std::string sha256(std::string_view text) {
  resource::FileContentDigest digest;
  digest.append(text);
  return digest.finish().sha256;
}

std::string hex(std::string_view bytes) {
  constexpr char digits[] = "0123456789abcdef";
  std::string encoded;
  encoded.reserve(bytes.size() * 2);
  for (unsigned char byte : bytes) {
    encoded += digits[byte >> 4];
    encoded += digits[byte & 15];
  }
  return encoded;
}

bool lowerDigest(std::string_view value) {
  return value.size() == 64 && std::all_of(value.begin(), value.end(), [](char c) {
    return (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f');
  });
}

bool checksum(const proto::Checksum& value) {
  return value.algorithm() == proto::Checksum::ALGORITHM_SHA256 && value.digest().size() == 32;
}

void requireDirectory(const fs::path& directory) {
  if (!directory.is_absolute() || directory.lexically_normal() != directory ||
      fs::canonical(directory) != directory || !fs::is_directory(directory)) {
    throw std::invalid_argument("Generated witness requires its canonical original local directory");
  }
}

void requireRoot(const proto::ArtifactBinding& original, const fs::path& root, const std::string& tenant) {
  constexpr std::string_view prefix = "generated-values-";
  if (tenant.empty() || !original.artifact_id().starts_with(prefix) ||
      !lowerDigest(std::string_view(original.artifact_id()).substr(prefix.size())) ||
      !lowerDigest(original.generation())) {
    throw std::invalid_argument("Generated witness has no canonical original generation identity");
  }
  requireDirectory(root);
  if (root.filename() != "generation-" + original.generation() ||
      root.parent_path().filename() != original.artifact_id() ||
      root.parent_path().parent_path().filename() != "artifacts" ||
      root.parent_path().parent_path().parent_path().filename() != hex(sha256(tenant)).substr(0, 32) ||
      root.parent_path().parent_path().parent_path().parent_path().filename() != "tenants" ||
      root.parent_path().parent_path().parent_path().parent_path().parent_path().filename() != "v2") {
    throw std::invalid_argument("Generated witness root differs from its original tenant or generation");
  }
}

void requireObject(const proto::ArtifactObject& object, const fs::path& root) {
  if (object.object_id().empty() || object.object_id().size() > kMaxId ||
      object.source_object_id().empty() || object.source_object_id().size() > kMaxId ||
      object.row_count() == 0 || object.row_count() > kMaxRows || object.size_bytes() == 0 ||
      object.size_bytes() > kMaxBytes || !checksum(object.checksum()) ||
      object.scope() != proto::ARTIFACT_OBJECT_SCOPE_SOURCE_OBJECT ||
      !object.encryption_key_ref().empty() || !object.s3_version_id().empty() || object.has_exact_revision() ||
      !object.GetReflection()->GetUnknownFields(object).empty()) {
    throw std::invalid_argument("Generated witness has no exact local immutable object receipt");
  }
  const auto& uri = object.opaque_uri();
  const fs::path actual(uri.starts_with("file://") ? uri.substr(7) :
      uri.starts_with("file:") ? uri.substr(5) : uri);
  const auto expected = root / (object.object_role() + "-" + hex(object.checksum().digest()) + ".bin");
  if (actual != expected || fs::canonical(actual) != expected ||
      !fs::is_regular_file(fs::symlink_status(actual)) || fs::file_size(actual) != object.size_bytes()) {
    throw std::invalid_argument("Generated witness object differs from its original local scope or size");
  }
}

void requireRemoteRoot(const proto::ArtifactBinding& artifact,
    const std::string& root, const std::string& tenant) {
  constexpr std::string_view prefix = "generated-values-";
  const auto& authority = artifact.original_generated_values_storage();
  if (tenant.empty() || !artifact.artifact_id().starts_with(prefix) ||
      !lowerDigest(std::string_view(artifact.artifact_id()).substr(prefix.size())) ||
      !lowerDigest(artifact.generation()) || root != authority.root_uri() ||
      !root.ends_with("/v2/tenants/" + hex(sha256(tenant)).substr(0, 32) +
          "/artifacts/" + artifact.artifact_id() + "/generation-" + artifact.generation())) {
    throw std::invalid_argument("Generated witness differs from the original remote generation");
  }
  (void)resource::qualifiedArtifactProvider(authority);
}

std::string requireRemoteObject(const proto::ArtifactObject& object,
    const proto::ArtifactStorageAuthority& authority) {
  const auto& root = authority.root_uri();
  if (object.object_id().empty() || object.object_id().size() > kMaxId ||
      object.source_object_id().empty() || object.source_object_id().size() > kMaxId ||
      object.row_count() == 0 || object.row_count() > kMaxRows || object.size_bytes() == 0 ||
      object.size_bytes() > kMaxBytes || !checksum(object.checksum()) ||
      object.scope() != proto::ARTIFACT_OBJECT_SCOPE_SOURCE_OBJECT ||
      !object.encryption_key_ref().empty() || !object.has_exact_revision() ||
      !object.GetReflection()->GetUnknownFields(object).empty()) {
    throw std::invalid_argument("Generated witness lacks its exact retained versioned receipt");
  }
  resource::requireQualifiedArtifactRevision(authority, object);
  const auto& uri = object.opaque_uri();
  const auto suffix = "/" + object.object_role() + "-" + hex(object.checksum().digest()) + ".bin";
  const auto prefix = root + "/attempt-";
  if (!uri.starts_with(prefix) || !uri.ends_with(suffix) ||
      uri.size() != prefix.size() + 64 + suffix.size()) {
    throw std::invalid_argument("Generated witness differs from its original remote attempt extent");
  }
  const auto attempt = uri.substr(prefix.size(), 64);
  if (!lowerDigest(attempt)) throw std::invalid_argument("Invalid generated witness remote attempt");
  return attempt;
}

struct Pair {
  const proto::ArtifactObject* values{nullptr};
  const proto::ArtifactObject* locators{nullptr};
};

struct Prepared {
  uint32_t dimension{0};
  std::map<std::string, Pair> sources;
};

Prepared prepare(const proto::GeneratedInputWitnessReadDetail& detail,
    const std::string& original_root, const std::string& tenant) {
  const auto& artifact = detail.artifact();
  if (detail.plan_node_id().empty() || detail.plan_node_id().size() > 128 ||
      !detail.GetReflection()->GetUnknownFields(detail).empty() ||
      detail.output_schema().SerializeAsString() != generatedInputWitnessReadSchema().SerializeAsString() ||
      !detail.has_artifact() || !artifact.GetReflection()->GetUnknownFields(artifact).empty() ||
      artifact.artifact_type() != "GENERATED_COLUMN_VALUES" || artifact.has_original_index_storage() ||
      artifact.format().major_version() != 3 ||
      artifact.format().SerializeAsString() != capability::generatedValuesArtifactFormat().SerializeAsString() ||
      artifact.row_locator().SerializeAsString() != capability::physicalRowLocatorContract().SerializeAsString() ||
      !checksum(artifact.binding_checksum()) || !checksum(artifact.manifest_checksum()) ||
      artifact.read_epoch() != hex(artifact.manifest_checksum().digest()) ||
      artifact.source_id().empty() || artifact.source_snapshot().empty() ||
      detail.row_count() == 0 || detail.row_count() > kMaxRows ||
      detail.object_read_bytes() == 0 || detail.object_read_bytes() > kMaxBytes ||
      artifact.split_objects_size() == 0 || static_cast<uint64_t>(artifact.split_objects_size()) > 2 * kMaxRows) {
    throw std::invalid_argument("Generated witness read requires its exact v3 complete original direct leaf");
  }
  auto unsigned_artifact = artifact;
  unsigned_artifact.clear_binding_checksum();
  if (sha256(unsigned_artifact.SerializeAsString()) != artifact.binding_checksum().digest()) {
    throw std::invalid_argument("Generated witness artifact binding checksum differs");
  }
  const bool remote = artifact.has_original_generated_values_storage();
  const fs::path root(original_root);
  if (remote) requireRemoteRoot(artifact, original_root, tenant);
  else requireRoot(artifact, root, tenant);
  Prepared result;
  for (const auto& property : artifact.properties()) {
    if (property.name() != "vector_dimension") continue;
    if (result.dimension != 0 || !property.value().has_int64_value() ||
        property.value().int64_value() <= 0 ||
        property.value().int64_value() > 65'535) {
      throw std::invalid_argument("Generated witness has no exact vector dimension");
    }
    result.dimension = static_cast<uint32_t>(property.value().int64_value());
  }
  if (!result.dimension) throw std::invalid_argument("Generated witness has no exact vector dimension");
  uint64_t bytes = 0;
  uint64_t rows = 0;
  std::unordered_set<std::string> ids;
  for (const auto& object : artifact.split_objects()) {
    if (!ids.insert(object.object_id()).second ||
        object.size_bytes() > detail.object_read_bytes() - bytes) {
      throw std::invalid_argument("Generated witness exceeds its original immutable object budget");
    }
    if (remote) (void)requireRemoteObject(object, artifact.original_generated_values_storage());
    else requireObject(object, root);
    bytes += object.size_bytes();
    auto& pair = result.sources[object.source_object_id()];
    if (object.object_role() == "GENERATED_VALUES" && object.ordinal() == 0 && !pair.values) {
      pair.values = &object;
      if (object.row_count() > detail.row_count() - rows) {
        throw std::invalid_argument("Generated witness exceeds its original row count");
      }
      rows += object.row_count();
    } else if (object.object_role() == "ROW_LOCATORS" && object.ordinal() == 1 && !pair.locators) {
      pair.locators = &object;
    } else {
      throw std::invalid_argument("Generated witness original object roles are not exact");
    }
  }
  if (bytes != detail.object_read_bytes() || rows != detail.row_count()) {
    throw std::invalid_argument("Generated witness object and row totals differ");
  }
  for (const auto& [id, pair] : result.sources) {
    (void)id;
    if (!pair.values || !pair.locators || pair.values->row_count() != pair.locators->row_count()) {
      throw std::invalid_argument("Generated witness lacks an exact original locator pair");
    }
    if (remote && requireRemoteObject(*pair.values, artifact.original_generated_values_storage()) !=
        requireRemoteObject(*pair.locators, artifact.original_generated_values_storage())) {
      throw std::invalid_argument("Generated witness immutable roles differ from their original attempt");
    }
  }
  return result;
}

class GeneratedInputWitnessReadOperator final : public vx::exec::Operator {
 public:
  GeneratedInputWitnessReadOperator(int32_t id, vx::exec::DriverCtx* ctx,
      std::shared_ptr<const GeneratedInputWitnessReadNode> node)
      : Operator(ctx, node->outputType(), id, node->id(), "GeneratedInputWitnessRead"),
        node_(std::move(node)) {}

  bool needsInput() const override { return false; }
  void addInput(vx::RowVectorPtr) override {}
  bool isFinished() override { return finished_; }
  vx::exec::BlockingReason isBlocked(vx::ContinueFuture*) override {
    return vx::exec::BlockingReason::kNotBlocked;
  }

  vx::RowVectorPtr getOutput() override {
    if (finished_) return nullptr;
    finished_ = true;
    const auto& context = node_->context();
    const auto& detail = node_->detail();
    auto checkpoint = [&] {
      const auto now = std::chrono::duration_cast<std::chrono::milliseconds>(
          std::chrono::system_clock::now().time_since_epoch()).count();
      if (context.read_budget->stopped() || now >= context.deadline_epoch_ms) {
        throw std::runtime_error("Generated input witness read is cancelled or expired");
      }
    };
    checkpoint();
    auto prepared = prepare(detail, context.root, context.tenant);
    auto* pool = operatorCtx_->pool();
    velox::OperatorMemoryResource scratch(pool);
    auto displayed = vx::BaseVector::create(node_->outputType(),
        static_cast<vx::vector_size_t>(detail.row_count()), pool);
    auto row = std::dynamic_pointer_cast<vx::RowVector>(displayed);
    if (!row) throw std::runtime_error("Invalid generated witness result vector");
    const std::string authority = detail.artifact().has_original_generated_values_storage()
        ? detail.artifact().original_generated_values_storage().SerializeAsString() : std::string{};
    uint64_t remaining = detail.object_read_bytes();
    vx::vector_size_t output = 0;
    for (const auto& [source, pair] : prepared.sources) {
      checkpoint();
      // The same existing cache and read owner independently checksum-pin
      // both exact original files, with no alternate provider read path.
      auto values = resource::ImmutableArtifactCache::instance().materialize(
          *pair.values, remaining, context.read_budget, context.storage_binding, authority, {}, &scratch);
      remaining -= pair.values->size_bytes();
      auto locators = resource::ImmutableArtifactCache::instance().materialize(
          *pair.locators, remaining, context.read_budget, context.storage_binding, authority, {}, &scratch);
      remaining -= pair.locators->size_bytes();
      GeneratedValueSegmentReader segment(values.local_path, pair.values->row_count(),
          prepared.dimension, values.size_bytes, GeneratedValueSegment::kInputWitnessSchemaVersion);
      resource::OwnerVector<GeneratedValueRowWitness> observed(&scratch);
      observed.resize(pair.values->row_count());
      segment.readInputRoster(locators.local_path, observed, checkpoint);
      for (size_t ordinal = 0; ordinal < observed.size(); ++ordinal, ++output) {
        const auto& item = observed[ordinal];
        row->childAt(0)->asFlatVector<vx::StringView>()->set(output, vx::StringView(source));
        row->childAt(1)->asFlatVector<int64_t>()->set(output, static_cast<int64_t>(ordinal));
        row->childAt(2)->asFlatVector<int64_t>()->set(output, static_cast<int64_t>(item.physical_row_position));
        row->childAt(3)->asFlatVector<vx::StringView>()->set(output,
            vx::StringView(reinterpret_cast<const char*>(item.input.sha256.data()), item.input.sha256.size()));
        row->childAt(4)->asFlatVector<bool>()->set(output, item.input.present != 0);
        row->childAt(5)->asFlatVector<bool>()->set(output, item.output_present);
      }
    }
    checkpoint();
    if (remaining != 0 || static_cast<uint64_t>(output) != detail.row_count()) {
      throw std::runtime_error("Generated input witness result extent differs");
    }
    return row;
  }

 private:
  const std::shared_ptr<const GeneratedInputWitnessReadNode> node_;
  bool finished_{false};
};

class GeneratedInputWitnessReadTranslator final : public vx::exec::Operator::PlanNodeTranslator {
 public:
  std::unique_ptr<vx::exec::Operator> toOperator(vx::exec::DriverCtx* ctx, int32_t id,
      const vx::core::PlanNodePtr& node) override {
    auto read = std::dynamic_pointer_cast<const GeneratedInputWitnessReadNode>(node);
    if (!read) return nullptr;
    return std::make_unique<GeneratedInputWitnessReadOperator>(id, ctx, std::move(read));
  }
};
}  // namespace

const substrait::NamedStruct& generatedInputWitnessReadSchema() {
  static const auto output = [] {
    substrait::NamedStruct schema;
    for (auto name : {"source_object_id", "ordinal", "physical_position",
                     "input_sha256", "input_present", "output_present"}) schema.add_names(name);
    auto* fields = schema.mutable_struct_();
    fields->set_nullability(substrait::Type::NULLABILITY_REQUIRED);
    fields->add_types()->mutable_string()->set_nullability(substrait::Type::NULLABILITY_REQUIRED);
    fields->add_types()->mutable_i64()->set_nullability(substrait::Type::NULLABILITY_REQUIRED);
    fields->add_types()->mutable_i64()->set_nullability(substrait::Type::NULLABILITY_REQUIRED);
    fields->add_types()->mutable_binary()->set_nullability(substrait::Type::NULLABILITY_REQUIRED);
    fields->add_types()->mutable_bool_()->set_nullability(substrait::Type::NULLABILITY_REQUIRED);
    fields->add_types()->mutable_bool_()->set_nullability(substrait::Type::NULLABILITY_REQUIRED);
    return schema;
  }();
  return output;
}

void requireGeneratedInputWitnessRead(const proto::GeneratedInputWitnessReadDetail& detail,
    const std::string& original_root, const std::string& tenant) {
  (void)prepare(detail, original_root, tenant);
}

GeneratedInputWitnessReadNode::GeneratedInputWitnessReadNode(proto::GeneratedInputWitnessReadDetail detail,
    vx::RowTypePtr outputType, std::shared_ptr<const GeneratedInputWitnessReadContext> context)
    : PlanNode(detail.plan_node_id()), detail_(std::move(detail)), output_type_(std::move(outputType)),
      context_(std::move(context)) {
  if (!context_ || !context_->read_budget || context_->root.empty() || !output_type_ ||
      detail_.artifact().has_original_generated_values_storage() != !context_->storage_binding.empty() ||
      output_type_->size() != 6 || !output_type_->childAt(0)->isVarchar() ||
      !output_type_->childAt(1)->isBigint() || !output_type_->childAt(2)->isBigint() ||
      !output_type_->childAt(3)->isVarbinary() || !output_type_->childAt(4)->isBoolean() ||
      !output_type_->childAt(5)->isBoolean()) {
    throw std::invalid_argument("Generated witness requires its independently admitted digest-only source");
  }
}

void GeneratedInputWitnessReadNode::addDetails(std::stringstream& stream) const {
  stream << "row_count=" << detail_.row_count();
}

void registerGeneratedInputWitnessReadOperator() {
  vx::exec::Operator::registerOperator(std::make_unique<GeneratedInputWitnessReadTranslator>());
}

}  // namespace pangrova::artifact
