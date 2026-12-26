#include "capabilities/artifact/TrainingReadOperator.h"
#include "engine/columnar/StorageLogicalTypeContract.h"
#include "engine/velox/serde/CanonicalArrowSchema.h"

#include <algorithm>
#include <chrono>
#include <cctype>
#include <limits>
#include <iterator>
#include <arrow/record_batch.h>
#include <arrow/type.h>
#include <stdexcept>
#include <unordered_map>
#include <unordered_set>

#include "engine/resource/artifact/cache/ImmutableArtifactCache.h"
#include "capabilities/artifact/TabularExportWriter.h"
#include "engine/resource/VerifiedTabularRangeReader.h"
#include "capabilities/capability/FunctionContractEncoding.h"
#include "capabilities/capability/NativeCapabilityCatalog.h"
#include "engine/columnar/ColumnarImportLayout.h"
#include "engine/memory/ColumnarMemoryPool.h"
#include "engine/memory/ArrowMemoryResource.h"
#include "engine/observability/ColumnarReadMetrics.h"
#include "engine/resource/ExactObjectRoute.h"
#include "engine/resource/TaskObjectReadBudget.h"
#include "engine/velox/plan/CanonicalPlanSchema.h"
#include "engine/velox/serde/CanonicalArrowBatchBridge.h"
#include "engine/velox/serde/CanonicalVectorNames.h"
#include "velox/exec/Operator.h"

namespace pangrova::artifact {
namespace {

bool unknown(const google::protobuf::Message& message) {
  return !message.GetReflection()->GetUnknownFields(message).empty();
}

bool blank(const std::string& value) {
  return value.find_first_not_of(" \t\r\n") == std::string::npos;
}

void require(bool condition) {
  if (!condition) throw std::invalid_argument("Invalid immutable Training Dataset read contract");
}

void validate(const protocol::v2::TrainingReadDetail& read,
              const velox::TrainingReadTaskContext& context) {
  using namespace protocol::v2;
  constexpr auto signed_max = static_cast<uint64_t>(std::numeric_limits<int64_t>::max());
  require(!unknown(read) && !blank(read.plan_node_id()) && !blank(read.read_id()) &&
      read.read_id() == context.read_id && !blank(read.generation()) &&
      read.manifest_sha256().size() == 32 && read.schema_sha256().size() == 32 &&
      read.has_source_schema() && read.has_output_schema() &&
      read.schema_sha256() == capability::functionContractDigest(read.source_schema()) &&
      read.format().SerializeAsString() == capability::tabularExportFormat().SerializeAsString() &&
      read.split_row_count() <= signed_max && read.range_start() <= read.range_stop() &&
      read.range_stop() <= read.split_row_count() && read.object_ranges_size() > 0 &&
      read.object_ranges_size() <= 4096 && context.read_budget && context.deadline_epoch_ms > 0 &&
      context.max_batch_bytes > 0 && context.max_object_bytes > 0);
  require(read.source_logical_types_sha256() == capability::tabularVectorSchemaCommitment(
      read.source_schema(), read.source_logical_types()));
  std::unordered_map<std::string, velox::schema::Field> source;
  for (auto field : velox::schema::fields(read.source_schema())) {
    auto name = field.name;
    require(!blank(name) && source.emplace(std::move(name), std::move(field)).second);
  }
  std::vector<velox::schema::Field> projection;
  for (const auto& name : read.projection()) {
    const auto found = source.find(name);
    require(found != source.end());
    projection.push_back(found->second);
    source.erase(found);
  }
  require(!projection.empty() &&
      velox::schema::named(projection, &read.source_schema().struct_()).SerializeAsString() ==
          read.output_schema().SerializeAsString());

  require(!read.has_storage_authority() ||
      (read.storage_authority().has_catalog() && !context.storage_binding.empty()));
  const auto provider = read.has_storage_authority()
      ? resource::qualifiedArtifactProvider(read.storage_authority())
      : ExactObjectRevisionRef::PROVIDER_UNSPECIFIED;
  const bool oss = provider == ExactObjectRevisionRef::PROVIDER_OSS;
  const auto expected = read.range_stop() - read.range_start();
  uint64_t bytes = 0, rows = 0;
  std::unordered_set<std::string> object_ids, source_ids;
  std::string current_source;
  uint32_t previous_ordinal = 0;
  for (int i = 0; i < read.object_ranges_size(); ++i) {
    const auto& range = read.object_ranges(i);
    const auto& object = range.object();
    resource::requireQualifiedArtifactRevision(read.storage_authority(), object);
    const bool valid_version = [&] {
      if (oss) return object.size_bytes() <= (64ULL << 20);
      if (provider == ExactObjectRevisionRef::PROVIDER_UNSPECIFIED) return object.s3_version_id().empty();
      return provider == ExactObjectRevisionRef::PROVIDER_S3 &&
          object.opaque_uri().starts_with("s3://") && !blank(object.s3_version_id()) &&
          object.size_bytes() <= (64ULL << 20) &&
          object.s3_version_id() != "null" && object.s3_version_id().size() <= 1024 &&
          std::none_of(object.s3_version_id().begin(), object.s3_version_id().end(),
              [](unsigned char value) { return std::iscntrl(value); });
    }();
    const bool same_source = i > 0 && object.source_object_id() == current_source;
    require(range.has_object() && !unknown(range) && !unknown(object) &&
        !blank(object.object_id()) && object_ids.emplace(object.object_id()).second &&
        !blank(object.source_object_id()) && object.ordinal() < 1024 &&
        (same_source ? object.ordinal() == previous_ordinal + 1 :
            (source_ids.emplace(object.source_object_id()).second && (i == 0 || object.ordinal() == 0))) &&
        !blank(object.opaque_uri()) && object.encryption_key_ref().empty() &&
        object.object_role() == "TABULAR_DATA" && object.scope() == ARTIFACT_OBJECT_SCOPE_WORK_UNIT &&
        object.row_count() <= signed_max &&
        object.has_checksum() && !unknown(object.checksum()) &&
        object.checksum().algorithm() == Checksum::ALGORITHM_SHA256 &&
        object.checksum().digest().size() == 32 &&
        valid_version &&
        object.size_bytes() > 0 && object.size_bytes() <= context.max_object_bytes - bytes &&
        range.start_row() <= range.stop_row() && range.stop_row() <= object.row_count() &&
        range.stop_row() - range.start_row() <= expected - rows &&
        (expected != 0 || read.object_ranges_size() == 1) &&
        (expected == 0 || (range.start_row() < range.stop_row() &&
            (i == 0 || range.start_row() == 0) &&
            (i + 1 == read.object_ranges_size() || range.stop_row() == object.row_count()))));
    current_source = object.source_object_id();
    previous_ordinal = object.ordinal();
    bytes += object.size_bytes();
    rows += range.stop_row() - range.start_row();
  }
  require(rows == expected);
}

class TrainingReadOperator final : public facebook::velox::exec::Operator {
 public:
  TrainingReadOperator(int32_t id, facebook::velox::exec::DriverCtx* ctx,
      std::shared_ptr<const TrainingReadNode> node)
      : Operator(ctx, node->outputType(), id, node->id(), "TrainingRead"),
        node_(std::move(node)) {}

  bool needsInput() const override { return false; }
  void addInput(facebook::velox::RowVectorPtr) override {}
  bool isFinished() override { return finished_; }
  facebook::velox::exec::BlockingReason isBlocked(facebook::velox::ContinueFuture*) override {
    return facebook::velox::exec::BlockingReason::kNotBlocked;
  }

  facebook::velox::RowVectorPtr getOutput() override {
    if (finished_) return nullptr;
    try {
      if (!reader_) prepare();
      auto result = reader_->next(std::min<int64_t>(outputBatchRows(), 65'536));
      if (!result.ok()) throw std::runtime_error("Invalid training range batch");
      if (!*result) {
        finished_ = true;
        release();
        return nullptr;
      }
      if (logical_schema_) {
        auto typed = velox::bindCanonicalArrowSchema(*result, logical_schema_);
        for (const auto& column : projected_logical_types_) {
          capability::validateVectorResultArray(column.logical_type(), *typed->column(column.column_index()));
        }
      }
      // The verified reader may return a slice of an immutable IPC batch.
      // Velox's Arrow importer requires zero-based layouts, including nested
      // children. Reuse the task-owned layout bridge before transferring it.
      columnar::ColumnarImportUsage usage;
      auto normalized = columnar::normalizeImportLayout(**result, pool_, usage);
      observability::recordColumnarReadUsage(usage.copiedBytes, usage.allocatedOffsetBytes);
      if (!normalized.ok()) throw std::runtime_error("Invalid training range Arrow layout");
      auto batch = memory::retainColumnarBatch(*normalized, pool_);
      auto vector = velox::importArrowRecordBatch(*batch, operatorCtx_->pool());
      auto bound = std::dynamic_pointer_cast<facebook::velox::RowVector>(
          velox::bindCanonicalVectorNames(vector, node_->outputType()));
      if (!bound) throw std::runtime_error("Invalid bound training vector");
      return bound;
    } catch (const std::exception&) {
      release();
      // Artifact paths and backing-store errors are internal metadata.
      throw std::runtime_error("Training Dataset immutable range verification or read failed");
    }
  }

  void close() override {
    release();
    Operator::close();
  }

 private:
  bool stopped() const {
    const auto& context = node_->context();
    const auto now = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::system_clock::now().time_since_epoch()).count();
    return context.read_budget->stopped() || now >= context.deadline_epoch_ms;
  }

  void prepare() {
    const auto& detail = node_->detail();
    const auto& context = node_->context();
    auto& cache = resource::ImmutableArtifactCache::instance();
    pool_ = std::make_shared<memory::ColumnarMemoryPool>(operatorCtx_->pool()->shared_from_this());
    memory::ArrowMemoryResource scratch(*pool_);
    uint64_t remaining = context.max_object_bytes;
    std::vector<resource::TabularRangeFile> objects;
    for (const auto& range : detail.object_ranges()) {
      if (stopped()) throw std::runtime_error("Training range stopped");
      const auto& object = range.object();
      auto materialized = cache.materialize(object, remaining, context.read_budget,
          context.storage_binding, detail.has_storage_authority() ?
              detail.storage_authority().SerializeAsString() : std::string{},
          [this] { return stopped(); }, &scratch);
      remaining -= object.size_bytes();
      require(materialized.size_bytes == object.size_bytes());
      objects.push_back({materialized.local_path, object.size_bytes(),
          object.checksum().digest(), object.row_count(), range.start_row(), range.stop_row()});
      leases_.push_back(std::move(materialized));
    }
    const auto fields = velox::schema::fields(detail.source_schema());
    if (!detail.source_logical_types().empty()) {
      for (const auto& column : detail.source_logical_types()) {
        const auto& name = fields.at(column.column_index()).name;
        const auto& projection = detail.projection();
        const auto selected = std::find(projection.begin(), projection.end(), name);
        if (selected != projection.end()) {
          auto projected = column;
          projected.set_column_index(static_cast<uint32_t>(std::distance(projection.begin(), selected)));
          projected_logical_types_.push_back(std::move(projected));
        }
      }
      if (!projected_logical_types_.empty()) {
        logical_schema_ = velox::canonicalArrowSchema(detail.output_schema(), operatorCtx_->pool());
        for (const auto& column : projected_logical_types_) {
          capability::validateVectorResultField(column.logical_type(), *logical_schema_->field(column.column_index()));
        }
      }
    }
    std::vector<int> required;
    for (size_t column = 0; column < fields.size(); ++column) {
      if (!velox::schema::nullable(fields[column].type)) {
        required.push_back(static_cast<int>(column));
      }
    }
    auto result = resource::VerifiedTabularRangeReader::open(std::move(objects),
        tabularExportPhysicalSchema(node_->sourceType(), operatorCtx_->pool()),
        {detail.projection().begin(), detail.projection().end()},
        detail.range_stop() - detail.range_start(), context.max_object_bytes,
        context.max_batch_bytes, pool_.get(), [this] { return stopped(); }, std::move(required));
    if (!result.ok()) throw std::runtime_error("Invalid training range objects");
    reader_ = std::move(*result);
  }

  void release() {
    reader_.reset();
    leases_.clear();
    logical_schema_.reset();
    projected_logical_types_.clear();
    pool_.reset();
  }

  const std::shared_ptr<const TrainingReadNode> node_;
  std::vector<resource::MaterializedArtifact> leases_;
  std::shared_ptr<memory::ColumnarMemoryPool> pool_;
  std::unique_ptr<resource::VerifiedTabularRangeReader> reader_;
  std::shared_ptr<arrow::Schema> logical_schema_;
  std::vector<protocol::v2::ResultColumnLogicalType> projected_logical_types_;
  bool finished_{false};
};

class TrainingReadTranslator final : public facebook::velox::exec::Operator::PlanNodeTranslator {
 public:
  std::unique_ptr<facebook::velox::exec::Operator> toOperator(
      facebook::velox::exec::DriverCtx* ctx, int32_t id,
      const facebook::velox::core::PlanNodePtr& node) override {
    auto read = std::dynamic_pointer_cast<const TrainingReadNode>(node);
    if (!read) return nullptr;
    return std::make_unique<TrainingReadOperator>(id, ctx, std::move(read));
  }
};
}  // namespace

TrainingReadNode::TrainingReadNode(protocol::v2::TrainingReadDetail detail,
    facebook::velox::RowTypePtr source_type, facebook::velox::RowTypePtr output_type,
    std::shared_ptr<const velox::TrainingReadTaskContext> context)
    : PlanNode(detail.plan_node_id()), detail_(std::move(detail)),
      source_type_(std::move(source_type)), output_type_(std::move(output_type)),
      context_(std::move(context)) {
  require(context_ && source_type_ && output_type_);
  validate(detail_, *context_);
}

void TrainingReadNode::addDetails(std::stringstream& stream) const {
  stream << "objects=" << detail_.object_ranges_size()
         << ", rows=" << detail_.range_stop() - detail_.range_start();
}

void registerTrainingReadOperator() {
  facebook::velox::exec::Operator::registerOperator(std::make_unique<TrainingReadTranslator>());
}

}  // namespace pangrova::artifact
