#include "engine/velox/plan/MaintenanceSortInput.h"

#include <limits>
#include <stdexcept>
#include <unordered_set>
#include <utility>

#include <arrow/type.h>

#include "engine/columnar/CanonicalOrderedBatch.h"
#include "engine/columnar/ColumnarImportLayout.h"
#include "engine/memory/ColumnarMemoryPool.h"
#include "engine/velox/serde/CanonicalArrowBatchBridge.h"
#include "engine/velox/serde/CanonicalVectorNames.h"
#include "velox/core/Expressions.h"
#include "velox/exec/Operator.h"

namespace pangrova::velox {
namespace {
using namespace facebook::velox;

class MaintenanceSortInputNode final : public core::PlanNode {
 public:
  explicit MaintenanceSortInputNode(MaintenanceSortInputSpec input)
      : PlanNode("maintenance-sort-input"), input_(std::move(input)) {}

  const RowTypePtr& outputType() const override { return input_.row_type; }
  const std::vector<core::PlanNodePtr>& sources() const override { return sources_; }
  bool requiresSingleThread() const override { return true; }
  std::string_view name() const override { return "MaintenanceSortInput"; }
  const MaintenanceSortInputSpec& input() const { return input_; }

 private:
  void addDetails(std::stringstream& stream) const override {
    stream << "rows=" << input_.expected_rows << ", batchRows=" << input_.max_batch_rows;
  }
  const MaintenanceSortInputSpec input_;
  const std::vector<core::PlanNodePtr> sources_;
};

class MaintenanceSortInputOperator final : public exec::Operator {
 public:
  MaintenanceSortInputOperator(int32_t id, exec::DriverCtx* context,
      std::shared_ptr<const MaintenanceSortInputNode> node)
      : Operator(context, node->outputType(), id, node->id(), "MaintenanceSortInput"),
        node_(std::move(node)) {}

  bool needsInput() const override { return false; }
  void addInput(RowVectorPtr) override {}
  bool isFinished() override { return finished_; }
  exec::BlockingReason isBlocked(ContinueFuture*) override {
    return exec::BlockingReason::kNotBlocked;
  }

  RowVectorPtr getOutput() override {
    if (finished_) return nullptr;
    const auto& input = node_->input();
    input.require_active();
    if (!pool_) {
      // The existing Velox operator pool is the actual task memory owner.
      pool_ = std::make_shared<memory::ColumnarMemoryPool>(operatorCtx_->pool()->shared_from_this());
    }
    auto batch = input.next(pool_.get());
    if (!batch) {
      if (observed_ != input.expected_rows) {
        throw std::runtime_error("Maintenance sort stream differs from the original physical row count");
      }
      input.require_active();
      finished_ = true;
      return nullptr;
    }
    const auto rows = batch->num_rows();
    auto exact = columnar::validateCanonicalOrderedBatch(*batch, *input.schema, input.stable_ordinal,
        observed_, input.expected_rows, input.max_batch_rows, input.max_batch_bytes);
    if (!exact.ok()) throw std::runtime_error("Maintenance sort batch differs from its original typed input");
    // Share the established task-owned zero-based Arrow layout and retain
    // the native pool until the imported vectors actually release the buffers.
    columnar::ColumnarImportUsage usage;
    auto normalized = columnar::normalizeImportLayout(*batch, pool_, usage);
    if (!normalized.ok()) throw std::runtime_error("Invalid maintenance sort Arrow layout");
    auto owned = memory::retainColumnarBatch(*normalized, pool_);
    auto vector = importArrowRecordBatch(*owned, operatorCtx_->pool());
    auto result = std::dynamic_pointer_cast<RowVector>(bindCanonicalVectorNames(vector, node_->outputType()));
    if (!result || result->size() != rows) throw std::runtime_error("Invalid maintenance sort input vector");
    observed_ += rows;
    input.require_active();
    return result;
  }

  void close() override {
    pool_.reset();
    Operator::close();
  }

 private:
  const std::shared_ptr<const MaintenanceSortInputNode> node_;
  std::shared_ptr<memory::ColumnarMemoryPool> pool_;
  int64_t observed_{0};
  bool finished_{false};
};

class MaintenanceSortInputTranslator final : public exec::Operator::PlanNodeTranslator {
 public:
  std::unique_ptr<exec::Operator> toOperator(exec::DriverCtx* context, int32_t id,
      const core::PlanNodePtr& node) override {
    auto input = std::dynamic_pointer_cast<const MaintenanceSortInputNode>(node);
    if (!input) return nullptr;
    return std::make_unique<MaintenanceSortInputOperator>(id, context, std::move(input));
  }
};

void require(bool valid) {
  if (!valid) throw std::invalid_argument("Invalid original maintenance sort input contract");
}
}  // namespace

facebook::velox::core::PlanNodePtr makeMaintenanceSortPlan(
    MaintenanceSortInputSpec input, const std::vector<MaintenanceSortKey>& keys) {
  using namespace facebook::velox;
  require(input.schema && input.row_type && input.expected_rows >= 0
      && input.max_batch_rows > 0 && input.max_batch_rows <= std::numeric_limits<int32_t>::max()
      && input.max_batch_bytes > 0 && input.next && input.require_active
      && static_cast<size_t>(input.schema->num_fields()) == input.row_type->size()
      && input.stable_ordinal >= 0 && input.stable_ordinal < input.schema->num_fields()
      && !keys.empty());
  const auto& ordinal = input.schema->field(input.stable_ordinal);
  require(!ordinal->nullable() && ordinal->type()->id() == arrow::Type::INT64
      && input.row_type->childAt(input.stable_ordinal)->kind() == TypeKind::BIGINT);
  std::unordered_set<std::string> names;
  for (int i = 0; i < input.schema->num_fields(); ++i) {
    require(!input.row_type->nameOf(i).empty() && names.emplace(input.row_type->nameOf(i)).second);
  }
  std::vector<core::FieldAccessTypedExprPtr> sorting_keys;
  std::vector<core::SortOrder> sorting_orders;
  std::unordered_set<uint32_t> used;
  const auto field = [&](uint32_t index) {
    return std::make_shared<core::FieldAccessTypedExpr>(
        input.row_type->childAt(index), input.row_type->nameOf(index));
  };
  for (const auto& key : keys) {
    require(key.ordinal < input.row_type->size()
        && key.ordinal != static_cast<uint32_t>(input.stable_ordinal) && used.emplace(key.ordinal).second);
    sorting_keys.push_back(field(key.ordinal));
    sorting_orders.emplace_back(key.ascending, key.nulls_first);
  }
  sorting_keys.push_back(field(input.stable_ordinal));
  sorting_orders.emplace_back(true, false);
  auto source = std::make_shared<MaintenanceSortInputNode>(std::move(input));
  return std::make_shared<core::OrderByNode>("maintenance-sort", std::move(sorting_keys),
      std::move(sorting_orders), /*isPartial=*/false, std::move(source));
}

void registerMaintenanceSortInputOperator() {
  facebook::velox::exec::Operator::registerOperator(std::make_unique<MaintenanceSortInputTranslator>());
}

}  // namespace pangrova::velox
