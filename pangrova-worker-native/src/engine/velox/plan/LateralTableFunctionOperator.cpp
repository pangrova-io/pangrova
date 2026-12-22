// LateralTableFunctionOperator: Velox operator for lateral/correlated table
// function invocations (GENERATE_SERIES with correlated arguments).
//
// Executes the table function once per input row and produces the cross-product
// of input row columns and function output columns.
#include "engine/velox/plan/LateralTableFunctionOperator.h"

#include <algorithm>
#include <stdexcept>

#include "velox/common/base/Exceptions.h"
#include "velox/core/Expressions.h"
#include "velox/exec/Task.h"
#include "velox/vector/FlatVector.h"
#include "velox/vector/LazyVector.h"
#include "engine/velox/runtime/TableFunctionRegistry.h"

// Forward declaration of globalTableFunctionRegistry (defined in RuntimeInitializer).
namespace pangrova::jni {
pangrova::velox::TableFunctionRegistry* globalTableFunctionRegistry();
}  // namespace pangrova::jni

namespace pangrova::velox {

LateralTableFunctionOperator::LateralTableFunctionOperator(
    int32_t operatorId,
    facebook::velox::exec::DriverCtx* driverCtx,
    const std::shared_ptr<const TableFunctionNode>& node)
    : Operator(
          driverCtx,
          node->outputType(),
          operatorId,
          node->id(),
          "LateralTableFunction"),
      function_name_(node->functionName()),
      arguments_(node->arguments()),
      input_column_count_(
          node->sources().empty()
              ? 0
              : node->sources()[0]->outputType()->size()) {
  VELOX_USER_CHECK(
      !node->sources().empty(),
      "LateralTableFunctionOperator requires an input source (lateral join)");
  auto* registry = pangrova::jni::globalTableFunctionRegistry();
  VELOX_USER_CHECK(
      registry != nullptr && registry->isRegistered(function_name_),
      "LateralTableFunctionOperator: function '{}' is not registered",
      function_name_);
  bind_ = registry->resolve(function_name_);
  VELOX_USER_CHECK(
      bind_ != nullptr,
      "LateralTableFunctionOperator: function '{}' has no argument binder",
      function_name_);
}

void LateralTableFunctionOperator::addInput(
    facebook::velox::RowVectorPtr input) {
  VELOX_CHECK(!input_ && input);
  if (input->size() == 0) return;
  row_generator_ = bind_(input, arguments_);
  input_ = std::move(input);
  current_input_row_ = 0;
  continuation_.reset();
}

facebook::velox::RowVectorPtr LateralTableFunctionOperator::getOutput() {
  using namespace facebook::velox;
  if (!input_) return nullptr;
  const auto capacity = std::min(outputBatchRows(), outputBatchRows(sizeof(int64_t) + sizeof(vector_size_t)));
  VELOX_CHECK_GT(capacity, 0);
  auto indices = allocateIndices(capacity, pool());
  auto series = BaseVector::create<FlatVector<int64_t>>(BIGINT(), capacity, pool());
  auto* values = series->mutableRawValues();
  auto* rows = indices->asMutable<vector_size_t>();
  vector_size_t count = 0;
  while (count < capacity && current_input_row_ < input_->size()) {
    if (operatorCtx_->task()->isCancelled()) {
      throw std::runtime_error("Lateral table function task cancelled");
    }
    // Bound work between cancellation checks even for a single huge range.
    const auto room = std::min<size_t>(capacity - count, 1024);
    const auto produced = row_generator_(current_input_row_, {values + count, room},
        {rows + count, room}, continuation_);
    VELOX_CHECK_LE(produced, room);
    VELOX_CHECK(produced > 0 || !continuation_, "Table function made no progress");
    count += static_cast<vector_size_t>(produced);
    if (!continuation_) ++current_input_row_;
  }
  if (count == 0) {
    releaseInput();
    return nullptr;
  }

  series->resize(count);
  indices->setSize(count * sizeof(vector_size_t));
  std::vector<VectorPtr> columns;
  columns.reserve(input_column_count_ + 1);
  for (size_t column = 0; column < input_column_count_; ++column) {
    const auto& source = input_->childAt(column);
    // Multiple outstanding dictionaries cannot wrap the same unloaded lazy
    // vector. Load only when the first nonempty result needs this payload.
    auto base = isLazyNotLoaded(*source) ? BaseVector::loadedVectorShared(source) : source;
    columns.push_back(BaseVector::wrapInDictionary(nullptr, indices, count, std::move(base)));
  }
  columns.push_back(std::move(series));
  if (current_input_row_ == input_->size()) releaseInput();
  return std::make_shared<RowVector>(pool(), outputType_, nullptr, count, std::move(columns));
}

void LateralTableFunctionOperator::releaseInput() {
  row_generator_ = nullptr;
  continuation_.reset();
  input_.reset();
}

void LateralTableFunctionOperator::close() {
  releaseInput();
  Operator::close();
}

bool LateralTableFunctionOperator::isFinished() {
  return noMoreInput_ && !input_;
}

facebook::velox::exec::BlockingReason LateralTableFunctionOperator::isBlocked(
    facebook::velox::ContinueFuture* /*future*/) {
  return facebook::velox::exec::BlockingReason::kNotBlocked;
}

// --- PlanNodeTranslator ---

std::unique_ptr<facebook::velox::exec::Operator>
LateralTableFunctionTranslator::toOperator(
    facebook::velox::exec::DriverCtx* ctx,
    int32_t id,
    const facebook::velox::core::PlanNodePtr& node) {
  auto table_func_node =
      std::dynamic_pointer_cast<const TableFunctionNode>(node);
  if (!table_func_node) {
    return nullptr;
  }
  // Only handle the lateral case (node has input sources).
  if (table_func_node->sources().empty()) {
    return nullptr;
  }
  auto* registry = pangrova::jni::globalTableFunctionRegistry();
  if (!registry || !registry->isRegistered(table_func_node->functionName())) {
    return nullptr;
  }
  return std::make_unique<LateralTableFunctionOperator>(
      id, ctx, table_func_node);
}

// --- Registration ---

void registerLateralTableFunctionOperator() {
  facebook::velox::exec::Operator::registerOperator(
      std::make_unique<LateralTableFunctionTranslator>());
}

}  // namespace pangrova::velox
