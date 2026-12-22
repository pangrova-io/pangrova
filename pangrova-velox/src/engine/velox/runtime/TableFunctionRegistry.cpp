// Copyright (c) Pangrova contributors. All rights reserved.
// Licensed under the Apache License, Version 2.0.

#include "engine/velox/runtime/TableFunctionRegistry.h"

#include <iostream>
#include <stdexcept>

#include "StructuralContractIdentities.h"
#include "velox/common/base/Exceptions.h"
#include "velox/core/Expressions.h"
#include "velox/vector/DecodedVector.h"

namespace pangrova::velox {

namespace {

using namespace facebook::velox;

// DecodedVector borrows storage. Keep the column alive until the last
// continuation has left the batch, including nested dictionary encodings.
struct IntegerColumn {
  explicit IntegerColumn(VectorPtr source) : values(std::move(source)), decoded(*values) {}
  VectorPtr values;
  DecodedVector decoded;
};

struct IntegerArgument {
  const char* name;
  int64_t literal;
  std::shared_ptr<const IntegerColumn> column;

  int64_t at(vector_size_t row) const {
    if (!column) return literal;
    const auto& decoded = column->decoded;
    VELOX_USER_CHECK(!decoded.isNullAt(row),
        "GENERATE_SERIES: argument '{}' must not be NULL at row {}", name, row);
    return column->values->typeKind() == TypeKind::BIGINT
        ? decoded.valueAt<int64_t>(row) : decoded.valueAt<int32_t>(row);
  }
};

TableFunctionRegistry::RowGenerator bindGenerateSeries(
    const RowVectorPtr& input, const std::vector<core::TypedExprPtr>& arguments) {
  VELOX_USER_CHECK(
      arguments.size() == 2 || arguments.size() == 3,
      "GENERATE_SERIES requires 2 or 3 arguments (start, stop[, step]), got {}",
      arguments.size());
  std::unordered_map<column_index_t, std::shared_ptr<const IntegerColumn>> columns;
  auto bind = [&](const core::TypedExprPtr& expr, const char* name) -> IntegerArgument {
    VELOX_USER_CHECK(expr->type()->kind() == TypeKind::BIGINT || expr->type()->kind() == TypeKind::INTEGER,
        "GENERATE_SERIES: argument '{}' must be an integer type, got {}", name, expr->type()->toString());
    if (const auto literal = std::dynamic_pointer_cast<const core::ConstantTypedExpr>(expr)) {
      VELOX_USER_CHECK(!literal->value().isNull(), "GENERATE_SERIES: argument '{}' must not be NULL", name);
      return {name, literal->type()->kind() == TypeKind::BIGINT
          ? literal->value().value<int64_t>() : literal->value().value<int32_t>(), nullptr};
    }
    const auto field = std::dynamic_pointer_cast<const core::FieldAccessTypedExpr>(expr);
    VELOX_USER_CHECK(field && input,
        "GENERATE_SERIES: argument '{}' must be a constant or field reference", name);
    const auto channel = input->type()->asRow().getChildIdx(field->name());
    const auto& child = input->childAt(channel);
    VELOX_USER_CHECK(child && child->type()->equivalent(*expr->type()),
        "GENERATE_SERIES: argument '{}' does not match input field '{}'", name, field->name());
    auto& column = columns[channel];
    if (!column) column = std::make_shared<IntegerColumn>(child);
    return {name, 0, column};
  };
  auto first = bind(arguments[0], "start");
  auto last = bind(arguments[1], "stop");
  auto stride = arguments.size() == 3 ? bind(arguments[2], "step") : IntegerArgument{"step", 1, nullptr};
  return [first, last, stride](vector_size_t row, std::span<int64_t> outputValues,
      std::span<vector_size_t> inputRowIndices, std::optional<int64_t>& continuation) -> size_t {
    VELOX_CHECK_EQ(outputValues.size(), inputRowIndices.size());
    VELOX_CHECK(!outputValues.empty());
    const auto start = first.at(row);
    const auto stop = last.at(row);
    const auto step = stride.at(row);
    VELOX_USER_CHECK_NE(step, 0, "GENERATE_SERIES: step must not be zero");

    bool empty_series = (step > 0 && start > stop) || (step < 0 && start < stop);
    if (empty_series) {
      continuation.reset();
      return 0;
    }

    size_t count = 0;
    int64_t value = continuation.value_or(start);
    continuation.reset();
    while (count < outputValues.size()) {
      outputValues[count] = value;
      inputRowIndices[count] = row;
      ++count;
      const auto next = static_cast<__int128>(value) + step;
      if (step > 0 ? next > stop : next < stop) {
        continuation.reset();
        break;
      }
      value = static_cast<int64_t>(next);
      continuation = value;
    }
    return count;
  };
}

}  // namespace

void TableFunctionRegistry::registerFunction(
    const std::string& name, Binder binder) {
  if (!binder) throw std::invalid_argument("Table function requires a batch binder");
  if (name.empty()) {
    throw std::runtime_error(
        "Table function registration failed: function name must not be empty");
  }
  auto [it, inserted] = registry_.emplace(name, std::move(binder));
  if (!inserted) {
    throw std::runtime_error(
        "Table function registration failed: '" + name +
        "' is already registered");
  }
  std::cerr << "level=INFO event=table_function_registered"
            << " name=" << name << std::endl;
}

TableFunctionRegistry::Binder TableFunctionRegistry::resolve(
    const std::string& name) const {
  auto it = registry_.find(name);
  if (it == registry_.end()) {
    return nullptr;
  }
  return it->second;
}

bool TableFunctionRegistry::isRegistered(const std::string& name) const {
  return registry_.count(name) > 0;
}

void TableFunctionRegistry::registerBuiltins() {
  registerFunction(pangrova::capability::generated::pangrova_table_generate_series.id,
                   bindGenerateSeries);

  std::cerr << "level=INFO event=table_function_builtins_registered"
            << " count=" << registry_.size() << std::endl;
}

size_t TableFunctionRegistry::count() const {
  return registry_.size();
}

}  // namespace pangrova::velox
