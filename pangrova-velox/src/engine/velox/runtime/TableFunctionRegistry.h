// Copyright (c) Pangrova contributors. All rights reserved.
// Licensed under the Apache License, Version 2.0.

// TableFunctionRegistry: Registration point for table-valued functions.
// A binder prepares typed argument readers for one input batch. The
// operator owns the resulting generator across all continuation batches.
// Built-in functions (GENERATE_SERIES) are registered during
// NativeEngineLifecycle initialization. Custom functions can be registered
// via registerFunction() before query execution begins.
//
// @NotThreadSafe — Registration must complete during single-threaded
// initialization. isRegistered() is safe for concurrent read access after
// initialization completes.
//
// Placement: velox/runtime/ — Velox runtime lifecycle management.
#pragma once

#include <cstdint>
#include <functional>
#include <optional>
#include <span>
#include <string>
#include <unordered_map>
#include <vector>

#include "velox/core/Expressions.h"
#include "velox/vector/ComplexVector.h"
#include "velox/common/memory/Memory.h"

namespace pangrova::velox {

// Registry for table-valued functions available to the native engine.
//
// @NotThreadSafe — Registration must complete during single-threaded
// initialization. resolve()/isRegistered() are safe for concurrent
// read access after initialization completes.
class TableFunctionRegistry {
 public:
  // Writes to the unused suffix of the operator-owned buffers. A nonempty
  // continuation identifies the next value of this same input row.
  using RowGenerator = std::function<size_t(
      facebook::velox::vector_size_t row,
      std::span<int64_t> outputValues,
      std::span<facebook::velox::vector_size_t> inputRowIndices,
      std::optional<int64_t>& continuation)>;
  using Binder = std::function<RowGenerator(
      const facebook::velox::RowVectorPtr& input,
      const std::vector<facebook::velox::core::TypedExprPtr>& arguments)>;

  void registerFunction(const std::string& name, Binder binder);
  Binder resolve(const std::string& name) const;

  // Check whether a function name is registered.
  bool isRegistered(const std::string& name) const;

  // Register all built-in table functions (e.g., GENERATE_SERIES).
  // Called once during NativeEngineLifecycle initialization.
  void registerBuiltins();

  // Number of registered table functions.
  size_t count() const;

 private:
  std::unordered_map<std::string, Binder> registry_;
};

}  // namespace pangrova::velox
