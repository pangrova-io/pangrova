// Copyright (c) Pangrova contributors. All rights reserved.
// Licensed under the Apache License, Version 2.0.

#pragma once

#include <cstddef>
#include <cstdint>
#include <functional>
#include <span>
#include <string_view>

#include "engine/resource/OwnerMemoryResource.h"

namespace pangrova::resource {

/** Driver-local reader of an already selected immutable float-vector source.
 * Format validation and the original cache/source lease remain with the
 * caller's format owner; the executor borrows only exact admitted rows. */
class SelectedFloatVectorReader {
 public:
  virtual ~SelectedFloatVectorReader() = default;
  virtual uint32_t dimension() const noexcept = 0;
  virtual size_t maxRowsPerRead() const noexcept = 0;
  virtual void readRows(uint64_t first, size_t count, std::span<float> destination,
      const std::function<void(size_t, bool)>& validity,
      const std::function<void()>& checkpoint) = 0;
};

// A view of a previously resolved physical row. The original query row is
// represented by its position in the batch; this component discovers no rows.
struct SelectedVectorReadKey final {
  std::string_view source;
  uint64_t ordinal;
};

/**
 * Coalesces already selected float-vector rows by immutable source and
 * adjacent ordinal, then scatters them back into their original query order.
 * The caller supplies the same exact selected readers and task memory owner.
 */
class SelectedVectorBatchRead final {
 public:
  static void read(size_t rows, uint32_t dimension, std::span<float> output,
      const std::function<SelectedVectorReadKey(size_t)>& keyAt,
      const std::function<SelectedFloatVectorReader&(size_t)>& openSource,
      const std::function<void(size_t, bool)>& validity,
      OwnerMemoryResource& owner, const std::function<void()>& checkpoint);
};

}  // namespace pangrova::resource
