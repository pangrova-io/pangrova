// Copyright (c) Pangrova contributors. All rights reserved.
// Licensed under the Apache License, Version 2.0.

#pragma once

#include <cstddef>
#include <cstdint>
#include <functional>
#include <span>
#include <string_view>

#include "engine/resource/OwnerMemoryResource.h"

namespace pangrova::artifact {

class GeneratedValueSegmentReader;

// A view of a previously resolved physical row. The original query row is
// represented by its position in the batch; this component discovers no rows.
struct GeneratedValueReadKey final {
  std::string_view source;
  uint64_t ordinal;
};

/**
 * Coalesces already selected generated-value rows by immutable source and
 * adjacent ordinal, then scatters them back into their original query order.
 * The caller supplies the same exact segment readers and task memory owner.
 */
class GeneratedValueBatchRead final {
 public:
  static void read(size_t rows, uint32_t dimension, std::span<float> output,
      const std::function<GeneratedValueReadKey(size_t)>& keyAt,
      const std::function<GeneratedValueSegmentReader&(size_t)>& openSource,
      const std::function<void(size_t, bool)>& validity,
      resource::OwnerMemoryResource& owner, const std::function<void()>& checkpoint);
};

}  // namespace pangrova::artifact
