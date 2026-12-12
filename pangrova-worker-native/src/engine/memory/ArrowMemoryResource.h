// Copyright (c) Pangrova contributors. Licensed under the Apache License, Version 2.0.
#pragma once

#include "engine/resource/OwnerMemoryResource.h"

#include <arrow/memory_pool.h>

#include <algorithm>
#include <limits>
#include <stdexcept>

namespace pangrova::memory {

// Synchronous owner allocations charged to the existing Arrow task pool.
// No payload or cache lease can outlive this caller-owned resource.
class ArrowMemoryResource final : public resource::OwnerMemoryResource {
 public:
  explicit ArrowMemoryResource(arrow::MemoryPool& pool) : pool_(pool) {}

 private:
  static int64_t arrowAlignment(size_t alignment) {
    if (alignment > static_cast<size_t>(std::numeric_limits<int64_t>::max())) {
      throw std::bad_alloc();
    }
    return std::max<int64_t>(arrow::kDefaultBufferAlignment, static_cast<int64_t>(alignment));
  }

  void* do_allocate(size_t bytes, size_t alignment) override {
    if (bytes > static_cast<size_t>(std::numeric_limits<int64_t>::max())) throw std::bad_alloc();
    uint8_t* buffer = nullptr;
    auto status = pool_.Allocate(static_cast<int64_t>(bytes), arrowAlignment(alignment), &buffer);
    if (!status.ok()) throw std::runtime_error(status.ToString());
    return buffer;
  }

  void do_deallocate(void* buffer, size_t bytes, size_t alignment) override {
    pool_.Free(static_cast<uint8_t*>(buffer), static_cast<int64_t>(bytes), arrowAlignment(alignment));
  }

  bool do_is_equal(const resource::OwnerMemoryResource& other) const noexcept override {
    return this == &other;
  }

  arrow::MemoryPool& pool_;
};

}  // namespace pangrova::memory
