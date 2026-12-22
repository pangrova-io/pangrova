// Copyright (c) Pangrova contributors. All rights reserved.
// Licensed under the Apache License, Version 2.0.

#pragma once

#include <cstdint>
#include <functional>
#include <memory>
#include <string>

#include "vector/diskann/VamanaGraph.h"

namespace pangrova::vector::diskann {

/** Typed access to Vamana artifacts through the shared parsed-artifact cache. */
class DiskAnnIndexCache final {
 public:
  static DiskAnnIndexCache& instance();

  // Returns cached index or loads from disk. Returns nullptr on load failure.
  std::shared_ptr<VamanaIndex> getOrLoad(
      const std::string& path, int64_t dimension,
      const std::function<void()>& checkpoint = {});

  // Explicitly evict an entry.
  void evict(const std::string& path);

 private:
  DiskAnnIndexCache() = default;
};

}  // namespace pangrova::vector::diskann
