// Copyright (c) Pangrova contributors. All rights reserved.
// Licensed under the Apache License, Version 2.0.
#pragma once

#include <cstddef>
#include <cstdint>
#include <functional>
#include <vector>

namespace pangrova::vector::hnsw::detail {

using LevelGraph = std::vector<std::vector<std::vector<int64_t>>>;
using VertexDistance = std::function<double(uint32_t, uint32_t)>;

/** Bounded transient allocation estimate for the build-only connectivity proof. */
uint64_t connectivityScratchBytes(uint64_t count);

/**
 * Establish strong base-layer connectivity at the existing degree bound.
 * Construction orders each adjacency by metric distance and ordinal before
 * this call. Higher layers are not modified; healthy graphs are byte stable.
 */
void ensureLevelZeroConnectivity(LevelGraph& graph, size_t maximum, const VertexDistance& distance);

}  // namespace pangrova::vector::hnsw::detail
