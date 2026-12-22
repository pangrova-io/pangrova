// Copyright (c) Pangrova contributors. All rights reserved.
// Licensed under the Apache License, Version 2.0.
#pragma once

#include <cstddef>
#include <cstdint>
#include <functional>

#include "engine/resource/OwnerMemoryResource.h"

namespace pangrova::vector::hnsw::detail {

using Neighbors = resource::OwnerVector<int64_t>;
using Levels = resource::OwnerVector<Neighbors>;
using LevelGraph = resource::OwnerVector<Levels>;
using VertexDistance = std::function<double(uint32_t, uint32_t)>;

/** Bounded transient allocation estimate for the build-only connectivity proof. */
uint64_t connectivityScratchBytes(uint64_t count);

/**
 * Establish strong base-layer connectivity at the existing degree bound.
 * Construction orders each adjacency by metric distance and ordinal before
 * this call. Higher layers are not modified; healthy graphs are byte stable.
 * The graph owner also owns all transient connectivity work.
 */
void ensureLevelZeroConnectivity(LevelGraph& graph, size_t maximum, const VertexDistance& distance,
    const std::function<void()>& checkpoint = [] {});

}  // namespace pangrova::vector::hnsw::detail
