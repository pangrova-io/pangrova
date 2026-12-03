// Copyright (c) Pangrova contributors. All rights reserved.
// Licensed under the Apache License, Version 2.0.

#pragma once

#include <functional>
#include <span>
#include <string>

namespace pangrova::vector::ann {

/**
 * Writes the existing headerless little-endian FLOAT raw-vector companion.
 * The caller owns local scratch and the source allocation until completion.
 * Cancellation or a partial/failed write throws; it never reports a successful
 * object or deletes the caller's scratch path.
 */
void writeRawVectorSidecar(const std::string& path, std::span<const float> values,
                           const std::function<void()>& checkpoint = [] {});

}  // namespace pangrova::vector::ann
