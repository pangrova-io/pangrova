// Copyright (c) Pangrova contributors. Licensed under the Apache License, Version 2.0.
#pragma once

#include <cstdint>

namespace pangrova::lance::blob_input {
inline constexpr uint32_t kMaxInputs = 256;
inline constexpr uint64_t kMaxRows = 4096;
inline constexpr uint64_t kMaxInputBytes = 256ULL * 1024 * 1024;
inline constexpr uint64_t kMaxBatchBytes = 16ULL * 1024 * 1024;
inline constexpr uint64_t kMaxSchemaBytes = 16ULL * 1024 * 1024;
}  // namespace pangrova::lance::blob_input
