// Copyright (c) Pangrova contributors. Licensed under the Apache License, Version 2.0.
#pragma once

#include "lance_c_ffi.h"

#include <cstdint>
#include <stdexcept>
#include <unordered_set>
#include <vector>

namespace pangrova::lance::detail {
// The private Rust writer's existing total field/row fact capacity, shared
// across the admitted media fields. The schema-order snapshot never uses
// field ordinal as identity. Eligibility is decided by the original host.
template <class ReadOrdinal>
std::vector<int32_t> freezeBlobStageFieldIds(const LanceCBlobStageInfo& info, ReadOrdinal read) {
  constexpr uint64_t kMaxMediaFacts = PANGROVA_LANCE_C_FFI_MAX_BLOB_FACTS;
  if (info.blob_field_count == 0 || info.blob_field_count > kMaxMediaFacts ||
      info.row_count == 0 || info.row_count > kMaxMediaFacts / info.blob_field_count) {
    throw std::runtime_error("Sealed managed Blob fields exceed original fact capacity");
  }
  std::vector<int32_t> ids;
  std::unordered_set<int32_t> seen;
  ids.reserve(info.blob_field_count);
  for (uint32_t ordinal = 0; ordinal < info.blob_field_count; ++ordinal) {
    const int32_t id = read(ordinal);
    if (id < 0 || !seen.insert(id).second) {
      throw std::runtime_error("SDK managed Blob field IDs must be distinct and nonnegative");
    }
    ids.push_back(id);
  }
  return ids;
}
}  // namespace pangrova::lance::detail
