#pragma once

#include <cstdio>
#include <stdexcept>

#include "engine/delete/EqualityDeleteKey.h"
#include "velox/type/Type.h"
#include "velox/vector/FlatVector.h"

namespace pangrova::delete_filter {

// Both inputs use the same typed representation after the caller flattens its
// Velox children. A missing or unsupported binding must not become an empty key.
inline void appendEqualityVectorKey(
    std::string& key,
    const facebook::velox::BaseVector& field,
    facebook::velox::vector_size_t row,
    size_t limit = std::numeric_limits<size_t>::max()) {
  using namespace facebook::velox;
  if (field.isNullAt(row)) {
    appendNullEqualityKey(key, limit);
    return;
  }
  auto append = [&](std::string_view value) { appendEqualityKey(key, value, limit); };
  switch (field.typeKind()) {
    case TypeKind::VARCHAR:
    case TypeKind::VARBINARY: {
      auto value = field.asFlatVector<StringView>()->valueAt(row);
      append(std::string_view(value.data(), value.size()));
      return;
    }
    case TypeKind::BIGINT:
      append(std::to_string(field.asFlatVector<int64_t>()->valueAt(row)));
      return;
    case TypeKind::INTEGER:
      append(std::to_string(field.asFlatVector<int32_t>()->valueAt(row)));
      return;
    case TypeKind::SMALLINT:
      append(std::to_string(field.asFlatVector<int16_t>()->valueAt(row)));
      return;
    case TypeKind::TINYINT:
      append(std::to_string(field.asFlatVector<int8_t>()->valueAt(row)));
      return;
    case TypeKind::BOOLEAN:
      append(field.asFlatVector<bool>()->valueAt(row) ? "true" : "false");
      return;
    case TypeKind::DOUBLE: {
      char text[32];
      std::snprintf(text, sizeof(text), "%.17g", field.asFlatVector<double>()->valueAt(row));
      append(text);
      return;
    }
    case TypeKind::REAL: {
      char text[32];
      std::snprintf(text, sizeof(text), "%.9g", field.asFlatVector<float>()->valueAt(row));
      append(text);
      return;
    }
    case TypeKind::TIMESTAMP:
      append(std::to_string(field.asFlatVector<Timestamp>()->valueAt(row).toMicros()));
      return;
    case TypeKind::HUGEINT: {
      auto value = field.asFlatVector<folly::int128_t>()->valueAt(row);
      append(std::string_view(reinterpret_cast<const char*>(&value), sizeof(value)));
      return;
    }
    default:
      throw std::runtime_error("Unsupported Iceberg equality delete key type");
  }
}

}  // namespace pangrova::delete_filter
