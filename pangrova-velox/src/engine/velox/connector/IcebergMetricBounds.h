#pragma once

#include <string_view>

#include "velox/vector/BaseVector.h"

namespace pangrova::velox {

void validateIcebergMetricType(std::string_view icebergType, const facebook::velox::TypePtr& output);
void setIcebergMetricBound(std::string_view icebergType, std::string_view bytes,
    const facebook::velox::VectorPtr& output, facebook::velox::vector_size_t row);

}  // namespace pangrova::velox
