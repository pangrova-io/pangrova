// Copyright (c) Pangrova contributors. All rights reserved.
// Licensed under the Apache License, Version 2.0.

#pragma once

#include <charconv>
#include <cstdint>
#include <stdexcept>
#include <string>
#include <string_view>
#include <google/protobuf/repeated_ptr_field.h>

#include "pangrova/protocol/v2/common.pb.h"

namespace arrow {
class Field;
class Array;
}  // namespace arrow

namespace pangrova::capability {

// Validates the complete storage declaration against its typed interop schema.
// Task-local physical layout comparison alone cannot prove logical nullability,
// VECTOR dimensions, bounded scalars, or ordered nested field names.
void validateStorageLogicalType(
    const protocol::v2::LogicalType& logical_type, const arrow::Field& field);

// Result vectors retain the canonical storage declaration, including FLOAT64
// and both nullability levels. AI/model output uses a separate stricter validator.
uint32_t requireStorageVectorDimension(const protocol::v2::LogicalType& logical_type);
void validateVectorResultField(
    const protocol::v2::LogicalType& logical_type, const arrow::Field& field);
void validateVectorResultArray(
    const protocol::v2::LogicalType& logical_type, const arrow::Array& array);

// Empty preserves the original physical-only export. The digest uses exactly the
// same canonical big-endian framing as the Coordinator's immutable dependency.
std::string tabularVectorSchemaCommitment(const substrait::NamedStruct& schema,
    const google::protobuf::RepeatedPtrField<protocol::v2::ResultColumnLogicalType>& columns);

}  // namespace pangrova::capability
