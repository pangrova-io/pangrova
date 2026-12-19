// Copyright (c) Pangrova contributors. Licensed under the Apache License, Version 2.0.
#pragma once

#include <arrow/result.h>
#include <arrow/type.h>
#include <arrow/util/key_value_metadata.h>
#include <cstddef>
#include <memory>
#include <string>
#include <utility>

namespace pangrova::columnar {

// Public Arrow streams identify each top-level result field by its projected ordinal.
inline arrow::Result<std::shared_ptr<arrow::Schema>> resultSchemaWithOrdinals(
    arrow::FieldVector fields, std::shared_ptr<const arrow::KeyValueMetadata> schemaMetadata) {
  for (std::size_t index = 0; index < fields.size(); ++index) {
    const auto& field = fields[index];
    auto metadata = field->metadata() ? field->metadata()->Copy()
                                      : std::make_shared<arrow::KeyValueMetadata>();
    ARROW_RETURN_NOT_OK(metadata->Set("pangrova:result:ordinal", std::to_string(index)));
    fields[index] = field->WithMetadata(std::move(metadata));
  }
  return arrow::schema(std::move(fields), std::move(schemaMetadata));
}

}  // namespace pangrova::columnar
