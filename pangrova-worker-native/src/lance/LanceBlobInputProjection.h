// Copyright (c) Pangrova contributors. Licensed under the Apache License, Version 2.0.
#pragma once

#include <arrow/record_batch.h>

namespace pangrova::lance {

// Restores the connector-frozen logical schema after the Native physical
// Arrow export. Both schemas are admitted inputs, never discovered from data.
// This is an in-process columnar bridge, not an admission or publication API.
class LanceBlobInputProjection final {
 public:
  // The SQL writer admits exactly one explicitly tagged, whole-object field.
  static int managedColumn(const arrow::Schema& logical);
  LanceBlobInputProjection(std::shared_ptr<arrow::Schema> physical,
      std::shared_ptr<arrow::Schema> logical);
  arrow::Result<std::shared_ptr<arrow::RecordBatch>> bind(
      const std::shared_ptr<arrow::RecordBatch>& physicalBatch, arrow::MemoryPool* pool) const;

 private:
  const std::shared_ptr<arrow::Schema> physical_;
  const std::shared_ptr<arrow::Schema> logical_;
};

}  // namespace pangrova::lance
