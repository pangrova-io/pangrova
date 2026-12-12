// Copyright (c) Pangrova contributors. Licensed under the Apache License, Version 2.0.
#pragma once

#include <memory>
#include <string>
#include <string_view>

namespace arrow { class Schema; class MemoryPool; }

namespace pangrova::lance {

// Transport for the connector's frozen logical Arrow schema. The ordinary
// Dataset schema-fingerprint contract is a different identity; do not derive
// this metadata-bearing schema from it or discover it from a running task.
class LanceBlobInputSchema final {
 public:
  // The allocation supplies one complete metadata-only Arrow IPC stream and
  // its raw 32-byte digest. This decodes the schema, not data or permissions.
  static LanceBlobInputSchema fromAllocation(std::string_view ipc,
      std::string_view sha256, arrow::MemoryPool* pool);
  const std::shared_ptr<arrow::Schema>& schema() const { return schema_; }
  const std::string& sha256() const { return sha256_; }

 private:
  LanceBlobInputSchema(std::shared_ptr<arrow::Schema> schema, std::string sha256);
  const std::shared_ptr<arrow::Schema> schema_;
  const std::string sha256_;
};

}  // namespace pangrova::lance
