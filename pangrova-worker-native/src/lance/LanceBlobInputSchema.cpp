// Copyright (c) Pangrova contributors. Licensed under the Apache License, Version 2.0.
#include "lance/LanceBlobInputSchema.h"

#include "engine/resource/FileContentIdentity.h"
#include "lance/LanceBlobInputLimits.h"

#include <arrow/buffer.h>
#include <arrow/io/memory.h>
#include <arrow/ipc/dictionary.h>
#include <arrow/ipc/reader.h>
#include <arrow/type.h>

#include <stdexcept>
#include <utility>

namespace pangrova::lance {

LanceBlobInputSchema::LanceBlobInputSchema(
    std::shared_ptr<arrow::Schema> schema, std::string sha256)
    : schema_(std::move(schema)), sha256_(std::move(sha256)) {}

LanceBlobInputSchema LanceBlobInputSchema::fromAllocation(std::string_view ipc,
    std::string_view sha256, arrow::MemoryPool* pool) {
  // Standard modern Arrow IPC stream terminator. One schema message followed
  // by EOS is the metadata-only stream emitted by the SDK schema writer.
  constexpr std::string_view eos{"\xff\xff\xff\xff\x00\x00\x00\x00", 8};
  if (!pool || ipc.size() <= eos.size() || ipc.size() > blob_input::kMaxSchemaBytes ||
      sha256.size() != 32 || !ipc.ends_with(eos)) {
    throw std::invalid_argument("Original Blob logical schema requires one complete allocated IPC schema");
  }
  resource::FileContentDigest hash;
  hash.append(ipc);
  auto fact = hash.finish();
  if (fact.sha256 != sha256) {
    throw std::invalid_argument("Original Blob logical schema differs from the allocation digest");
  }
  // The stream is borrowed for this call alone. Arrow returns an owning
  // Schema with the complete field hierarchy and metadata.
  auto buffer = std::make_shared<arrow::Buffer>(
      reinterpret_cast<const uint8_t*>(ipc.data()), static_cast<int64_t>(ipc.size()));
  arrow::io::BufferReader input(buffer);
  auto message = arrow::ipc::ReadMessage(&input, pool);
  auto position = input.Tell();
  if (!message.ok() || !*message || !position.ok() ||
      static_cast<uint64_t>(*position) != ipc.size() - eos.size() ||
      (*message)->type() != arrow::ipc::MessageType::SCHEMA) {
    throw std::invalid_argument("Original Blob logical allocation is not a metadata-only Arrow schema stream");
  }
  arrow::ipc::DictionaryMemo dictionary;
  auto schema = arrow::ipc::ReadSchema(**message, &dictionary);
  if (!schema.ok() || (*schema)->num_fields() == 0 || !(*schema)->HasDistinctFieldNames()) {
    throw std::invalid_argument("Original Blob logical allocation has an invalid field schema");
  }
  return LanceBlobInputSchema(std::move(*schema), std::move(fact.sha256));
}

}  // namespace pangrova::lance
