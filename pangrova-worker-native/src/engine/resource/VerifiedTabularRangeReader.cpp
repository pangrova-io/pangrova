// Copyright (c) Pangrova contributors. All rights reserved.
// Licensed under the Apache License, Version 2.0.
#include "engine/resource/VerifiedTabularRangeReader.h"

#include <arrow/buffer.h>
#include <arrow/array.h>
#include <arrow/io/file.h>
#include <arrow/ipc/reader.h>
#include <arrow/ipc/dictionary.h>
#include <arrow/util/byte_size.h>
#include <openssl/evp.h>

#include <algorithm>
#include <array>
#include <limits>
#include <iterator>
#include <unordered_set>
#include <utility>

namespace pangrova::resource {
namespace {
constexpr uint64_t kMaximumObjects = 4096;
// Retain the fast path for small cohorts without one open handle per
// artifact in a large preflight. One extra file is opened transiently.
constexpr size_t kRetainedPreflightFiles = 32;
constexpr int64_t kHashChunkBytes = 1024 * 1024;

arrow::ipc::IpcReadOptions readOptions(arrow::MemoryPool* pool) {
  auto options = arrow::ipc::IpcReadOptions::Defaults();
  options.memory_pool = pool;
  options.use_threads = false;
  return options;
}
} // namespace

VerifiedTabularRangeReader::VerifiedTabularRangeReader(
    std::shared_ptr<arrow::Schema> source_schema, std::vector<int> included,
    std::vector<int> reorder, std::shared_ptr<arrow::Schema> output_schema,
    uint64_t maximum_batch_bytes, arrow::MemoryPool* pool,
    std::function<bool()> cancelled, std::vector<int> required_source_fields)
    : source_schema_(std::move(source_schema)), included_(std::move(included)),
      reorder_(std::move(reorder)), required_source_fields_(std::move(required_source_fields)),
      output_schema_(std::move(output_schema)),
      maximum_batch_bytes_(maximum_batch_bytes), pool_(pool),
      cancelled_(std::move(cancelled)) {}

VerifiedTabularRangeReader::~VerifiedTabularRangeReader() = default;

arrow::Status VerifiedTabularRangeReader::live() const {
  return cancelled_ && cancelled_()
      ? arrow::Status::Cancelled("Training read expired or cancelled") : arrow::Status::OK();
}

arrow::Result<std::unique_ptr<VerifiedTabularRangeReader>> VerifiedTabularRangeReader::open(
    std::vector<TabularRangeFile> objects, std::shared_ptr<arrow::Schema> source_schema,
    std::vector<std::string> projection, uint64_t expected_rows,
    uint64_t maximum_object_bytes, uint64_t maximum_batch_bytes,
    arrow::MemoryPool* pool, std::function<bool()> cancelled,
    std::vector<int> required_source_fields) {
  if (!pool || !source_schema || projection.empty() || objects.empty() ||
      objects.size() > kMaximumObjects || maximum_object_bytes == 0 || maximum_batch_bytes == 0) {
    return arrow::Status::Invalid("Training range lacks bounded objects, schema, projection or memory owner");
  }
  std::sort(required_source_fields.begin(), required_source_fields.end());
  if ((!required_source_fields.empty() &&
      (required_source_fields.front() < 0 ||
       required_source_fields.back() >= source_schema->num_fields())) ||
      std::adjacent_find(required_source_fields.begin(), required_source_fields.end()) !=
          required_source_fields.end()) {
    return arrow::Status::Invalid("Invalid required Training Dataset source fields");
  }
  uint64_t bytes = 0;
  uint64_t rows = 0;
  for (size_t i = 0; i < objects.size(); ++i) {
    const auto& object = objects[i];
    if (object.local_path.empty() || object.sha256.size() != 32 || object.size_bytes == 0 ||
        object.size_bytes > static_cast<uint64_t>(std::numeric_limits<int64_t>::max()) ||
        object.start_row > object.stop_row || object.stop_row > object.row_count ||
        object.size_bytes > maximum_object_bytes - bytes ||
        object.stop_row - object.start_row > expected_rows - rows ||
        (expected_rows == 0 && objects.size() != 1) ||
        (expected_rows > 0 && (object.start_row == object.stop_row ||
          (i > 0 && object.start_row != 0) ||
          (i + 1 < objects.size() && object.stop_row != object.row_count)))) {
      return arrow::Status::Invalid("Invalid or over-budget training object range");
    }
    bytes += object.size_bytes;
    rows += object.stop_row - object.start_row;
  }
  if (rows != expected_rows) return arrow::Status::Invalid("Training object ranges do not cover the exact requested rows");

  std::unordered_set<int> unique;
  std::vector<int> requested;
  std::vector<std::shared_ptr<arrow::Field>> fields;
  for (const auto& name : projection) {
    auto index = source_schema->GetFieldIndex(name);
    if (name.empty() || index < 0 || !unique.emplace(index).second) {
      return arrow::Status::Invalid("Training projection must contain unique exact source fields");
    }
    fields.push_back(source_schema->field(index));
    requested.push_back(index);
  }
  auto included = requested;
  std::sort(included.begin(), included.end());
  std::vector<int> reorder;
  for (int index : requested) {
    reorder.push_back(static_cast<int>(std::lower_bound(included.begin(), included.end(), index) - included.begin()));
  }
  auto output = arrow::schema(std::move(fields), source_schema->metadata());
  auto result = std::unique_ptr<VerifiedTabularRangeReader>(new VerifiedTabularRangeReader(
      std::move(source_schema), std::move(included), std::move(reorder),
      std::move(output), maximum_batch_bytes, pool, std::move(cancelled),
      std::move(required_source_fields)));
  for (auto& descriptor : objects) {
    ARROW_RETURN_NOT_OK(result->live());
    ARROW_ASSIGN_OR_RAISE(auto file, arrow::io::ReadableFile::Open(descriptor.local_path, pool));
    OpenedFile opened{std::move(descriptor), std::move(file)};
    ARROW_RETURN_NOT_OK(result->verify(opened));
    if (result->files_.size() >= kRetainedPreflightFiles) {
      // The caller continues to pin every original cache object. The
      // descriptor and its independently verified receipt remain immutable.
      opened.file.reset();
    }
    result->files_.push_back(std::move(opened));
  }
  return result;
}

arrow::Status VerifiedTabularRangeReader::verifyIdentity(const OpenedFile& object) {
  ARROW_RETURN_NOT_OK(live());
  ARROW_ASSIGN_OR_RAISE(auto size, object.file->GetSize());
  if (size <= 0 || static_cast<uint64_t>(size) != object.descriptor.size_bytes) {
    return arrow::Status::Invalid("Training object differs from its immutable size");
  }
  auto hash = std::unique_ptr<EVP_MD_CTX, decltype(&EVP_MD_CTX_free)>(EVP_MD_CTX_new(), EVP_MD_CTX_free);
  if (!hash || EVP_DigestInit_ex(hash.get(), EVP_sha256(), nullptr) != 1) {
    return arrow::Status::IOError("Training object SHA-256 initialization failed");
  }
  ARROW_ASSIGN_OR_RAISE(auto buffer, arrow::AllocateBuffer(std::min(size, kHashChunkBytes), pool_));
  for (int64_t offset = 0; offset < size;) {
    ARROW_RETURN_NOT_OK(live());
    auto count = std::min(size - offset, buffer->size());
    ARROW_ASSIGN_OR_RAISE(auto received, object.file->ReadAt(offset, count, buffer->mutable_data()));
    if (received != count || EVP_DigestUpdate(hash.get(), buffer->data(), static_cast<size_t>(count)) != 1) {
      return arrow::Status::IOError("Training object could not be verified completely");
    }
    offset += count;
  }
  std::array<unsigned char, EVP_MAX_MD_SIZE> digest{};
  unsigned int digest_size = 0;
  if (EVP_DigestFinal_ex(hash.get(), digest.data(), &digest_size) != 1 || digest_size != 32 ||
      object.descriptor.sha256 != std::string(reinterpret_cast<const char*>(digest.data()), digest_size)) {
    return arrow::Status::Invalid("Training object SHA-256 mismatch");
  }
  return live();
}

arrow::Status VerifiedTabularRangeReader::verify(OpenedFile& object) {
  ARROW_RETURN_NOT_OK(verifyIdentity(object));
  const auto size = static_cast<int64_t>(object.descriptor.size_bytes);
  // Verify the complete physical IPC schema, then decode only the authorized
  // top-level projection while checking every object's declared row count.
  ARROW_ASSIGN_OR_RAISE(auto full_stream,
      arrow::io::RandomAccessFile::GetStream(object.file, 0, size));
  ARROW_ASSIGN_OR_RAISE(auto full_reader,
      arrow::ipc::RecordBatchStreamReader::Open(full_stream, readOptions(pool_)));
  if (!full_reader->schema()->Equals(*source_schema_, true)) {
    return arrow::Status::Invalid("Training object physical schema differs from the published source schema");
  }
  full_reader.reset();
  full_stream.reset();
  // Required fields are validated before exposing ANY row, even if they are
  // not selected by the caller. This extra verification remains task-bounded.
  std::vector<int> verification_fields;
  std::set_union(included_.begin(), included_.end(), required_source_fields_.begin(),
      required_source_fields_.end(), std::back_inserter(verification_fields));
  auto options = readOptions(pool_);
  options.included_fields = verification_fields;
  ARROW_ASSIGN_OR_RAISE(auto stream, arrow::io::RandomAccessFile::GetStream(object.file, 0, size));
  ARROW_ASSIGN_OR_RAISE(auto reader, arrow::ipc::RecordBatchStreamReader::Open(stream, options));
  uint64_t rows = 0;
  const bool can_seek = object.descriptor.start_row > 0 &&
      arrow::ipc::DictionaryFieldMapper(*source_schema_).num_fields() == 0;
  int64_t first_selected_message = 0;
  uint64_t first_selected_row = 0;
  for (;;) {
    ARROW_RETURN_NOT_OK(live());
    int64_t message_offset = 0;
    if (can_seek && first_selected_message == 0 && rows > 0 && rows <= object.descriptor.start_row) {
      ARROW_ASSIGN_OR_RAISE(message_offset, stream->Tell());
    }
    ARROW_ASSIGN_OR_RAISE(auto batch, reader->Next());
    if (!batch) break;
    ARROW_RETURN_NOT_OK(validateBatch(*batch, verification_fields));
    if (static_cast<uint64_t>(batch->num_rows()) > object.descriptor.row_count - rows) {
      return arrow::Status::Invalid("Training object contains more rows than its immutable receipt");
    }
    auto next_row = rows + static_cast<uint64_t>(batch->num_rows());
    if (message_offset > 0 && object.descriptor.start_row < next_row) {
      first_selected_message = message_offset;
      first_selected_row = rows;
    }
    rows = next_row;
  }
  ARROW_ASSIGN_OR_RAISE(auto consumed, stream->Tell());
  if (rows != object.descriptor.row_count || consumed != size) {
    return arrow::Status::Invalid("Training object row count or exact stream extent differs from its receipt");
  }
  if (first_selected_message > 0 && first_selected_message < size) {
    // The ordinary writer uses native-endian, dictionary-free IPC. Inspect
    // the original schema rather than assuming the full reader did not
    // normalize endianness. Other streams retain their existing cursor path.
    ARROW_RETURN_NOT_OK(live());
    auto raw_stream = arrow::io::RandomAccessFile::GetStream(object.file, 0, size);
    if (raw_stream.ok()) {
      auto raw_schema = arrow::ipc::ReadSchema(raw_stream->get(), nullptr);
      if (raw_schema.ok() && (*raw_schema)->is_native_endian() &&
          (*raw_schema)->Equals(*source_schema_, true)) {
        object.selected_message_offset = first_selected_message;
        object.selected_message_row = first_selected_row;
      }
    }
  }
  return live();
}

arrow::Status VerifiedTabularRangeReader::validateBatch(const arrow::RecordBatch& batch,
    const std::vector<int>& included) const {
  if (batch.num_rows() <= 0 || batch.num_columns() != static_cast<int>(included.size()) ||
      static_cast<uint64_t>(arrow::util::TotalBufferSize(batch)) > maximum_batch_bytes_) {
    return arrow::Status::Invalid("Training IPC batch is empty or exceeds the admitted buffer bound");
  }
  for (size_t i = 0; i < included.size(); ++i) {
    if (!batch.schema()->field(static_cast<int>(i))->Equals(*source_schema_->field(included[i]), true)) {
      return arrow::Status::Invalid("Training IPC projection schema drift");
    }
    if (std::binary_search(required_source_fields_.begin(), required_source_fields_.end(), included[i]) &&
        batch.column(static_cast<int>(i))->null_count() != 0) {
      return arrow::Status::Invalid("Training IPC contains null in a required source field");
    }
  }
  return batch.ValidateFull();
}

arrow::Result<std::shared_ptr<arrow::ipc::RecordBatchStreamReader>> VerifiedTabularRangeReader::projectedReader(
    const OpenedFile& object) const {
  auto options = readOptions(pool_);
  options.included_fields = included_;
  ARROW_ASSIGN_OR_RAISE(auto stream, arrow::io::RandomAccessFile::GetStream(
      object.file, 0, static_cast<int64_t>(object.descriptor.size_bytes)));
  return arrow::ipc::RecordBatchStreamReader::Open(stream, options);
}

arrow::Result<std::shared_ptr<arrow::RecordBatch>> VerifiedTabularRangeReader::next(int64_t max_rows) {
  if (max_rows <= 0) return arrow::Status::Invalid("Training batch row budget must be positive");
  while (current_file_ < files_.size()) {
    ARROW_RETURN_NOT_OK(live());
    if (pending_) {
      const auto count = std::min(max_rows, pending_end_ - pending_position_);
      auto slice = pending_->Slice(pending_position_, count);
      std::vector<std::shared_ptr<arrow::Array>> columns;
      columns.reserve(reorder_.size());
      for (int index : reorder_) columns.push_back(slice->column(index));
      auto result = arrow::RecordBatch::Make(output_schema_, count, std::move(columns));
      pending_position_ += count;
      if (pending_position_ == pending_end_) pending_.reset();
      ARROW_RETURN_NOT_OK(live());
      return result;
    }
    auto& object = files_[current_file_];
    if (object_position_ >= object.descriptor.stop_row) {
      current_reader_.reset();
      current_message_stream_.reset();
      object.file.reset();
      ++current_file_;
      object_position_ = 0;
      continue;
    }
    if (!current_reader_ && !current_message_stream_) {
      if (!object.file) {
        ARROW_ASSIGN_OR_RAISE(auto file, arrow::io::ReadableFile::Open(object.descriptor.local_path, pool_));
        OpenedFile reopened{object.descriptor, std::move(file)};
        // Full schema/row/extent validation already preceded the first
        // output. Retaining this successfully reverified exact byte identity
        // on the new descriptor preserves that validation while reading.
        ARROW_RETURN_NOT_OK(verifyIdentity(reopened));
        object.file = std::move(reopened.file);
      }
      if (object.selected_message_offset > 0) {
        ARROW_ASSIGN_OR_RAISE(current_message_stream_, arrow::io::RandomAccessFile::GetStream(
            object.file, object.selected_message_offset,
            static_cast<int64_t>(object.descriptor.size_bytes) - object.selected_message_offset));
        object_position_ = object.selected_message_row;
      } else {
        ARROW_ASSIGN_OR_RAISE(current_reader_, projectedReader(object));
      }
    }
    auto next = [&]() -> arrow::Result<std::shared_ptr<arrow::RecordBatch>> {
      if (!current_message_stream_) return current_reader_->Next();
      auto options = readOptions(pool_);
      options.included_fields = included_;
      return arrow::ipc::ReadRecordBatch(source_schema_, nullptr, options, current_message_stream_.get());
    };
    ARROW_ASSIGN_OR_RAISE(auto batch, next());
    if (!batch) return arrow::Status::Invalid("Verified training stream ended before its requested range");
    ARROW_RETURN_NOT_OK(validateBatch(*batch, included_));
    if (static_cast<uint64_t>(batch->num_rows()) > object.descriptor.row_count - object_position_) {
      return arrow::Status::Invalid("Verified training stream row count changed");
    }
    auto end = object_position_ + static_cast<uint64_t>(batch->num_rows());
    auto start = std::max(object_position_, object.descriptor.start_row);
    auto stop = std::min(end, object.descriptor.stop_row);
    if (start < stop) {
      pending_position_ = static_cast<int64_t>(start - object_position_);
      pending_end_ = static_cast<int64_t>(stop - object_position_);
      pending_ = std::move(batch);
    }
    object_position_ = end;
  }
  return std::shared_ptr<arrow::RecordBatch>{};
}

} // namespace pangrova::resource
