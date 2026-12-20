// Copyright (c) Pangrova contributors. Licensed under the Apache License, Version 2.0.
#include "lance/LanceBlobInputWriter.h"

#include "engine/memory/ColumnarMemoryPool.h"
#include "engine/resource/FileContentIdentity.h"
#include "engine/velox/serde/CanonicalArrowBatchBridge.h"
#include "engine/velox/serde/CanonicalArrowSchema.h"
#include "velox/vector/LazyVector.h"
#include "velox/vector/SelectivityVector.h"

#include <arrow/array.h>
#include <arrow/buffer.h>
#include <folly/ScopeGuard.h>
#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>
#include <arrow/type.h>

#include <algorithm>
#include <stdexcept>

#include "pangrova/protocol/v2/task.pb.h"
#include <utility>

namespace pangrova::lance {
namespace {

std::shared_ptr<arrow::Buffer> allocatePrivate(int64_t bytes, arrow::MemoryPool* pool) {
  auto result = arrow::AllocateBuffer(bytes, pool);
  if (!result.ok()) throw std::runtime_error("Insufficient task memory for retained FILE");
  return std::move(result).ValueOrDie();
}

// Recheck private ownership on opened descriptors and bind the digest of
// the bytes actually handed to Arrow. No pathname lookup after openat.
std::shared_ptr<arrow::Array> materializeFile(const std::filesystem::path& path,
    uint64_t bytes, const std::string& sha, const std::shared_ptr<arrow::DataType>& type,
    arrow::MemoryPool* pool, const std::function<bool()>& stopped) {
  if (path.filename() != "source.blob" ||
      (type->id() != arrow::Type::BINARY && type->id() != arrow::Type::LARGE_BINARY)) {
    throw std::invalid_argument("Invalid retained FILE placeholder");
  }
  const int directory = ::open(path.parent_path().c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC | O_NOFOLLOW);
  if (directory < 0) throw std::runtime_error("Retained FILE directory unavailable");
  auto closeDirectory = folly::makeGuard([&] { ::close(directory); });
  struct stat info {};
  if (::fstat(directory, &info) || !S_ISDIR(info.st_mode) || info.st_uid != ::geteuid() ||
      (info.st_mode & 077) != 0) {
    throw std::runtime_error("Retained FILE directory is not private");
  }
  const int fd = ::openat(directory, "source.blob", O_RDONLY | O_NONBLOCK | O_CLOEXEC | O_NOFOLLOW);
  if (fd < 0) throw std::runtime_error("Retained FILE unavailable");
  auto closeFile = folly::makeGuard([&] { ::close(fd); });
  if (::fstat(fd, &info) || !S_ISREG(info.st_mode) || info.st_uid != ::geteuid() ||
      (info.st_mode & 077) != 0 || info.st_nlink != 1 || info.st_size != static_cast<off_t>(bytes)) {
    throw std::runtime_error("Retained FILE differs from its private input");
  }
  auto payload = allocatePrivate(static_cast<int64_t>(bytes), pool);
  resource::FileContentDigest digest;
  for (uint64_t position = 0; position < bytes;) {
    if (stopped && stopped()) throw std::runtime_error("Retained FILE task stopped");
    auto* target = payload->mutable_data() + position;
    const auto count = ::read(fd, target, std::min<uint64_t>(64 * 1024, bytes - position));
    if (count <= 0) throw std::runtime_error("Retained FILE is incomplete");
    digest.append({reinterpret_cast<const char*>(target), static_cast<size_t>(count)});
    position += static_cast<uint64_t>(count);
  }
  char extra;
  if ((stopped && stopped()) || ::read(fd, &extra, 1) != 0 || digest.finish().sha256 != sha) {
    throw std::runtime_error("Retained FILE receipt could not be confirmed");
  }
  const bool large = type->id() == arrow::Type::LARGE_BINARY;
  auto offsets = allocatePrivate(large ? 16 : 8, pool);
  if (large) {
    auto* ends = reinterpret_cast<int64_t*>(offsets->mutable_data());
    ends[0] = 0;
    ends[1] = static_cast<int64_t>(bytes);
  } else {
    auto* ends = reinterpret_cast<int32_t*>(offsets->mutable_data());
    ends[0] = 0;
    ends[1] = static_cast<int32_t>(bytes);
  }
  return arrow::MakeArray(arrow::ArrayData::Make(type, 1, {nullptr, offsets, payload}, 0));
}

}  // namespace

LanceBlobInputWriter::LanceBlobInputWriter(
    std::shared_ptr<facebook::velox::memory::MemoryPool> pool,
    facebook::velox::RowTypePtr planOutput, const LanceBlobInputSchema& allocation,
    LanceBlobInputWriterConfig config, const protocol::v2::OriginalArrowInputAllocation& input)
    : pool_(std::move(pool)), plan_output_(std::move(planOutput)), allocation_(allocation),
      media_column_(LanceBlobInputProjection::managedColumn(*allocation.schema())),
      retained_(input.has_retained_media() || input.has_retained_file()),
      retained_file_path_(std::move(config.retainedFilePath)),
      retained_file_sha256_(input.retained_file().content_sha256().digest()),
      retained_file_bytes_(input.retained_file().revision().size_bytes()), stopped_(config.stopped) {
  const auto& destination = input.has_retained_file() ? input.retained_file().destination_column()
                                                       : input.retained_media().destination_column();
  if (input.has_retained_file() != !retained_file_path_.empty() ||
      (input.has_retained_file() && (input.has_retained_media() || retained_file_bytes_ == 0 ||
          retained_file_bytes_ > 8ULL * 1024 * 1024 || retained_file_bytes_ > config.maximumObjectBytes ||
          retained_file_sha256_.size() != 32 ||
          input.retained_file().content_sha256().algorithm() != protocol::v2::Checksum::ALGORITHM_SHA256)) ||
      (retained_ && (input.maximum_rows() != 1 ||
          destination != allocation.schema()->field(media_column_)->name()))) {
    throw std::invalid_argument("Retained Blob placeholder differs from its single admitted destination");
  }
  if (!pool_ || !plan_output_ ||
      plan_output_->size() != static_cast<size_t>(allocation.schema()->num_fields())) {
    throw std::invalid_argument("Original Blob input requires the task pool and its allocated output");
  }
  // A plan may use synthetic top-level names. Resolve them once against the
  // original connector allocation, preserving the actual nested physical types.
  auto namedOutput = facebook::velox::ROW(allocation.schema()->field_names(), plan_output_->children());
  auto empty = std::dynamic_pointer_cast<facebook::velox::RowVector>(
      facebook::velox::BaseVector::create(namedOutput, 0, pool_.get()));
  velox::validateArrowExportTypes(empty);
  named_physical_schema_ = velox::exportArrowRecordBatch(empty, pool_.get())->schema();
  arrow_pool_ = std::make_shared<memory::ColumnarMemoryPool>(pool_);
  spool_ = std::make_unique<LanceBlobInputSpool>(std::move(config.privateDirectory),
      allocation.schema(), arrow_pool_.get(), config.maximumRows, config.maximumObjectBytes,
      config.maximumTotalBytes, config.maximumObjects, std::move(config.stopped), named_physical_schema_);
}

std::unique_ptr<LanceBlobInputWriter> LanceBlobInputWriter::fromAllocation(
    std::shared_ptr<facebook::velox::memory::MemoryPool> pool,
    facebook::velox::RowTypePtr planOutput,
    const protocol::v2::OriginalArrowInputAllocation& input,
    const protocol::v2::LanceWriteBinding& original,
    LanceBlobInputWriterConfig grants) {
  using namespace protocol::v2;
  const bool create = original.operation() == LANCE_WRITE_OPERATION_CREATE &&
      original.expected_read_version() == 0 && !original.has_base_snapshot();
  const bool append = original.operation() == LANCE_WRITE_OPERATION_APPEND &&
      original.expected_read_version() > 0 && original.has_base_snapshot() &&
      original.base_snapshot().version() == original.expected_read_version() &&
      original.base_snapshot().dataset_uri() == original.dataset_uri() &&
      original.base_snapshot().catalog().SerializeAsString() == original.catalog().SerializeAsString() &&
      original.base_snapshot().physical_schema_sha256().SerializeAsString() ==
          original.schema_fence_sha256().SerializeAsString();
  if (!pool || (!create && !append) || original.write_id().empty() ||
      (input.has_retained_file() && (!append || !original.dataset_uri().starts_with("s3://"))) ||
      input.write_id() != original.write_id() || original.generation().empty() ||
      input.generation() != original.generation() ||
      input.dataset_schema_fence_sha256().SerializeAsString() != original.schema_fence_sha256().SerializeAsString() ||
      original.schema_fence_sha256().algorithm() != Checksum::ALGORITHM_SHA256 ||
      original.schema_fence_sha256().digest().size() != 32 ||
      input.logical_schema_sha256().algorithm() != Checksum::ALGORITHM_SHA256 ||
      input.logical_schema_sha256().digest().size() != 32 ||
      input.write_column_names_size() != original.write_column_names_size() ||
      !std::equal(input.write_column_names().begin(), input.write_column_names().end(),
          original.write_column_names().begin()) ||
      input.maximum_rows() == 0 || input.maximum_rows() > grants.maximumRows ||
      input.maximum_object_bytes() == 0 || input.maximum_object_bytes() > grants.maximumObjectBytes ||
      input.maximum_total_bytes() == 0 || input.maximum_total_bytes() > grants.maximumTotalBytes ||
      input.maximum_object_bytes() > input.maximum_total_bytes() ||
      input.maximum_objects() == 0 || input.maximum_objects() > grants.maximumObjects) {
    throw std::invalid_argument("Original Blob input differs from its original write or local task grant");
  }
  auto schemaPool = std::make_shared<memory::ColumnarMemoryPool>(pool);
  auto allocation = LanceBlobInputSchema::fromAllocation(input.logical_schema_ipc(),
      input.logical_schema_sha256().digest(), schemaPool.get());
  const auto names = allocation.schema()->field_names();
  if (names.size() != static_cast<size_t>(input.write_column_names_size()) ||
      !std::equal(names.begin(), names.end(), input.write_column_names().begin())) {
    throw std::invalid_argument("Original Blob logical schema differs from allocated column order");
  }
  grants.maximumRows = input.maximum_rows();
  grants.maximumObjectBytes = input.maximum_object_bytes();
  grants.maximumTotalBytes = input.maximum_total_bytes();
  grants.maximumObjects = input.maximum_objects();
  return std::make_unique<LanceBlobInputWriter>(
      std::move(pool), std::move(planOutput), allocation, std::move(grants), input);
}

LanceBlobInputWriter::~LanceBlobInputWriter() = default;

void LanceBlobInputWriter::writeBatch(const facebook::velox::RowVectorPtr& batch) {
  if (closed_) throw std::logic_error("Original Blob input writer is closed");
  if (!batch || batch->size() == 0) return;
  try {
    if (!batch->type()->equivalent(*plan_output_)) {
      throw std::invalid_argument("Original Blob input batch differs from the task plan");
    }
    facebook::velox::LazyVector::ensureLoadedRows(
        batch, facebook::velox::SelectivityVector(batch->size()));
    velox::validateArrowExportTypes(batch);
    auto physical = velox::exportArrowRecordBatch(batch, pool_.get());
    auto named = velox::bindCanonicalArrowSchema(physical, named_physical_schema_);
    // Reject malformed values before the attempt can return a closed input or request remote storage.
    // Only an independently bound retained cell may use the non-null (NULL, NULL) placeholder.
    auto media = std::dynamic_pointer_cast<arrow::StructArray>(named->column(media_column_));
    if (!media || media->num_fields() != 2 || !media->Validate().ok()) {
      throw std::invalid_argument("Invalid managed Blob input structure");
    }
    const auto& data = media->field(0);
    const auto& uri = media->field(1);
    for (int64_t row = 0; row < media->length(); ++row) {
      if (media->IsNull(row)) {
        if (retained_) throw std::invalid_argument("Retained Blob input requires a present placeholder");
        continue;
      }
      if (!uri->IsNull(row) || data->IsNull(row) != retained_) {
        throw std::invalid_argument("Managed Blob input differs from its admitted byte or retained source");
      }
    }
    if (!retained_file_path_.empty()) {
      if (file_consumed_ || media->length() != 1) {
        throw std::invalid_argument("Retained FILE requires exactly one placeholder");
      }
      auto bytes = materializeFile(retained_file_path_, retained_file_bytes_, retained_file_sha256_,
          data->type(), arrow_pool_.get(), stopped_);
      auto row = std::make_shared<arrow::StructArray>(media->type(), 1, arrow::ArrayVector{bytes, uri});
      auto replaced = named->SetColumn(media_column_, named->schema()->field(media_column_), row);
      if (!replaced.ok()) throw std::runtime_error("Retained FILE differs from its allocated Arrow schema");
      named = std::move(replaced).ValueOrDie();
      file_consumed_ = true;
    }
    spool_->appendPhysical(named);
  } catch (...) {
    closed_ = true;
    throw;
  }
}

std::vector<resource::TabularRangeFile> LanceBlobInputWriter::finish() {
  if (closed_) throw std::logic_error("Original Blob input writer is closed");
  closed_ = true;
  if (!retained_file_path_.empty() && !file_consumed_) {
    throw std::invalid_argument("Retained FILE placeholder was not produced");
  }
  return spool_->finish();
}

}  // namespace pangrova::lance
