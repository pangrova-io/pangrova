// ShuffleBatchSerializer: standard Arrow stream shuffle serialization.
// See ShuffleBatchSerializer.h for class documentation.

#include "engine/shuffle/ShuffleBatchSerializer.h"
#include "engine/shuffle/ShufflePagePlanning.h"
#include "engine/velox/serde/CanonicalResultNullability.h"

#include <algorithm>
#include <folly/io/IOBuf.h>

#include "velox/common/base/Exceptions.h"
#include "velox/common/memory/ByteStream.h"

namespace pangrova::shuffle {

namespace {

// Map compression codec string to CompressionKind.
facebook::velox::common::CompressionKind resolveCompressionKind(
    const std::string& codec) {
  if (codec == "lz4") {
    return facebook::velox::common::CompressionKind::
        CompressionKind_LZ4;
  }
  if (codec == "zstd") {
    return facebook::velox::common::CompressionKind::
        CompressionKind_ZSTD;
  }
  if (codec == "none") {
    return facebook::velox::common::CompressionKind::
        CompressionKind_NONE;
  }
  VELOX_USER_FAIL(
      "Unsupported shuffle compression codec: {}. "
      "Supported: lz4, zstd, none",
      codec);
}

}  // namespace

ShuffleBatchSerializer::ShuffleBatchSerializer(const Config& config)
    : config_(config),
      compression_kind_(resolveCompressionKind(config.compression_codec)) {
  VELOX_USER_CHECK_GT(config_.batch_size, 0, "Shuffle batch row limit must be positive");
  VELOX_USER_CHECK_GE(config_.compression_min_bytes, 0, "Shuffle compression threshold must be non-negative");
  VELOX_USER_CHECK_GT(
      config_.max_serialized_batch_bytes, kSerializedPageOverheadBytes,
      "Shuffle batch limit must exceed serialization overhead");
  VELOX_USER_CHECK_LE(
      config_.max_serialized_batch_bytes, kCanonicalShuffleBatchBytes,
      "Shuffle serializer limit exceeds canonical Flight page size");
  VELOX_USER_CHECK_NOT_NULL(config_.canonical_schema,
      "Shuffle serialization requires its admitted canonical schema");
  velox::admittedCanonicalResultType(*config_.canonical_schema);
}

std::unique_ptr<folly::IOBuf> ShuffleBatchSerializer::serialize(
    const facebook::velox::RowVectorPtr& vector,
    facebook::velox::memory::MemoryPool* pool) {
  VELOX_CHECK_NOT_NULL(vector, "Input vector must not be null");
  VELOX_CHECK_NOT_NULL(pool, "Memory pool must not be null");

  return serializeRange(vector, 0, vector->size(), pool, config_.max_serialized_batch_bytes);
}

std::unique_ptr<folly::IOBuf> ShuffleBatchSerializer::serializeRange(
    const facebook::velox::RowVectorPtr& vector,
    facebook::velox::vector_size_t begin,
    facebook::velox::vector_size_t size,
    facebook::velox::memory::MemoryPool* pool, size_t maximum_page_bytes) {

  // Serializer ownership is scoped to this call; no driver-local cache retains
  // a raw pool pointer after its task has terminated.
  auto effective_compression = compression_kind_;
  const auto selected = begin == 0 && size == vector->size() ? vector
      : std::dynamic_pointer_cast<facebook::velox::RowVector>(vector->slice(begin, size));
  VELOX_CHECK_NOT_NULL(selected);
  if (effective_compression != facebook::velox::common::CompressionKind::CompressionKind_NONE &&
      config_.compression_min_bytes > 0 &&
      selected->estimateFlatSize() < static_cast<uint64_t>(config_.compression_min_bytes)) {
    effective_compression = facebook::velox::common::CompressionKind::
        CompressionKind_NONE;
  }

  pangrova::velox::ArrowBatchVectorSerde::StreamOptions options;
  options.compressionKind = effective_compression;
  options.maximum_bytes = maximum_page_bytes;
  options.canonical_schema = config_.canonical_schema;
  auto serializer = serde_.createBatchSerializer(pool, &options);

  const facebook::velox::IndexRange range{0, size};

  auto outputStream =
      std::make_unique<facebook::velox::IOBufOutputStream>(*pool);

  serializer->serialize(
      selected,
      folly::Range(&range, 1),
      outputStream.get());

  return outputStream->getIOBuf();
}

bool ShuffleBatchSerializer::forEachSerializedBatch(
    const facebook::velox::RowVectorPtr& vector,
    facebook::velox::memory::MemoryPool* pool, size_t maximum_page_bytes,
    const PageConsumer& consume) {
  VELOX_CHECK_NOT_NULL(vector, "Input vector must not be null");
  VELOX_CHECK_NOT_NULL(pool, "Memory pool must not be null");
  VELOX_CHECK(static_cast<bool>(consume), "Shuffle serialization requires a page consumer");
  if (vector->size() == 0) return true;
  maximum_page_bytes = std::min(maximum_page_bytes, config_.max_serialized_batch_bytes);
  VELOX_USER_CHECK_GT(maximum_page_bytes, 0, "Shuffle queue has no payload byte grant");
  // The typical schema/stream allowance is only a hint; a tiny queue may
  // still fit real Arrow pages smaller than that historical planning reserve.
  const auto budget = maximum_page_bytes > kSerializedPageOverheadBytes
      ? maximum_page_bytes - kSerializedPageOverheadBytes
      : std::max<size_t>(1, maximum_page_bytes / 2);
  const auto average = vector->estimateFlatSize() / vector->size();
  return forEachPlannedShuffleRange(vector->size(), average, budget, config_.batch_size,
      [&](size_t begin, size_t length) {
        // All indices are bounded by the original Velox vector's cardinality.
        return serializeBoundedRange(vector, static_cast<facebook::velox::vector_size_t>(begin),
            static_cast<facebook::velox::vector_size_t>(length), pool, maximum_page_bytes, consume);
      });
}

std::vector<SerializedShuffleSlice> ShuffleBatchSerializer::serializeBatches(
    const facebook::velox::RowVectorPtr& vector,
    facebook::velox::memory::MemoryPool* pool, size_t maximum_page_bytes) {
  std::vector<SerializedShuffleSlice> result;
  forEachSerializedBatch(vector, pool, maximum_page_bytes,
      [&](SerializedShuffleSlice page) {
        result.push_back(std::move(page));
        return true;
      });
  return result;
}

bool ShuffleBatchSerializer::serializeBoundedRange(
    const facebook::velox::RowVectorPtr& vector,
    facebook::velox::vector_size_t begin,
    facebook::velox::vector_size_t size,
    facebook::velox::memory::MemoryPool* pool,
    size_t maximum_page_bytes,
    const PageConsumer& consume) {
  std::unique_ptr<folly::IOBuf> data;
  try {
    data = serializeRange(vector, begin, size, pool, maximum_page_bytes);
  } catch (const pangrova::velox::ArrowBatchWireLimitException&) {
    VELOX_USER_CHECK_GT(size, 1,
        "SHUFFLE_ROW_EXCEEDS_BATCH_LIMIT: complete Arrow row exceeds the {} byte batch limit",
        maximum_page_bytes);
    const auto first_size = size / 2;
    return serializeBoundedRange(vector, begin, first_size, pool, maximum_page_bytes, consume) &&
        serializeBoundedRange(vector, begin + first_size, size - first_size, pool, maximum_page_bytes, consume);
  }
  // Callback failures are not wire sizing failures. Never re-encode or
  // duplicate already-transferred rows when the consumer rejects a page.
  return consume({std::move(data), size});
}

facebook::velox::RowVectorPtr ShuffleBatchSerializer::deserialize(
    folly::IOBuf&& data,
    const facebook::velox::RowTypePtr& type,
    facebook::velox::memory::MemoryPool* pool) {
  VELOX_CHECK_NOT_NULL(pool, "Memory pool must not be null");

  auto byteStream = std::make_unique<facebook::velox::BufferInputStream>(
      facebook::velox::byteRangesFromIOBuf(&data));

  velox::ArrowBatchVectorSerde::StreamOptions options;
  options.maximum_bytes = static_cast<int64_t>(config_.max_serialized_batch_bytes);
  options.canonical_schema = config_.canonical_schema;
  options.compressionKind = resolveCompressionKind(config_.compression_codec);

  facebook::velox::RowVectorPtr result;
  serde_.deserialize(byteStream.get(), pool, type, &result, &options);

  return result;
}

}  // namespace pangrova::shuffle
