#pragma once

#include <roaring.hh>
#include <cstdint>
#include <memory>
#include <string>
#include <string_view>
#include <unordered_set>
#include <vector>

// Velox DWIO reader for Parquet delete files.
#if __has_include("velox/dwio/common/ReaderFactory.h") && \
    __has_include("velox/common/file/File.h")
#include "velox/common/file/File.h"
#include "velox/common/file/FileSystems.h"
#include "velox/common/memory/Memory.h"
#include "velox/dwio/common/Options.h"
#include "velox/dwio/common/ReaderFactory.h"
#include "velox/dwio/common/ScanSpec.h"
#include "velox/type/Type.h"
#include "velox/vector/ComplexVector.h"
#include "velox/vector/FlatVector.h"
#define PANGROVA_HAS_VELOX_DELETE_READER 1
#else
#define PANGROVA_HAS_VELOX_DELETE_READER 0
#endif

namespace pangrova::resource {
class ExactSourceReadFile;
}

namespace pangrova::velox {
class MetadataReadContext;
}

namespace pangrova::delete_filter {

class EqualityDeleteKeyBudget;

// Reads Iceberg v2/v3 delete files (Parquet format) to extract
// position, equality key, or deletion vector data for delete filtering.
//
// Primary implementation uses Velox native DWIO readers (ParquetReader)
// for zero-conversion integration with the Velox execution pipeline.
// Falls back to Arrow parquet::arrow::FileReader when Velox DWIO is
// not available at compile time.
class DeleteFileReader {
 public:
  // Read position delete file, return positions for the given data file.
  // Position delete files have schema: (file_path: STRING, pos: BIGINT).
  // Filters rows where file_path matches dataFilePath.
  static std::vector<int64_t> readPositions(
      const std::string& deleteFilePath,
      const std::string& dataFilePath,
      const pangrova::velox::MetadataReadContext* reads = nullptr);

  // Standalone fixture/format inspection, not an executing task.
  // Rows use the framed in-memory key format shared with the scan filter.
  static std::unordered_set<std::string> readEqualityKeys(
      const std::string& deleteFilePath,
      const std::vector<std::string>& equalityColumns);

  // Read only through a current task's admitted storage and decoding pool.
  // Reuse the same bounds when reading more than one admitted delete file.
  static std::unordered_set<std::string> readTaskEqualityKeys(
      const std::string& deleteFilePath,
      const std::vector<std::string>& equalityColumns,
      const pangrova::velox::MetadataReadContext& reads,
      EqualityDeleteKeyBudget& keys);

#if PANGROVA_HAS_VELOX_DELETE_READER
  // For an independently admitted immutable dependency. No pathname-based
  // reopen, alternate decoder pool, or ordinary storage fallback is allowed.
  // Verify the accepted bytes before any row may be treated as deleted.
  static std::vector<int64_t> readExactPositions(
      const std::shared_ptr<pangrova::resource::ExactSourceReadFile>& file,
      std::string_view acceptedContentSha256, std::string_view dataFilePath,
      uint64_t originalRecordCount, uint64_t originalDataRows, uint64_t remainingDecodedRows);

  static std::unordered_set<std::string> readExactEqualityKeys(
      const std::shared_ptr<pangrova::resource::ExactSourceReadFile>& file,
      std::string_view acceptedContentSha256, const std::vector<std::string>& equalityColumns,
      EqualityDeleteKeyBudget& keys,
      std::vector<facebook::velox::TypePtr>* actualColumnTypes = nullptr);
#endif

  // Read Iceberg V3 deletion vector (Puffin file Roaring Bitmap).
  // Returns a Roaring bitmap of deleted row positions.
  static roaring::Roaring readDeletionVector(
      const std::string& dvFilePath);
};

}  // namespace pangrova::delete_filter
