// DeleteFileReader: reads Iceberg v2/v3 delete files (Parquet) and Puffin
// deletion vectors. Primary path uses Velox native DWIO readers for
// zero-conversion integration; falls back to Arrow when Velox DWIO is
// unavailable at compile time.
#include "engine/delete/io/DeleteFileReader.h"
#include "engine/velox/connector/MetadataReadContext.h"

#include <fstream>
#include <functional>
#include <limits>
#include <memory>
#include <sstream>
#include <stdexcept>

#include "engine/observability/PangrovaLog.h"
#include "engine/split/PathUtils.h"

#if PANGROVA_HAS_VELOX_DELETE_READER
#include "engine/delete/EqualityDeleteKeyBudget.h"
#include "engine/resource/ExactSourceReadFile.h"
#include "engine/delete/EqualityDeleteVectorKey.h"
#endif

namespace pangrova::delete_filter {

// ============================================================
// Path 1: Velox native DWIO reader (preferred)
// ============================================================
#if PANGROVA_HAS_VELOX_DELETE_READER

namespace {

// Standalone inspection owns its pool only for the duration of the read.
// A live task instead decodes using its own retained memory pool.
std::shared_ptr<facebook::velox::memory::MemoryPool> standaloneDeleteReaderPool() {
  return facebook::velox::memory::memoryManager()->addLeafPool();
}

// Resolve Velox file format — delete files are always Parquet in Iceberg.
facebook::velox::dwio::common::FileFormat resolveDeleteFileFormat(
    const std::string& path) {
  if (path.size() >= 4 &&
      path.compare(path.size() - 4, 4, ".orc") == 0) {
    return facebook::velox::dwio::common::FileFormat::DWRF;
  }
  return facebook::velox::dwio::common::FileFormat::PARQUET;
}

std::shared_ptr<facebook::velox::ReadFile> openDeleteFile(
    const std::string& path) {
  const auto normalized = split::normalizeToS3Uri(
      split::stripFilePrefix(path));
  auto file_system = facebook::velox::filesystems::getFileSystem(
      normalized, nullptr);
  if (!file_system) {
    throw std::runtime_error(
        "No registered filesystem for delete file: " + normalized);
  }
  return file_system->openFileForRead(normalized);
}

std::vector<int64_t> readPositionsWithin(
    const std::string& deleteFilePath,
    std::string_view dataFilePath,
    facebook::velox::memory::MemoryPool& pool,
    facebook::velox::dwio::common::FileFormat format,
    const std::function<std::shared_ptr<facebook::velox::ReadFile>()>& open,
    const std::function<void()>& checkpoint,
    const uint64_t* exactRows, uint64_t originalDataRows) {
  // Open the delete file with Velox native reader.
  facebook::velox::dwio::common::ReaderOptions readerOpts(&pool);
  readerOpts.setFileFormat(format);

  std::unique_ptr<facebook::velox::dwio::common::Reader> reader;
  try {
    reader =
        facebook::velox::dwio::common::getReaderFactory(format)
            ->createReader(
                std::make_unique<facebook::velox::dwio::common::BufferedInput>(
                    open(), pool),
                readerOpts);
  } catch (const std::exception& e) {
    throw std::runtime_error(
        "Cannot open position delete file: path=" + deleteFilePath +
        ", error=" + e.what());
  }

  // Retained positional deletes must expose the physical SDK columns, even for a zero-row file.
  if (exactRows) {
    const auto& physical = reader->rowType();
    const auto path = physical->getChildIdxIfExists("file_path");
    const auto ordinal = physical->getChildIdxIfExists("pos");
    if (!path || !ordinal || physical->childAt(*path)->kind() != facebook::velox::TypeKind::VARCHAR ||
        physical->childAt(*ordinal)->kind() != facebook::velox::TypeKind::BIGINT) {
      throw std::invalid_argument("Invalid retained Iceberg position delete schema");
    }
  }

  // Position delete schema: (file_path: VARCHAR, pos: BIGINT).
  auto outputType = facebook::velox::ROW(
      {"file_path", "pos"},
      {facebook::velox::VARCHAR(), facebook::velox::BIGINT()});

  facebook::velox::dwio::common::RowReaderOptions rowOpts;
  rowOpts.select(
      std::make_shared<facebook::velox::dwio::common::ColumnSelector>(
          outputType));

  auto scanSpec =
      std::make_shared<facebook::velox::common::ScanSpec>("root");
  scanSpec->addField("file_path", 0);
  scanSpec->addField("pos", 1);
  rowOpts.setScanSpec(scanSpec);

  auto rowReader = reader->createRowReader(rowOpts);

  // Read batches and filter by dataFilePath.
  std::vector<int64_t> positions;
  constexpr uint64_t kBatchSize = 4096;
  uint64_t decodedRows = 0;

  while (true) {
    checkpoint();
    auto result =
        facebook::velox::BaseVector::create(outputType, 0, &pool);
    uint64_t rowsRead = rowReader->next(kBatchSize, result);
    if (rowsRead == 0) break;

    auto rowVector =
        std::dynamic_pointer_cast<facebook::velox::RowVector>(result);
    if (!rowVector) {
      throw std::runtime_error("Delete reader returned a non-row batch: " + deleteFilePath);
    }
    if (exactRows) {
      const auto batchRows = static_cast<uint64_t>(rowVector->size());
      if (batchRows > *exactRows - decodedRows) {
        throw std::invalid_argument("Iceberg position delete exceeds its original record count");
      }
      decodedRows += batchRows;
    }
    // Parquet may return lazy, constant or dictionary children. Typed flat
    // access is valid only after materializing those encodings.
    for (auto& child : rowVector->children()) {
      facebook::velox::BaseVector::flattenVector(child);
    }

    auto* pathVector =
        rowVector->childAt(0)->asFlatVector<facebook::velox::StringView>();
    auto* posVector =
        rowVector->childAt(1)->asFlatVector<int64_t>();

    if (!pathVector || !posVector) {
      throw std::runtime_error("Invalid position delete schema: " + deleteFilePath);
    }

    for (facebook::velox::vector_size_t i = 0;
         i < rowVector->size(); ++i) {
      if (pathVector->isNullAt(i) || posVector->isNullAt(i)) {
        if (exactRows) throw std::invalid_argument("Iceberg position delete contains NULL");
        continue;
      }
      if (exactRows && posVector->valueAt(i) < 0) {
        throw std::invalid_argument("Iceberg position delete contains a negative position");
      }

      auto filePath = pathVector->valueAt(i);
      // Match against dataFilePath. Empty dataFilePath means "all files".
      if (dataFilePath.empty() ||
          std::string_view(filePath.data(), filePath.size()) ==
              dataFilePath) {
        const auto position = posVector->valueAt(i);
        if (exactRows && static_cast<uint64_t>(position) >= originalDataRows) {
          throw std::invalid_argument("Iceberg position delete exceeds its original data row range");
        }
        positions.push_back(position);
      }
    }
  }

  checkpoint();
  if (exactRows && decodedRows != *exactRows) {
    throw std::invalid_argument("Iceberg position delete differs from its original record count");
  }
  return positions;
}

}  // namespace

std::vector<int64_t> DeleteFileReader::readPositions(
    const std::string& deleteFilePath,
    const std::string& dataFilePath,
    const pangrova::velox::MetadataReadContext* reads) {
  auto standalonePool = reads ? nullptr : standaloneDeleteReaderPool();
  auto& pool = reads ? reads->requireMemoryPool() : *standalonePool;
  return readPositionsWithin(deleteFilePath, dataFilePath, pool, resolveDeleteFileFormat(deleteFilePath),
      [&] { return reads ? reads->open(deleteFilePath) : openDeleteFile(deleteFilePath); },
      [&] { if (reads) reads->checkpoint(); }, nullptr, 0);
}

std::vector<int64_t> DeleteFileReader::readExactPositions(
    const std::shared_ptr<pangrova::resource::ExactSourceReadFile>& file,
    std::string_view acceptedContentSha256, std::string_view dataFilePath,
    uint64_t originalRecordCount, uint64_t originalDataRows, uint64_t remainingDecodedRows) {
  if (!file || dataFilePath.empty() || originalRecordCount > remainingDecodedRows) {
    throw std::invalid_argument("Iceberg position delete requires an admitted file and original record budget");
  }
  file->requireContentSha256(acceptedContentSha256);
  return readPositionsWithin(file->getName(), dataFilePath, file->requireDecodePool(),
      facebook::velox::dwio::common::FileFormat::PARQUET, [&] { return file; },
      [&] { file->requireActive(); }, &originalRecordCount, originalDataRows);
}

namespace {

std::unordered_set<std::string> readEqualityKeysWithin(
    const std::string& deleteFilePath,
    const std::vector<std::string>& equalityColumns,
    facebook::velox::memory::MemoryPool& pool,
    facebook::velox::dwio::common::FileFormat format,
    const std::function<std::shared_ptr<facebook::velox::ReadFile>()>& open,
    const std::function<void()>& checkpoint, EqualityDeleteKeyBudget& bounds,
    std::vector<facebook::velox::TypePtr>* actualColumnTypes = nullptr) {

  facebook::velox::dwio::common::ReaderOptions readerOpts(&pool);
  readerOpts.setFileFormat(format);

  std::unique_ptr<facebook::velox::dwio::common::Reader> reader;
  try {
    reader =
        facebook::velox::dwio::common::getReaderFactory(format)
            ->createReader(
                std::make_unique<facebook::velox::dwio::common::BufferedInput>(
                    open(),
                    pool),
                readerOpts);
  } catch (const std::exception& e) {
    throw std::runtime_error(
        "Cannot open equality delete file: path=" + deleteFilePath +
        ", error=" + e.what());
  }

  // P1-TC-14: Read equality columns with actual Parquet types instead of
  // forcing VARCHAR. The Velox DWIO reader infers column types from the
  // Parquet schema. We read with inferred types and serialize values to
  // string for the equality key set. This avoids type mismatch when the
  // Parquet file stores non-string columns (INT, BIGINT, etc.).
  //
  // Build output type from equality columns — use the reader's schema
  // to resolve actual types. A missing field is not a deleted NULL.
  std::vector<std::string> names(equalityColumns);
  std::vector<facebook::velox::TypePtr> types;
  types.reserve(equalityColumns.size());

  // First, peek at the file schema to get actual column types.
  auto fileSchema = reader->typeWithId();
  std::unordered_map<std::string, facebook::velox::TypePtr> schemaTypes;
  if (fileSchema && fileSchema->type()->isRow()) {
    auto rowType = std::dynamic_pointer_cast<const facebook::velox::RowType>(
        fileSchema->type());
    if (rowType) {
      for (size_t i = 0; i < rowType->size(); ++i) {
        schemaTypes[rowType->nameOf(i)] = rowType->childAt(i);
      }
    }
  }

  for (const auto& colName : equalityColumns) {
    auto it = schemaTypes.find(colName);
    if (it != schemaTypes.end()) {
      types.push_back(it->second);
    } else {
      throw std::runtime_error("Missing equality delete file column: " + colName);
    }
  }
  if (actualColumnTypes) *actualColumnTypes = types;
  auto outputType = facebook::velox::ROW(std::move(names), std::move(types));

  facebook::velox::dwio::common::RowReaderOptions rowOpts;
  rowOpts.select(
      std::make_shared<facebook::velox::dwio::common::ColumnSelector>(
          outputType));

  auto scanSpec =
      std::make_shared<facebook::velox::common::ScanSpec>("root");
  for (facebook::velox::column_index_t i = 0;
       i < static_cast<facebook::velox::column_index_t>(
               equalityColumns.size());
       ++i) {
    scanSpec->addField(equalityColumns[i], i);
  }
  rowOpts.setScanSpec(scanSpec);

  auto rowReader = reader->createRowReader(rowOpts);

  // Read batches and frame each row using the same codec as the scan filter.
  std::unordered_set<std::string> keys;
  constexpr uint64_t kBatchSize = 4096;

  while (true) {
    checkpoint();
    auto result =
        facebook::velox::BaseVector::create(outputType, 0, &pool);
    uint64_t rowsRead = rowReader->next(kBatchSize, result);
    if (rowsRead == 0) break;

    auto rowVector =
        std::dynamic_pointer_cast<facebook::velox::RowVector>(result);
    if (!rowVector) {
      throw std::runtime_error("Delete reader returned a non-row batch: " + deleteFilePath);
    }
    // Parquet may return lazy, constant or dictionary children. Typed flat
    // access is valid only after materializing those encodings.
    for (auto& child : rowVector->children()) {
      facebook::velox::BaseVector::flattenVector(child);
    }

    for (facebook::velox::vector_size_t row = 0;
         row < rowVector->size(); ++row) {
      checkpoint();
      bounds.beginRow();
      std::string key;
      for (size_t col = 0; col < equalityColumns.size(); ++col) {
        appendEqualityVectorKey(key, *rowVector->childAt(col), row, bounds.remainingBytes());
      }
      bounds.charge(key.size());
      keys.insert(std::move(key));
    }
  }

  checkpoint();
  return keys;
}

}  // namespace

std::unordered_set<std::string> DeleteFileReader::readEqualityKeys(
    const std::string& deleteFilePath,
    const std::vector<std::string>& equalityColumns) {
  if (equalityColumns.empty()) return {};
  EqualityDeleteKeyBudget bounds(
      std::numeric_limits<size_t>::max(), std::numeric_limits<size_t>::max());
  auto pool = standaloneDeleteReaderPool();
  return readEqualityKeysWithin(deleteFilePath, equalityColumns, *pool,
      resolveDeleteFileFormat(deleteFilePath), [&] { return openDeleteFile(deleteFilePath); },
      [] {}, bounds);
}

std::unordered_set<std::string> DeleteFileReader::readTaskEqualityKeys(
    const std::string& deleteFilePath,
    const std::vector<std::string>& equalityColumns,
    const pangrova::velox::MetadataReadContext& reads,
    EqualityDeleteKeyBudget& bounds) {
  if (equalityColumns.empty()) {
    throw std::invalid_argument("Iceberg task equality delete requires bound fields");
  }
  return readEqualityKeysWithin(deleteFilePath, equalityColumns, reads.requireMemoryPool(),
      resolveDeleteFileFormat(deleteFilePath), [&] { return reads.open(deleteFilePath); },
      [&] { reads.checkpoint(); }, bounds);
}

std::unordered_set<std::string> DeleteFileReader::readExactEqualityKeys(
    const std::shared_ptr<pangrova::resource::ExactSourceReadFile>& file,
    std::string_view acceptedContentSha256, const std::vector<std::string>& equalityColumns,
    EqualityDeleteKeyBudget& bounds, std::vector<facebook::velox::TypePtr>* actualColumnTypes) {
  if (!file || equalityColumns.empty()) {
    throw std::invalid_argument("Iceberg equality delete requires an admitted original file and bound fields");
  }
  file->requireContentSha256(acceptedContentSha256);
  return readEqualityKeysWithin(file->getName(), equalityColumns, file->requireDecodePool(),
      facebook::velox::dwio::common::FileFormat::PARQUET, [&] { return file; },
      [&] { file->requireActive(); }, bounds, actualColumnTypes);
}

#endif  // PANGROVA_HAS_VELOX_DELETE_READER

// ============================================================
// Deletion Vector reader — shared across all paths.
// Reads raw Puffin bytes (Roaring bitmap), no Parquet involved.
// ============================================================
roaring::Roaring DeleteFileReader::readDeletionVector(
    const std::string& dvFilePath) {
  std::ifstream file(dvFilePath, std::ios::binary | std::ios::ate);
  if (!file.is_open()) {
    throw std::runtime_error(
        "Cannot open deletion vector file: " + dvFilePath);
  }
  auto size = file.tellg();
  file.seekg(0, std::ios::beg);
  std::vector<char> buffer(size);
  if (!file.read(buffer.data(), size)) {
    throw std::runtime_error(
        "Cannot read deletion vector file: " + dvFilePath);
  }
  return roaring::Roaring::readSafe(buffer.data(), buffer.size());
}

}  // namespace pangrova::delete_filter
