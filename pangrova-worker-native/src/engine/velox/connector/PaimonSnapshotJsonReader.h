#pragma once

#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "velox/vector/ComplexVector.h"
#include "engine/velox/connector/MetadataReadContext.h"

namespace facebook::velox {
class ReadFile;
namespace memory { class MemoryPool; }
}  // namespace facebook::velox

namespace pangrova::velox {

// One pinned Paimon metadata JSON object produces bounded Native row batches.
struct PaimonSnapshotReadUnit {
  MetadataObjectReference object;
  uint64_t snapshotId;
  std::string tagName{};
  std::optional<uint64_t> schemaId{};
  bool schemaHistory = false;
};

// Bounded snapshot JSON from the accepted catalog receipt, not a filesystem fallback.
// A caller must bind the bytes to its exact catalog owner before constructing this read unit.
struct PaimonAcceptedSnapshotReadUnit {
  uint64_t snapshotId;
  uint64_t schemaId;
  std::string fingerprint;
  std::string sha256;
  std::string json;
};

class PaimonSnapshotJsonReader final {
 public:
  PaimonSnapshotJsonReader(const PaimonSnapshotReadUnit& unit,
      facebook::velox::RowTypePtr outputType, facebook::velox::memory::MemoryPool* pool,
      const MetadataReadContext& reads = MetadataReadContext::unscoped());

  PaimonSnapshotJsonReader(PaimonAcceptedSnapshotReadUnit unit,
      facebook::velox::RowTypePtr outputType, facebook::velox::memory::MemoryPool* pool,
      const MetadataReadContext& reads);

  facebook::velox::RowVectorPtr next(uint64_t maxRows);

 private:
  MetadataReadContext reads_;
  void validateOutputSchema() const;
  facebook::velox::RowVectorPtr nextOptions(uint64_t maxRows);

  std::shared_ptr<facebook::velox::ReadFile> file_;
  facebook::velox::RowTypePtr output_type_;
  facebook::velox::memory::MemoryPool* pool_;
  uint64_t expected_length_;
  uint64_t expected_snapshot_id_;
  std::string expected_sha256_;
  std::string tag_name_;
  std::optional<uint64_t> expected_schema_id_;
  bool schema_history_;
  std::optional<PaimonAcceptedSnapshotReadUnit> accepted_;
  std::vector<std::pair<std::string, std::string>> options_;
  size_t option_cursor_ = 0;
  bool options_loaded_ = false;
  bool emitted_ = false;
};

}  // namespace pangrova::velox
