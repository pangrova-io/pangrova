#pragma once

#include <cstdint>
#include <memory>
#include <string>
#include <vector>

namespace pangrova::protocol::v2 {
class IndexEvalHintDetail;
}
namespace pangrova::resource { class TaskObjectReadBudget; }
namespace pangrova::split { struct ExactSourceReadContext; }
namespace pangrova::index {

struct ScalarIndexReadContext {
  const split::ExactSourceReadContext* source = nullptr;
  std::shared_ptr<resource::TaskObjectReadBudget> budget;
  int64_t maximum_memory_bytes = 0;
};

/// Applies published, verified scalar index hints before Velox enqueues a data split.
class IndexHintFilter {
 public:
  /// Unusable hints retain the split. A negative proof must use the bytes
  /// whose length and SHA-256 match the published mapping for this data file.
  static bool shouldKeepTypedSplit(
      const std::vector<protocol::v2::IndexEvalHintDetail>* hints,
      const std::string& data_file_path,
      bool* evaluated = nullptr,
      const ScalarIndexReadContext& context = {});
};

}  // namespace pangrova::index
