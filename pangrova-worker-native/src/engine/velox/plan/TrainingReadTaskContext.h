#pragma once

#include <cstdint>
#include <memory>
#include <string>

namespace pangrova::resource { class TaskObjectReadBudget; }
namespace pangrova::velox {

// Process-local authority, created only from the admitted task envelope.
struct TrainingReadTaskContext {
  std::string read_id;
  int64_t deadline_epoch_ms;
  uint64_t max_object_bytes;
  uint64_t max_batch_bytes;
  std::shared_ptr<resource::TaskObjectReadBudget> read_budget;
  std::string storage_binding{};
};

}  // namespace pangrova::velox
