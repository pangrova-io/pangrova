#pragma once

#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <string>

#include "engine/executor/queue/OutputQueue.h"
#include "engine/velox/plan/MaintenanceSortInput.h"
#include "engine/velox/runner/VeloxTaskRunner.h"

namespace pangrova::velox {

// One internal child of the original Worker maintenance stage, with no
// Flight endpoint, shuffle, independent query admission or synthetic handle.
// The caller retains this owner until close() proves actual Velox deletion.
class MaintenanceSortExecution {
 public:
  MaintenanceSortExecution(VeloxTaskRunnerConfig config, MaintenanceSortInputSpec input,
      const std::vector<MaintenanceSortKey>& keys);
  MaintenanceSortExecution(const MaintenanceSortExecution&) = delete;
  MaintenanceSortExecution& operator=(const MaintenanceSortExecution&) = delete;

  // The output callback borrows each vector synchronously. It must not retain
  // the vector beyond this call: its pool belongs to the original Native task.
  void run(const std::function<void(const facebook::velox::RowVectorPtr&)>& output);
  struct Statistics {
    std::string task_id;
    protocol::v2::NativeTaskStats native;
    uint64_t spill_runs;
    uint64_t task_peak_bytes;
  };

  // Observation only: the successful original task still owns its actual
  // Velox counters. It is not a stage receipt or a publication decision.
  Statistics statistics() const;
  void close();

 private:
  const int64_t expected_rows_;
  const std::function<void()> require_active_;
  executor::OutputQueue queue_{1};
  std::shared_ptr<VeloxTaskRunner> runner_;
  std::optional<folly::Future<bool>> completion_;
  bool started_{false};
  bool succeeded_{false};
  bool closed_{false};
};

}  // namespace pangrova::velox
