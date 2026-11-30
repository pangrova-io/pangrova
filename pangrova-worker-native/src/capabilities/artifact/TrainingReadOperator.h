#pragma once

#include "engine/velox/plan/TrainingReadTaskContext.h"
#include "pangrova/protocol/v2/plan_extension.pb.h"
#include "velox/core/PlanNode.h"

namespace pangrova::artifact {

// One internally admitted, ordered source; no independent ticket or executor.
class TrainingReadNode final : public facebook::velox::core::PlanNode {
 public:
  TrainingReadNode(protocol::v2::TrainingReadDetail detail,
      facebook::velox::RowTypePtr source_type, facebook::velox::RowTypePtr output_type,
      std::shared_ptr<const velox::TrainingReadTaskContext> context);
  const facebook::velox::RowTypePtr& outputType() const override { return output_type_; }
  const std::vector<facebook::velox::core::PlanNodePtr>& sources() const override { return sources_; }
  bool requiresSingleThread() const override { return true; }
  std::string_view name() const override { return "TrainingRead"; }

  const protocol::v2::TrainingReadDetail& detail() const { return detail_; }
  const facebook::velox::RowTypePtr& sourceType() const { return source_type_; }
  const velox::TrainingReadTaskContext& context() const { return *context_; }

 private:
  void addDetails(std::stringstream& stream) const override;
  const protocol::v2::TrainingReadDetail detail_;
  const facebook::velox::RowTypePtr source_type_;
  const facebook::velox::RowTypePtr output_type_;
  const std::shared_ptr<const velox::TrainingReadTaskContext> context_;
  const std::vector<facebook::velox::core::PlanNodePtr> sources_;
};

void registerTrainingReadOperator();

}  // namespace pangrova::artifact
