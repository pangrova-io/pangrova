#pragma once

#include <memory>
#include <string>

#include "pangrova/protocol/v2/plan_extension.pb.h"
#include "pangrova/protocol/v2/task.pb.h"
#include "velox/core/PlanNode.h"

namespace pangrova::resource { class TaskObjectReadBudget; }

namespace pangrova::lance {

// Constructed from the original admitted Native task, never from relation text.
struct RetainedBlobResultContext {
  protocol::v2::ExecutionCallbackContext task;
  std::string storage_binding;
  std::shared_ptr<resource::TaskObjectReadBudget> read_budget;
};

class LanceRetainedBlobResultNode final : public facebook::velox::core::PlanNode {
 public:
  LanceRetainedBlobResultNode(protocol::v2::RetainedBlobReadDetail detail,
      facebook::velox::RowTypePtr outputType, std::shared_ptr<const RetainedBlobResultContext> context);
  const facebook::velox::RowTypePtr& outputType() const override { return output_type_; }
  const std::vector<facebook::velox::core::PlanNodePtr>& sources() const override { return sources_; }
  bool requiresSingleThread() const override { return true; }
  std::string_view name() const override { return "RetainedBlobResult"; }
  const protocol::v2::RetainedBlobReadDetail& detail() const { return detail_; }
  const RetainedBlobResultContext& context() const { return *context_; }

 private:
  void addDetails(std::stringstream&) const override;
  const protocol::v2::RetainedBlobReadDetail detail_;
  const facebook::velox::RowTypePtr output_type_;
  const std::shared_ptr<const RetainedBlobResultContext> context_;
  const std::vector<facebook::velox::core::PlanNodePtr> sources_;
};

// Shared by Native schema discovery and direct task admission.
const substrait::NamedStruct& retainedBlobResultSchema();
void registerLanceRetainedBlobResultOperator();

}  // namespace pangrova::lance
