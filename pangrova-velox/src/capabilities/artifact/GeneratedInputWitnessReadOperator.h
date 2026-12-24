// Copyright (c) Pangrova contributors. All rights reserved.
// Licensed under the Apache License, Version 2.0.

#pragma once

#include <cstdint>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

#include "engine/velox/plan/CanonicalPlanSchema.h"
#include "pangrova/protocol/v2/plan_extension.pb.h"
#include "velox/core/PlanNode.h"

namespace pangrova::resource { class TaskObjectReadBudget; }

namespace pangrova::artifact {

// Constructed only from the verified Worker-local marker, never from plan/tool input.
struct GeneratedInputWitnessReadContext {
  std::string root;
  std::string tenant;
  int64_t deadline_epoch_ms{0};
  std::shared_ptr<resource::TaskObjectReadBudget> read_budget;
  std::string storage_binding;
};

// Compatibility name; the canonical engine schema owns these fixed fields.
using pangrova::velox::schema::generatedInputWitnessReadSchema;
// Metadata and exact filesystem scope verification, never a provider authority.
void requireGeneratedInputWitnessRead(const protocol::v2::GeneratedInputWitnessReadDetail& detail,
    const std::string& original_root, const std::string& tenant);

class GeneratedInputWitnessReadNode final : public facebook::velox::core::PlanNode {
 public:
  GeneratedInputWitnessReadNode(protocol::v2::GeneratedInputWitnessReadDetail detail,
      facebook::velox::RowTypePtr outputType, std::shared_ptr<const GeneratedInputWitnessReadContext> context);
  const facebook::velox::RowTypePtr& outputType() const override { return output_type_; }
  const std::vector<facebook::velox::core::PlanNodePtr>& sources() const override { return sources_; }
  bool requiresSingleThread() const override { return true; }
  std::string_view name() const override { return "GeneratedInputWitnessRead"; }
  const protocol::v2::GeneratedInputWitnessReadDetail& detail() const { return detail_; }
  const GeneratedInputWitnessReadContext& context() const { return *context_; }

 private:
  void addDetails(std::stringstream&) const override;
  const protocol::v2::GeneratedInputWitnessReadDetail detail_;
  const facebook::velox::RowTypePtr output_type_;
  const std::shared_ptr<const GeneratedInputWitnessReadContext> context_;
  const std::vector<facebook::velox::core::PlanNodePtr> sources_;
};

void registerGeneratedInputWitnessReadOperator();

}  // namespace pangrova::artifact
