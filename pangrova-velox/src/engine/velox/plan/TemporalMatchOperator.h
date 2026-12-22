#pragma once

#include <cstddef>
#include <memory>
#include <sstream>
#include <string_view>
#include <utility>
#include <vector>

#include "pangrova/protocol/v2/plan_extension.pb.h"
#include "velox/core/PlanNode.h"

namespace pangrova::velox {

/** Stage-global ASOF relation over the directly gathered, side-tagged physical inputs. */
class TemporalMatchNode final : public facebook::velox::core::PlanNode {
 public:
  TemporalMatchNode(const facebook::velox::core::PlanNodeId& id,
      protocol::v2::TemporalMatchDetail config, size_t referenceWidth,
      facebook::velox::RowTypePtr output, facebook::velox::core::PlanNodePtr input)
      : PlanNode(id), config_(std::move(config)), reference_width_(referenceWidth),
        output_(std::move(output)), inputs_{std::move(input)} {}

  const facebook::velox::RowTypePtr& outputType() const override { return output_; }
  const std::vector<facebook::velox::core::PlanNodePtr>& sources() const override { return inputs_; }
  std::string_view name() const override { return "TemporalMatch"; }
  bool requiresSingleThread() const override { return true; }
  const protocol::v2::TemporalMatchDetail& config() const { return config_; }
  size_t referenceWidth() const { return reference_width_; }

 private:
  void addDetails(std::stringstream& stream) const override {
    stream << "mode=" << static_cast<int>(config_.mode()) << ",groups=" << config_.group_keys_size()
           << ",maxRows=" << config_.max_input_rows() << ",maxBytes=" << config_.max_input_bytes();
  }

  const protocol::v2::TemporalMatchDetail config_;
  const size_t reference_width_;
  const facebook::velox::RowTypePtr output_;
  const std::vector<facebook::velox::core::PlanNodePtr> inputs_;
};

void registerTemporalMatchOperator();

} // namespace pangrova::velox
