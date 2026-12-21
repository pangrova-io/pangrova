#include "lance/LanceRetainedBlobResultOperator.h"

#include <chrono>
#include <limits>
#include <stdexcept>
#include <utility>

#include "engine/resource/TaskObjectReadBudget.h"
#include "lance/LanceDatasetPublication.h"
#include "velox/exec/Operator.h"
#include "velox/vector/FlatVector.h"

namespace pangrova::lance {
namespace {
namespace vx = facebook::velox;

class LanceRetainedBlobResultOperator final : public vx::exec::Operator {
 public:
  LanceRetainedBlobResultOperator(int32_t id, vx::exec::DriverCtx* ctx,
      std::shared_ptr<const LanceRetainedBlobResultNode> node)
      : Operator(ctx, node->outputType(), id, node->id(), "RetainedBlobResult"),
        node_(std::move(node)) {}

  bool needsInput() const override { return false; }
  void addInput(vx::RowVectorPtr) override {}
  bool isFinished() override { return finished_; }
  vx::exec::BlockingReason isBlocked(vx::ContinueFuture*) override {
    return vx::exec::BlockingReason::kNotBlocked;
  }

  vx::RowVectorPtr getOutput() override {
    if (finished_) return nullptr;
    // The source is single-use even if an SDK read fails after it entered.
    finished_ = true;
    const auto& context = node_->context();
    const auto& read = node_->detail();
    checkpoint(context);
    std::optional<RetainedBlobWindowValue> value;
    try {
      value = LanceDatasetPublication::readRetainedBlobWindow(
          read, context.task, context.storage_binding, context.read_budget);
    } catch (const std::exception&) {
      // Provider errors may contain object locations or credentials.
      throw std::runtime_error("Cannot re-open the exact retained Blob window");
    }
    checkpoint(context);
    const auto& snapshot = read.selection().accepted_snapshot();
    auto* pool = operatorCtx_->pool();
    auto displayed = vx::BaseVector::create(node_->outputType(), 1, pool);
    auto row = std::dynamic_pointer_cast<vx::RowVector>(displayed);
    if (!row) throw std::runtime_error("Invalid retained Blob result vector");
    auto binary = [&](int index, const std::string& bytes) {
      row->childAt(index)->asFlatVector<vx::StringView>()->set(0, vx::StringView(bytes));
    };
    binary(0, read.dataset_manifest_sha256());
    binary(1, snapshot.manifest_sha256().digest());
    if (value) {
      if (value->size_bytes > static_cast<uint64_t>(std::numeric_limits<int64_t>::max())) {
        throw std::runtime_error("Retained Blob size exceeds the signed result domain");
      }
      row->childAt(2)->asFlatVector<int64_t>()->set(0, static_cast<int64_t>(value->size_bytes));
      binary(3, value->data);
    } else {
      row->childAt(2)->setNull(0, true);
      row->childAt(3)->setNull(0, true);
    }
    checkpoint(context);
    return row;
  }

 private:
  static void checkpoint(const RetainedBlobResultContext& context) {
    const auto now = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::system_clock::now().time_since_epoch()).count();
    if (context.read_budget->stopped() || static_cast<uint64_t>(now) >= context.task.deadline_epoch_ms()) {
      throw std::runtime_error("Retained Blob result task is no longer active");
    }
  }

  const std::shared_ptr<const LanceRetainedBlobResultNode> node_;
  bool finished_{false};
};

class LanceRetainedBlobResultTranslator final : public vx::exec::Operator::PlanNodeTranslator {
 public:
  std::unique_ptr<vx::exec::Operator> toOperator(vx::exec::DriverCtx* ctx, int32_t id,
      const vx::core::PlanNodePtr& node) override {
    auto read = std::dynamic_pointer_cast<const LanceRetainedBlobResultNode>(node);
    if (!read) return nullptr;
    return std::make_unique<LanceRetainedBlobResultOperator>(id, ctx, std::move(read));
  }
};
}  // namespace

LanceRetainedBlobResultNode::LanceRetainedBlobResultNode(protocol::v2::RetainedBlobReadDetail detail,
    facebook::velox::RowTypePtr outputType, std::shared_ptr<const RetainedBlobResultContext> context)
    : PlanNode(detail.plan_node_id()), detail_(std::move(detail)), output_type_(std::move(outputType)),
      context_(std::move(context)) {
  if (!context_ || !context_->read_budget || context_->storage_binding.empty() || !output_type_ ||
      output_type_->size() != 4 ||
      output_type_->childAt(0)->kind() != facebook::velox::TypeKind::VARBINARY ||
      output_type_->childAt(1)->kind() != facebook::velox::TypeKind::VARBINARY ||
      !output_type_->childAt(2)->isBigint() ||
      output_type_->childAt(3)->kind() != facebook::velox::TypeKind::VARBINARY) {
    throw std::invalid_argument("Retained Blob result requires its canonical binary output and Native task owner");
  }
}

void LanceRetainedBlobResultNode::addDetails(std::stringstream& stream) const {
  stream << "range_bytes=" << detail_.range_length();
}

const substrait::NamedStruct& retainedBlobResultSchema() {
  static const auto output = [] {
    substrait::NamedStruct schema;
    for (auto name : {"manifest_sha256", "source_manifest_sha256", "size_bytes", "data"}) {
      schema.add_names(name);
    }
    auto* fields = schema.mutable_struct_();
    fields->set_nullability(substrait::Type::NULLABILITY_REQUIRED);
    fields->add_types()->mutable_binary()->set_nullability(substrait::Type::NULLABILITY_REQUIRED);
    fields->add_types()->mutable_binary()->set_nullability(substrait::Type::NULLABILITY_REQUIRED);
    fields->add_types()->mutable_i64()->set_nullability(substrait::Type::NULLABILITY_NULLABLE);
    fields->add_types()->mutable_binary()->set_nullability(substrait::Type::NULLABILITY_NULLABLE);
    return schema;
  }();
  return output;
}

void registerLanceRetainedBlobResultOperator() {
  facebook::velox::exec::Operator::registerOperator(std::make_unique<LanceRetainedBlobResultTranslator>());
}

}  // namespace pangrova::lance
