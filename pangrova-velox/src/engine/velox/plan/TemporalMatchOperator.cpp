#include "engine/velox/plan/TemporalMatchOperator.h"
#include "capabilities/temporal/CanonicalObservationIntervals.h"
#include "capabilities/temporal/TemporalInputBudget.h"
#include "velox/exec/JoinBridge.h"
#include "velox/exec/Operator.h"
#include "velox/exec/Task.h"
#include "velox/vector/DecodedVector.h"
#include "velox/vector/FlatVector.h"
#include "velox/vector/LazyVector.h"
#include "velox/vector/SelectivityVector.h"
#include <algorithm>
#include <utility>
#include <stdexcept>
#include <optional>
namespace pangrova::velox {
namespace {
using namespace temporal;
using namespace temporal::detail;
using Node=std::shared_ptr<const TemporalMatchNode>;
class TemporalBudgetBridge final: public vx::exec::JoinBridge {
 public:
  explicit TemporalBudgetBridge(const Node& n): budget(n->config().max_input_rows(),n->config().max_input_bytes()) {}
  TemporalInputBudget budget;
};
class UnaryTemporal : public vx::exec::Operator {
 public:
  UnaryTemporal(int32_t id,vx::exec::DriverCtx* ctx,Node n)
      : Operator(ctx,n->outputType(),id,n->id(),"TemporalMatch"), node(std::move(n)) {}
  bool needsInput() const override {return !noMoreInput_ && !batch;}
  bool isFinished() override {return noMoreInput_ && !batch;}
  vx::exec::BlockingReason isBlocked(vx::ContinueFuture*) override {return vx::exec::BlockingReason::kNotBlocked;}
  void addInput(vx::RowVectorPtr in) override {
    VELOX_CHECK(!batch && !noMoreInput_);
    if(in && in->size()) {check();vx::LazyVector::ensureLoadedRows(in,vx::SelectivityVector(in->size()));batch=std::move(in);pos=0;decoded_.resize(batch->childrenSize());}
  }
  void close() override {decoded_.clear();batch.reset();Operator::close();}
 protected:
  void check() const {if(operatorCtx_->task()->isCancelled()) throw std::runtime_error("TemporalMatch task cancelled");}
  void advance(){if(++pos==batch->size()){decoded_.clear();batch.reset();pos=0;}}
  uint64_t bytes(const vx::RowVectorPtr& r) const {return std::max(r->estimateFlatSize(),r->retainedSize());}
  uint64_t outputByteTarget() const {
    return std::min<uint64_t>(node->config().max_input_bytes(),
        operatorCtx_->task()->queryCtx()->queryConfig().preferredOutputBatchBytes());
  }
  std::shared_ptr<TemporalBudgetBridge> bridge() const {
    VELOX_USER_CHECK_EQ(operatorCtx_->driverCtx()->splitGroupId,vx::exec::kUngroupedGroupId, "TemporalMatch requires ungrouped worker execution");
    auto value=operatorCtx_->task()->getCustomJoinBridge(operatorCtx_->driverCtx()->splitGroupId,node->bridgeId());
    auto b=std::dynamic_pointer_cast<TemporalBudgetBridge>(value);
    VELOX_CHECK(b,"TemporalMatch budget bridge missing");
    return b;
  }
  vx::RowVectorPtr copyPayload(const vx::RowVectorPtr& row,vx::vector_size_t offset,size_t count) {
    std::vector<vx::VectorPtr> out;std::vector<std::string> names;std::vector<vx::TypePtr> types;
    for(size_t i=0;i<count;++i){
      auto child=row->childAt(i);auto v=vx::BaseVector::create(child->type(),1,pool());
      v->copy(child.get(),0,offset,1);out.emplace_back(std::move(v));names.push_back(row->type()->asRow().nameOf(i));types.push_back(child->type());
    }
    return std::make_shared<vx::RowVector>(pool(),vx::ROW(names,types),vx::BufferPtr(nullptr),1,std::move(out));
  }
  vx::DecodedVector& decoder(size_t i){
    auto& x=decoded_.at(i);if(!x)x=std::make_unique<vx::DecodedVector>(*batch->childAt(i));return *x;
  }
  std::optional<int64_t> value(const vx::RowVectorPtr&,size_t i,vx::vector_size_t pos) {
    auto& x=decoder(i);if(x.isNullAt(pos))return std::nullopt;return x.valueAt<int64_t>(pos);
  }
  std::vector<std::unique_ptr<vx::DecodedVector>> decoded_;
  const Node node;
  vx::RowVectorPtr batch;
  vx::vector_size_t pos{0};
};
class BudgetOperator final:public UnaryTemporal {
 public:
  BudgetOperator(int32_t id,vx::exec::DriverCtx* c,Node n):UnaryTemporal(id,c,n),
    side_(n->stage()==TemporalStage::kReferenceBudget?TemporalInputBudget::Side::kReference:TemporalInputBudget::Side::kObservation){}
  void addInput(vx::RowVectorPtr in) override {
    UnaryTemporal::addInput(std::move(in));if(batch)bridge()->budget.admit(side_,batch->size(),bytes(batch));
  }
  vx::RowVectorPtr getOutput() override {decoded_.clear();return std::exchange(batch,nullptr);}
  void noMoreInput() override {bridge()->budget.end(side_);Operator::noMoreInput();}
 private:
  TemporalInputBudget::Side side_;
};
TemporalLookupMode mode(const Node& n){
  return n->config().mode()==protocol::v2::TEMPORAL_MATCH_MODE_AT_OR_BEFORE?
      TemporalLookupMode::kAtOrBefore:TemporalLookupMode::kNearest;
}
class IntervalOperator final: public UnaryTemporal {
 public:
  IntervalOperator(int32_t id,vx::exec::DriverCtx* c,Node n):UnaryTemporal(id,c,n),
    generator_(n->config().group_keys_size(),mode(n),n->config().tolerance_ns()){}
  bool isFinished() override {return UnaryTemporal::isFinished()&&flushed_&&!pending_;}
  bool needsInput() const override {return UnaryTemporal::needsInput()&&!pending_;}
  void close() override {
    pending_.reset();
    current_.reset();
    UnaryTemporal::close();
  }
  vx::RowVectorPtr getOutput() override {
    using Entry=std::pair<ObservationInterval,vx::RowVectorPtr>;
    std::vector<Entry> output;
    uint64_t used=0;
    const auto batchTarget=outputByteTarget();
    const auto limit=std::max<size_t>(1,std::min<size_t>(outputBatchRows(),256));
    auto accept=[&](Entry entry){
      auto charge=bytes(entry.second);
      VELOX_USER_CHECK_LE(charge,node->config().max_input_bytes(),"Temporal interval row exceeds input limit");
      if(temporalBatchWouldExceed(used,charge,batchTarget,!output.empty())){pending_.emplace(std::move(entry));return;}
      used+=charge;output.emplace_back(std::move(entry));
    };
    if(pending_){auto entry=std::move(*pending_);pending_.reset();accept(std::move(entry));}
    auto emit=[&](ObservationInterval interval){
      VELOX_CHECK(current_);
      accept({std::move(interval),std::move(current_)});
    };
    while(batch && !pending_ && output.size()<limit){
      if(pos%128==0)check();
      const auto left=node->referenceWidth();auto& cfg=node->config();
      auto time=value(batch,left+cfg.observation_time_ordinal(),pos);
      std::vector<int64_t> groups;
      for(auto& g:cfg.group_keys()){auto x=value(batch,left+g.observation_ordinal(),pos);if(!x)break;groups.push_back(*x);}
      if(time && groups.size()==static_cast<size_t>(cfg.group_keys_size())){
        auto seq=value(batch,left+cfg.observation_sequence_ordinal(),pos);
        auto ident=value(batch,left+cfg.observation_id_ordinal(),pos);
        VELOX_USER_CHECK(seq&&ident,"TemporalMatch observation requires stable sequence and ID");
        if(generator_.add({{std::move(groups),*time},*seq,*ident,ordinal_++},emit))
          current_=copyPayload(batch,pos,node->payloadWidth()+1);
      }
      advance();
    }
    if(noMoreInput_&&!batch&&!flushed_&&!pending_&&output.size()<limit){generator_.finish(emit);flushed_=true;}
    if(output.empty())return nullptr;
    auto size=static_cast<vx::vector_size_t>(output.size());auto type=node->outputType();
    std::vector<vx::VectorPtr> children;
    for(size_t ch=0;ch<type->size();++ch){
      auto values=vx::BaseVector::create(type->childAt(ch),size,pool());
      for(vx::vector_size_t row=0;row<size;++row){
        auto& [interval,payload]=output[row];
        if(ch<=node->payloadWidth()) values->copy(payload->childAt(ch).get(),row,0,1);
        else {
          const auto extra=ch-node->payloadWidth()-1;
          const auto g=interval.row.event.group.size();
          values->asFlatVector<int64_t>()->set(row,extra<g?interval.row.event.group[extra]:extra==g?interval.begin:interval.end);
        }
      }
      children.emplace_back(std::move(values));
    }
    return std::make_shared<vx::RowVector>(pool(),type,vx::BufferPtr(nullptr),size,std::move(children));
  }
 private:
  CanonicalObservationIntervals generator_;
  vx::RowVectorPtr current_;
  std::optional<std::pair<ObservationInterval,vx::RowVectorPtr>> pending_;
  uint64_t ordinal_{0};bool flushed_{false};
};
class SweepOperator final: public UnaryTemporal {
 public:
  SweepOperator(int32_t id,vx::exec::DriverCtx* c,Node n):UnaryTemporal(id,c,n),sweep_(n->config().group_keys_size()){}
  void close() override {
    active_.reset();
    UnaryTemporal::close();
  }
  vx::RowVectorPtr getOutput() override {
    if(!batch)return nullptr;
    // Both final producer sorts are blocking. No output before all original input was charged.
    VELOX_CHECK(bridge()->budget.ready(),"TemporalMatch original input was not verified before output");
    const auto width=node->payloadWidth(), groupCount=static_cast<size_t>(node->config().group_keys_size());
    const auto limit=std::max<size_t>(1,std::min<size_t>(outputBatchRows(),256));
    std::vector<std::pair<vx::RowVectorPtr,vx::RowVectorPtr>> output;
    uint64_t used=0;
    const auto batchTarget=outputByteTarget();
    while(batch&&output.size()<limit){
      if(pos%128==0)check();
      auto& side=decoder(width);VELOX_CHECK(!side.isNullAt(pos));
      const bool isInterval=side.valueAt<bool>(pos);
      std::vector<int64_t> group;
      for(size_t g=0;g<groupCount;++g){auto x=value(batch,width+1+g,pos);if(!x)break;group.push_back(*x);}
      auto event=value(batch,width+1+groupCount,pos);
      if(isInterval){
        auto end=value(batch,width+2+groupCount,pos);
        auto center=value(batch,node->referenceWidth()+node->config().observation_time_ordinal(),pos);
        VELOX_CHECK(event&&end&&center&&group.size()==groupCount);
        sweep_.admit({{{group,*center},0,0,ordinal_++},*event,*end});
        active_=copyPayload(batch,pos,width);
      } else {
        bool match=event&&group.size()==groupCount&&sweep_.match({std::move(group),*event}).has_value();
        if (match || node->config().left_outer()) {
          // Charge only the projected output payload. New internal sort keys and
          // an unrelated active observation must not change the V1 row budget.
          auto ref=copyPayload(batch,pos,node->referenceWidth());
          auto obs=match?active_:nullptr;
          const auto charge=bytes(ref)+(obs?bytes(obs):0);
          VELOX_USER_CHECK_LE(charge,node->config().max_input_bytes(),"Temporal output row exceeds input limit");
          if(temporalBatchWouldExceed(used,charge,batchTarget,!output.empty()))break;
          used+=charge;
          output.emplace_back(std::move(ref),std::move(obs));
        }
      }
      advance();
    }
    if(output.empty())return nullptr;
    const auto size=static_cast<vx::vector_size_t>(output.size());auto type=node->outputType();
    std::vector<vx::VectorPtr> children;
    for(size_t ch=0;ch<type->size();++ch){
      auto values=vx::BaseVector::create(type->childAt(ch),size,pool());
      for(vx::vector_size_t row=0;row<size;++row){
        auto& [ref,obs]=output[row];
        if(ch<node->referenceWidth())values->copy(ref->childAt(ch).get(),row,0,1);
        else if(obs)values->copy(obs->childAt(ch).get(),row,0,1);
        else values->setNull(row,true);
      }
      children.emplace_back(std::move(values));
    }
    return std::make_shared<vx::RowVector>(pool(),type,vx::BufferPtr(nullptr),size,std::move(children));
  }
 private:
  CanonicalIntervalSweep sweep_;
  vx::RowVectorPtr active_;uint64_t ordinal_{0};
};
class Translator final:public vx::exec::Operator::PlanNodeTranslator {
 public:
  std::unique_ptr<vx::exec::JoinBridge> toJoinBridge(const vx::core::PlanNodePtr& n) override{
    auto node=std::dynamic_pointer_cast<const TemporalMatchNode>(n);
    return node&&node->stage()==TemporalStage::kSweep?std::make_unique<TemporalBudgetBridge>(node):nullptr;
  }
  std::unique_ptr<vx::exec::Operator> toOperator(vx::exec::DriverCtx* c,int32_t id,const vx::core::PlanNodePtr& n) override{
    auto node=std::dynamic_pointer_cast<const TemporalMatchNode>(n);if(!node)return nullptr;
    switch(node->stage()){
      case TemporalStage::kReferenceBudget:case TemporalStage::kObservationBudget:return std::make_unique<BudgetOperator>(id,c,node);
      case TemporalStage::kIntervals:return std::make_unique<IntervalOperator>(id,c,node);
      case TemporalStage::kSweep:return std::make_unique<SweepOperator>(id,c,node);
    }return nullptr;
  }
};
}
void registerTemporalMatchOperator(){vx::exec::Operator::registerOperator(std::make_unique<Translator>());}
}
