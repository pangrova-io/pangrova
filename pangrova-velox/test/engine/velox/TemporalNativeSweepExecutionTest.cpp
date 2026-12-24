#include <gtest/gtest.h>
#include <folly/ScopeGuard.h>
#include <cstdlib>
#include <filesystem>
#include <algorithm>
#include <atomic>
#include <chrono>
#include <map>
#include <unordered_map>
#include <stdexcept>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <vector>

#include "CanonicalTestPlan.h"
#include "TestMemoryHelper.h"
#include "engine/velox/plan/VeloxPlanConverter.h"
#include "pangrova/protocol/v2/plan_extension.pb.h"
#include "substrait/plan.pb.h"
#include "velox/core/PlanFragment.h"
#include "velox/core/QueryCtx.h"
#include "velox/exec/HashPartitionFunction.h"
#include "velox/exec/Task.h"
#include "velox/exec/Spill.h"
#include "engine/velox/runner/TaskSpillDirectory.h"
#include "velox/expression/FunctionRegistrySnapshot.h"
#include "velox/vector/DecodedVector.h"
#include "velox/vector/tests/utils/VectorMaker.h"

namespace pangrova::velox::test {
namespace {
using namespace facebook::velox;
using OptionalLong=std::optional<int64_t>;
struct Reference {OptionalLong group,time; int64_t id; std::string payload;};
struct Observation {OptionalLong group,time; int64_t sequence,id; std::string payload;};

void schemaField(substrait::NamedStruct* schema,const char* name,bool text=false) {
  schema->add_names(name);
  auto* type=schema->mutable_struct_()->add_types();
  if(text)type->mutable_string()->set_nullability(substrait::Type::NULLABILITY_NULLABLE);
  else type->mutable_i64()->set_nullability(substrait::Type::NULLABILITY_NULLABLE);
}
void number(substrait::Expression::Nested::Struct* row,OptionalLong value) {
  auto* literal=row->add_fields()->mutable_literal();
  if(value)literal->set_i64(*value);
  else literal->mutable_null()->mutable_i64()->set_nullability(substrait::Type::NULLABILITY_NULLABLE);
}
void text(substrait::Expression::Nested::Struct* row,const std::string& value) {
  row->add_fields()->mutable_literal()->set_string(value);
}

substrait::Plan temporalPlan(const std::vector<Reference>& refs,const std::vector<Observation>& obs,
    uint64_t maxRows,uint64_t maxBytes) {
  substrait::Plan plan;
  auto* root=plan.add_relations()->mutable_root();
  for(auto* name:{"rg","rt","rid","rp","og","ot","seq","oid","op"})root->add_names(name);
  auto* relation=root->mutable_input()->mutable_extension_multi();
  auto* left=relation->add_inputs()->mutable_read();
  for(auto* name:{"rg","rt","rid"})schemaField(left->mutable_base_schema(),name);
  schemaField(left->mutable_base_schema(),"rp",true);
  auto* leftRows=left->mutable_virtual_table();
  for(const auto& row:refs){auto* r=leftRows->add_expressions();number(r,row.group);number(r,row.time);number(r,row.id);text(r,row.payload);}
  auto* right=relation->add_inputs()->mutable_read();
  for(auto* name:{"og","ot","seq","oid"})schemaField(right->mutable_base_schema(),name);
  schemaField(right->mutable_base_schema(),"op",true);
  auto* rightRows=right->mutable_virtual_table();
  for(const auto& row:obs){auto* r=rightRows->add_expressions();number(r,row.group);number(r,row.time);number(r,row.sequence);number(r,row.id);text(r,row.payload);}
  protocol::v2::RelationDetailEnvelope envelope;envelope.set_schema_version(1);
  auto* detail=envelope.mutable_temporal_match();
  detail->set_plan_node_id("temporal-test");
  auto* group=detail->add_group_keys();group->set_reference_ordinal(0);group->set_observation_ordinal(0);
  detail->set_reference_time_ordinal(1);detail->set_observation_time_ordinal(1);
  detail->set_observation_sequence_ordinal(2);detail->set_observation_id_ordinal(3);
  detail->set_mode(protocol::v2::TEMPORAL_MATCH_MODE_NEAREST);
  detail->set_tolerance_ns(5);detail->set_left_outer(true);
  detail->set_max_input_rows(maxRows);detail->set_max_input_bytes(maxBytes);
  relation->mutable_detail()->PackFrom(envelope);
  return pangrova::test::canonicalTestPlan(std::move(plan));
}

struct Result {
  struct Value {std::string reference; OptionalLong observation; std::optional<std::string> payload; bool operator==(const Value&) const=default;};
  std::map<int64_t,Value> rows;
  uint64_t emitted{0};
  uint64_t largestBatchRows{0};
  uint64_t spillBytes{0};
  std::string error;
};

// Asynchronous real SDK Task, using the same callback shape as GenerateSeriesDeterminismTest.
Result execute(const substrait::Plan& plan, bool forceSpill=false, uint64_t spillLimit=64ULL<<20,
    uint32_t preferredRows=1, uint64_t preferredBytes=10ULL<<20) {
  static std::atomic<uint64_t> next{0};
  const auto registry=exec::FunctionRegistrySnapshot::capture();
  VeloxPlanConverter converter(registry);
  const auto encoded=plan.SerializeAsString();
  auto node=converter.convert({encoded.begin(),encoded.end()},{});
  auto result=std::make_shared<Result>();
  auto lock=std::make_shared<std::mutex>();
  auto consumer=[result,lock](RowVectorPtr batch,bool,ContinueFuture*) {
    if(!batch)return exec::BlockingReason::kNotBlocked;
    DecodedVector ids(*batch->childAt(2)), left(*batch->childAt(3)), match(*batch->childAt(7)), payload(*batch->childAt(8));
    std::lock_guard guard(*lock);
    result->emitted+=batch->size();
    result->largestBatchRows=std::max<uint64_t>(result->largestBatchRows,batch->size());
    for(vector_size_t i=0;i<batch->size();++i) {
      auto id=ids.valueAt<int64_t>(i);
      Result::Value row{left.valueAt<StringView>(i).str(),
          match.isNullAt(i)?OptionalLong{}:OptionalLong{match.valueAt<int64_t>(i)},
          payload.isNullAt(i)?std::optional<std::string>{}:std::optional<std::string>{payload.valueAt<StringView>(i).str()}};
      EXPECT_TRUE(result->rows.emplace(id,std::move(row)).second);
    }
    return exec::BlockingReason::kNotBlocked;
  };
  std::unordered_map<std::string,std::string> settings{
      {"require_function_registry_snapshot","true"},
      {core::QueryConfig::kPreferredOutputBatchRows,std::to_string(preferredRows)},
      {core::QueryConfig::kPreferredOutputBatchBytes,std::to_string(preferredBytes)}};
  std::optional<exec::TestScopedSpillInjection> injection;
  std::string scratch;
  auto removeScratch=folly::makeGuard([&] {
    if (!scratch.empty()) {
      std::error_code ec;
      std::filesystem::remove_all(scratch,ec);
      EXPECT_FALSE(ec)<<ec.message();
    }
  });
  pangrova::velox::TaskSpillDirectory taskScratch;
  std::optional<common::SpillDiskOptions> spillOptions;
  if (forceSpill) {
    auto requested=(std::filesystem::temp_directory_path()/"temporal-spill-XXXXXX").string();
    if (::mkdtemp(requested.data())==nullptr) throw std::runtime_error("Cannot create temporal spill fixture");
    scratch=std::move(requested);
    taskScratch.open(scratch);
    common::SpillDiskOptions opts;
    opts.spillDirPath=taskScratch.path();
    opts.spillDirCreated=true;
    spillOptions=std::move(opts);
    settings.emplace(core::QueryConfig::kSpillEnabled,"true");
    settings.emplace(core::QueryConfig::kOrderBySpillEnabled,"true");
    settings.emplace(core::QueryConfig::kMaxSpillBytes,std::to_string(spillLimit));
    // This is the same pinned Velox test hook used by upstream OrderByTest.
    // It forces actual spill IO, not a fabricated counter or a production switch.
    injection.emplace(100);
  }
  auto query=core::QueryCtx::create(pangrova::jni::globalExecutor().get(),
      core::QueryConfig(std::move(settings),registry));
  auto task=exec::Task::create("temporal-native-"+std::to_string(next.fetch_add(1)),
      core::PlanFragment{node},0,std::move(query),exec::Task::ExecutionMode::kParallel,std::move(consumer),
      0,std::move(spillOptions));
  task->start(2);
  auto finished=task->taskCompletionFuture().via(pangrova::jni::globalExecutor().get());
  finished.wait(std::chrono::seconds(20));
  if(!finished.isReady()){
    auto stopped=task->requestCancel().via(pangrova::jni::globalExecutor().get());
    stopped.wait(std::chrono::seconds(10));
    EXPECT_TRUE(stopped.isReady())<<"native temporal task did not drain";
    ADD_FAILURE()<<"native temporal task timeout";
  }
  auto deadline=std::chrono::steady_clock::now()+std::chrono::seconds(2);
  while(task->numRunningDrivers()!=0&&std::chrono::steady_clock::now()<deadline)std::this_thread::yield();
  EXPECT_EQ(task->numRunningDrivers(),0);
  if(task->error())result->error=task->errorMessage();
  for (const auto& pipeline:task->taskStats().pipelineStats) {
    for (const auto& op:pipeline.operatorStats) result->spillBytes+=op.spilledBytes;
  }
  std::lock_guard guard(*lock);
  return *result;
}

TEST(TemporalNativeSweepExecutionTest, SharedInputBudgetAndLateDuplicateFailBeforeAnyOutput) {
  pangrova::test::testMemoryManager();
  std::vector<Reference> refs{{1,10,1,"r"},{1,20,2,"s"}};
  std::vector<Observation> obs{{1,10,0,4,"o"},{1,20,0,5,"p"}};
  // Both sides separately fit 3 rows, so only a stage-global admission rejects.
  auto excess=execute(temporalPlan(refs,obs,3,64ULL<<20));
  EXPECT_NE(excess.error.find("input row limit exceeded"),std::string::npos);
  EXPECT_EQ(excess.emitted,0);
  // Duplicate appears at the end of the far group, after earlier possible matches.
  obs.push_back({99,100,0,6,"late"});obs.push_back({99,100,0,6,"duplicate"});
  auto duplicate=execute(temporalPlan(refs,obs,65536,64ULL<<20));
  EXPECT_NE(duplicate.error.find("duplicate temporal observation identity"),std::string::npos);
  EXPECT_EQ(duplicate.emitted,0);
}
TEST(TemporalNativeSweepExecutionTest, RepeatedWidePayloadRemainsExactAndMissingPayloadStaysNull) {
  pangrova::test::testMemoryManager();
  const std::string left(256*1024,'L'),right(1024*1024,'R');
  std::vector<Reference> refs{{1,10,1,left},{1,11,2,left},{1,100,3,left},{std::nullopt,11,4,left}};
  std::vector<Observation> obs{{1,10,0,9,right}};
  auto exact=execute(temporalPlan(refs,obs,65536,64ULL<<20));
  ASSERT_TRUE(exact.error.empty())<<exact.error;
  ASSERT_EQ(exact.emitted,refs.size());
  for(const auto& ref:refs){
    const auto& row=exact.rows.at(ref.id);EXPECT_EQ(row.reference,left);
    if(ref.id<3){EXPECT_EQ(row.observation,9);EXPECT_EQ(row.payload,right);}
    else {EXPECT_FALSE(row.observation);EXPECT_FALSE(row.payload);}
  }
  auto excess=execute(temporalPlan(refs,obs,65536,64*1024));
  EXPECT_NE(excess.error.find("input byte limit exceeded"),std::string::npos);
  EXPECT_EQ(excess.emitted,0);
}
TEST(TemporalNativeSweepExecutionTest, PreferredOutputBytesBoundRepeatedWideWinner) {
  pangrova::test::testMemoryManager();
  constexpr uint64_t mib=1ULL<<20;
  const std::string wide(mib,'W');
  std::vector<Reference> refs;
  for(int64_t i=0;i<12;++i)refs.push_back({1,10,i,"reference"});
  const std::vector<Observation> obs{{1,10,0,9,wide}};
  const auto plan=temporalPlan(refs,obs,65536,64ULL<<20);
  const auto baseline=execute(plan,false,64ULL<<20,256,64*mib);
  ASSERT_TRUE(baseline.error.empty())<<baseline.error;
  ASSERT_EQ(baseline.emitted,refs.size());
  const auto bounded=execute(plan,false,64ULL<<20,256,4*mib);
  ASSERT_TRUE(bounded.error.empty())<<bounded.error;
  EXPECT_EQ(bounded.rows,baseline.rows);
  EXPECT_EQ(bounded.emitted,baseline.emitted);
  EXPECT_LE(bounded.largestBatchRows,3); // 4 wide rows exceed 4 MiB including references
  const auto oversized=execute(plan,false,64ULL<<20,256,mib/2);
  ASSERT_TRUE(oversized.error.empty())<<oversized.error;
  EXPECT_EQ(oversized.rows,baseline.rows);
  EXPECT_EQ(oversized.emitted,baseline.emitted);
  EXPECT_EQ(oversized.largestBatchRows,1); // admitted row wider than target still makes progress
  for(const auto& ref:refs) {
    EXPECT_EQ(bounded.rows.at(ref.id).observation,9);
    EXPECT_EQ(bounded.rows.at(ref.id).payload,wide);
  }
}
TEST(TemporalNativeSweepExecutionTest, ForcedSdkSpillPreservesHotGroupAndLateFailurePublishesNothing) {
  pangrova::test::testMemoryManager();
  std::vector<Reference> refs;
  std::vector<Observation> obs;
  for (int64_t i=255;i>=0;--i) {
    // Intentionally reverse input order and repeat one hot group. Nonempty
    // interval-sort batches exercise files across more than one output page.
    refs.push_back({1,i*4+1,i,std::string(256,'R')});
    obs.push_back({1,i*4,0,i,std::to_string(i)+std::string(1024,'O')});
  }
  const auto plan=temporalPlan(refs,obs,65536,64ULL<<20);
  const auto baseline=execute(plan);
  ASSERT_TRUE(baseline.error.empty())<<baseline.error;
  ASSERT_EQ(baseline.emitted,refs.size());
  const auto spilled=execute(plan,true);
  ASSERT_TRUE(spilled.error.empty())<<spilled.error;
  EXPECT_GT(spilled.spillBytes,0);
  EXPECT_LE(spilled.spillBytes,64ULL<<20);
  EXPECT_EQ(spilled.rows,baseline.rows);
  EXPECT_EQ(spilled.emitted,baseline.emitted);
  for (const auto& ref:refs) {
    EXPECT_EQ(spilled.rows.at(ref.id).observation,ref.id);
  }
  auto limited=execute(plan,true,1);
  EXPECT_FALSE(limited.error.empty());
  EXPECT_EQ(limited.emitted,0);
  obs.push_back({99,100,0,900,"far"});
  obs.push_back({99,100,0,900,"duplicate"});
  auto duplicate=execute(temporalPlan(refs,obs,65536,64ULL<<20),true);
  EXPECT_NE(duplicate.error.find("duplicate temporal observation identity"),std::string::npos);
  EXPECT_EQ(duplicate.emitted,0);
}
template <typename Row> std::vector<std::vector<Row>> splitByNativeHash(const std::vector<Row>& input,int partitions) {
  auto pool=pangrova::test::testLeafPool("temporal-partition-keys");
  facebook::velox::test::VectorMaker maker(pool.get());
  std::vector<OptionalLong> groups;for(const auto& row:input)groups.push_back(row.group);
  auto keys=maker.rowVector({"group"},{maker.flatVectorNullable<int64_t>(groups)});
  exec::HashPartitionFunctionSpec spec(keys->rowType(),{0});
  auto hash=spec.create(partitions,false);
  std::vector<uint32_t> destinations(keys->size());
  if(auto single=hash->partition(*keys,destinations))std::fill(destinations.begin(),destinations.end(),*single);
  std::vector<std::vector<Row>> output(partitions);
  for(size_t i=0;i<input.size();++i)output.at(destinations[i]).push_back(input[i]);
  return output;
}
TEST(TemporalNativeSweepExecutionTest, ActualSdkPartitionFunctionAndIndependentTasksMatchUnpartitionedResult) {
  pangrova::test::testMemoryManager();
  std::vector<Reference> refs;std::vector<Observation> obs;
  for(int64_t g=0;g<17;++g){
    refs.push_back({g,10,g*2,"past"});refs.push_back({g,12,g*2+1,"nearest"});
    obs.push_back({g,8,0,g*2,"earlier"});obs.push_back({g,13,0,g*2+1,"later"});
  }
  refs.push_back({std::nullopt,10,34,"missing"});
  const auto all=execute(temporalPlan(refs,obs,65536,64ULL<<20));
  ASSERT_TRUE(all.error.empty())<<all.error;
  for(int partitions:{2,3,7}){
    auto left=splitByNativeHash(refs,partitions);auto right=splitByNativeHash(obs,partitions);
    std::map<int64_t,Result::Value> combined;uint64_t emitted=0;
    for(int p=0;p<partitions;++p){
      auto part=execute(temporalPlan(left[p],right[p],65536,64ULL<<20));
      ASSERT_TRUE(part.error.empty())<<part.error;
      emitted+=part.emitted;for(auto& [key,row]:part.rows)EXPECT_TRUE(combined.emplace(key,row).second);
    }
    EXPECT_EQ(emitted,all.emitted);EXPECT_EQ(combined,all.rows);
  }
  // This is an actual SDK partition+task oracle, not coordinator shuffle/Flight E2E.
}
}
}
