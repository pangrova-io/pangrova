#include <gtest/gtest.h>
#include <array>
#include <limits>
#include <thread>
#include "capabilities/temporal/CanonicalObservationIntervals.h"
#include "capabilities/temporal/TemporalInputBudget.h"
namespace pangrova::temporal {
namespace {
using namespace detail;
TEST(TemporalOrderedStreamTest, ExactAcrossGroupsSignedBoundsAndDuplicateWinners) {
  using T=int64_t; constexpr T lo=std::numeric_limits<T>::min(),hi=std::numeric_limits<T>::max();
  const std::array<T,13> vals{lo,lo+1,lo+2,-5,-3,-1,0,1,3,5,hi-2,hi-1,hi};
  size_t checked=0;
  for(auto a:vals)for(auto b:vals)for(auto c:vals){
    if(!(a<b&&b<c))continue;
    const std::vector<TemporalObservation> original{{{{7},a},0,0,1},{{{7},a},1,0,4},{{{7},b},0,0,2},{{{7},c},0,0,3},{{{8},b},0,0,5}};
    TemporalObservationIndex index(original,1,original.size());
    for(auto mode:{TemporalLookupMode::kAtOrBefore,TemporalLookupMode::kNearest})
    for(auto tol:std::array<uint64_t,6>{0,1,2,5,uint64_t{1}<<63,std::numeric_limits<uint64_t>::max()}){
      CanonicalObservationIntervals source(1,mode,tol);
      std::vector<ObservationInterval> intervals;
      auto emit=[&](auto row){intervals.push_back(std::move(row));};
      for(auto row:original) {
        source.add(row,emit);
      }
      source.finish(emit);
      ASSERT_EQ(intervals.size(),size_t{4});
      CanonicalIntervalSweep sweep(1);size_t cursor=0;
      for(auto group:{6,7,8,9})for(auto ref:vals){
        TemporalEventKey key{{group},ref};
        while(cursor<intervals.size()&&std::tie(intervals[cursor].row.event.group,intervals[cursor].begin)<=std::tie(key.group,key.time_ns))
          sweep.admit(intervals[cursor++]);
        ASSERT_EQ(sweep.match(key),index.find(key,mode,tol));++checked;
      }
    }
  }
  EXPECT_EQ(checked,size_t{178464});
}
TEST(TemporalOrderedStreamTest, BoundedHotGroupAcrossPagesAndRejectsLateIntervals) {
  CanonicalObservationIntervals source(1,TemporalLookupMode::kNearest,100);
  uint64_t count=0;
  for(int64_t i=0;i<1000000;++i)source.add({{{7},i},0,0,static_cast<uint64_t>(i)},[&](auto){++count;});
  source.finish([&](auto){++count;});EXPECT_EQ(count,uint64_t{1000000});
  CanonicalIntervalSweep sweep(1);
  sweep.admit({{{{7},0},0,0,1},0,999999});
  for(int page=0;page<1000;++page)for(int offset=0;offset<1000;++offset)
    ASSERT_EQ(sweep.match({{7},page*1000+offset}),1);
  EXPECT_FALSE(sweep.match({{7},1000000}));
  EXPECT_THROW(sweep.admit({{{{7},0},0,0,2},0,0}),std::invalid_argument);
  EXPECT_THROW(source.add({{{7},1000000},0,0,1000000},[](auto){}),std::invalid_argument);
  CanonicalObservationIntervals bad(1,TemporalLookupMode::kNearest,0);
  TemporalObservation row{{{7},1},0,0,0};bad.add(row,[](auto){});
  EXPECT_THROW(bad.add(row,[](auto){}),std::invalid_argument);
}
TEST(TemporalOrderedStreamTest, PreferredOutputBytesBatchWideRowsWithoutUnsignedUnderflow) {
  constexpr uint64_t mib=1ULL<<20;
  EXPECT_FALSE(temporalBatchWouldExceed(0,5*mib,4*mib,false)); // one admitted oversized row
  EXPECT_TRUE(temporalBatchWouldExceed(5*mib,1,4*mib,true)); // never subtract past target
  EXPECT_TRUE(temporalBatchWouldExceed(4*mib,1,4*mib,true));
  EXPECT_FALSE(temporalBatchWouldExceed(3*mib,mib,4*mib,true));
  EXPECT_TRUE(temporalBatchWouldExceed(3*mib,mib+1,4*mib,true));
  EXPECT_TRUE(temporalBatchWouldExceed(std::numeric_limits<uint64_t>::max(),1,4*mib,true));
}
TEST(TemporalOrderedStreamTest, V1BudgetCountsBothSidesBeforePublication) {
  using B=TemporalInputBudget;
  B budget(65536,64ull*1024*1024);
  auto a=std::thread([&]{for(int i=0;i<32768;++i)budget.admit(B::Side::kReference,1,512);budget.end(B::Side::kReference);});
  auto b=std::thread([&]{for(int i=0;i<32768;++i)budget.admit(B::Side::kObservation,1,512);budget.end(B::Side::kObservation);});
  a.join();b.join();EXPECT_TRUE(budget.ready());
  B rowLimit(65536,64ull*1024*1024);rowLimit.admit(B::Side::kReference,40000,0);
  EXPECT_THROW(rowLimit.admit(B::Side::kObservation,25537,0),std::invalid_argument);
  rowLimit.admit(B::Side::kObservation,25536,0);rowLimit.end(B::Side::kObservation);EXPECT_FALSE(rowLimit.ready());
  rowLimit.end(B::Side::kReference);EXPECT_TRUE(rowLimit.ready());
  B bytes(10,1024);bytes.admit(B::Side::kReference,1,256);
  EXPECT_THROW(bytes.admit(B::Side::kObservation,1,257),std::invalid_argument);
  bytes.admit(B::Side::kObservation,1,256);bytes.end(B::Side::kObservation);EXPECT_FALSE(bytes.ready());
  bytes.end(B::Side::kReference);EXPECT_TRUE(bytes.ready());
  EXPECT_THROW(bytes.admit(B::Side::kObservation,0,0),std::invalid_argument);
}
}
}
