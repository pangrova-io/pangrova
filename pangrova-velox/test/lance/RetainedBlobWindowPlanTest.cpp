#include "lance/RetainedBlobWindowPlan.h"

#include <gtest/gtest.h>

#include <limits>

namespace pangrova::lance {
namespace {

TEST(RetainedBlobWindowPlanTest, NullIsDistinctFromAnEmptyBlob) {
  EXPECT_EQ(planRetainedBlobWindow(true, 0, 0, 0, false), RetainedBlobWindowMode::NullDescriptor);
  EXPECT_FALSE(planRetainedBlobWindow(true, 0, 0, 0, true));
  EXPECT_FALSE(planRetainedBlobWindow(true, 1, 0, 0, false));
  EXPECT_EQ(planRetainedBlobWindow(false, 0, 0, 0, true), RetainedBlobWindowMode::Carrier);
  EXPECT_FALSE(planRetainedBlobWindow(false, 0, 0, 0, false));
}

TEST(RetainedBlobWindowPlanTest, OnlyAnInteriorZeroLengthWindowMayOmitTheCarrier) {
  EXPECT_EQ(planRetainedBlobWindow(false, 5, 1, 0, false), RetainedBlobWindowMode::EmptyInterior);
  EXPECT_FALSE(planRetainedBlobWindow(false, 5, 1, 0, true));
  EXPECT_EQ(planRetainedBlobWindow(false, 5, 2, 3, true), RetainedBlobWindowMode::Carrier);
  EXPECT_FALSE(planRetainedBlobWindow(false, 5, 2, 3, false));
  EXPECT_EQ(planRetainedBlobWindow(false, 5, 5, 0, true), RetainedBlobWindowMode::Carrier);
  EXPECT_FALSE(planRetainedBlobWindow(false, 5, 5, 0, false));
}

TEST(RetainedBlobWindowPlanTest, RejectsOutOfBoundsOrUnsignedWraparound) {
  constexpr auto max = std::numeric_limits<uint64_t>::max();
  EXPECT_FALSE(planRetainedBlobWindow(false, 5, 6, 0, false));
  EXPECT_FALSE(planRetainedBlobWindow(false, 5, 2, 4, true));
  EXPECT_FALSE(planRetainedBlobWindow(false, max, max, 1, true));
  EXPECT_EQ(planRetainedBlobWindow(false, max, max - 1, 1, true), RetainedBlobWindowMode::Carrier);
}

}  // namespace
}  // namespace pangrova::lance
