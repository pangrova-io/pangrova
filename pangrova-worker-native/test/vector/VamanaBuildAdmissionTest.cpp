#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <filesystem>
#include <fstream>
#include <limits>
#include <stdexcept>
#include <string>
#include <vector>

#include "vector/diskann/DiskAnnBuilder.h"

namespace pangrova::vector::diskann::test {
namespace {

class CountingOwner final : public resource::OwnerMemoryResource {
 public:
  explicit CountingOwner(size_t limit = std::numeric_limits<size_t>::max()) : limit_(limit) {}
  size_t used = 0;
  size_t peak = 0;

 private:
  void* do_allocate(size_t bytes, size_t alignment) override {
    if (bytes > limit_ - used) throw std::bad_alloc();
    auto* value = resource::standaloneHeapResource().allocate(bytes, alignment);
    used += bytes;
    peak = std::max(used, peak);
    return value;
  }
  void do_deallocate(void* value, size_t bytes, size_t alignment) override {
    resource::standaloneHeapResource().deallocate(value, bytes, alignment);
    used -= bytes;
  }
  bool do_is_equal(const OwnerMemoryResource& other) const noexcept override { return this == &other; }
  size_t limit_;
};

VamanaConfig config() {
  VamanaConfig value;
  value.dimension = 4;
  value.maxDegree = 8;
  value.searchListSize = 32;
  value.pqSubvectors = 2;
  value.pqBitsPerCode = 3;
  return value;
}

TEST(VamanaBuildAdmissionTest, BuilderAdmitsResidentAndRetainedBytesBeforeAllocation) {
  std::array<float, 256> values{};
  for (size_t i = 0; i < values.size(); ++i) values[i] = static_cast<float>(i % 97);
  auto policy = config();
  const uint64_t retained = sizeof(values);
  const uint64_t grant = VamanaIndex::estimatePeakBuildBytes(64, 4, policy, retained);
  CountingOwner owner;
  VamanaIndex denied(policy, "unused.graph");
  EXPECT_THROW(denied.build(values.data(), 64, 4, {owner, [] {}, grant - 1, retained}),
      std::runtime_error);
  EXPECT_EQ(owner.peak, 0);

  VamanaIndex admitted(policy, "unused.graph");
  admitted.build(values.data(), 64, 4, {owner, [] {}, grant, retained});
  EXPECT_EQ(admitted.numVectors(), 64);
  EXPECT_GT(owner.peak, 0);
  EXPECT_EQ(owner.used, 0);
  EXPECT_LE(owner.peak + admitted.memoryBytes() + retained, grant);
}

TEST(VamanaBuildAdmissionTest, ScratchQuotaCancellationAndNonfiniteInputsReleaseOwnership) {
  std::array<float, 256> values{};
  for (size_t i = 0; i < values.size(); ++i) values[i] = static_cast<float>(i % 97);
  auto policy = config();
  CountingOwner scarce(1);
  {
    VamanaIndex denied(policy, "unused.graph");
    EXPECT_THROW(denied.build(values.data(), 64, 4, {scarce, [] {}}), std::bad_alloc);
  }
  EXPECT_EQ(scarce.used, 0);

  CountingOwner owner;
  size_t checkpoints = 0;
  {
    VamanaIndex cancelled(policy, "unused.graph");
    EXPECT_THROW(cancelled.build(values.data(), 64, 4, {owner, [&] {
      if (++checkpoints == 25) throw std::runtime_error("cancel build");
    }}), std::runtime_error);
  }
  EXPECT_EQ(owner.used, 0);
  EXPECT_GT(owner.peak, 0);
  values[9] = std::numeric_limits<float>::quiet_NaN();
  {
    VamanaIndex invalid(policy, "unused.graph");
    EXPECT_THROW(invalid.build(values.data(), 64, 4, {owner, [] {}}), std::invalid_argument);
  }
  EXPECT_EQ(owner.used, 0);
}

}  // namespace
}  // namespace pangrova::vector::diskann::test
