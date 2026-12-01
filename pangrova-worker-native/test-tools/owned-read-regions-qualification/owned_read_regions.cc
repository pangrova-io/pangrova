// Actual shared pool-retention, output transfer, bounded range planning and
// task byte-accounting component; no Folly/Velox/provider dependencies.
#include "engine/resource/ExactRangePlan.h"
#include "engine/resource/RetainedPoolBuffer.h"
#include "engine/resource/TaskObjectReadBudget.h"

#include <array>
#include <cstring>
#include <iostream>
#include <unordered_map>

using namespace pangrova::resource;
namespace {
void require(bool condition, const char* reason) {
  if (!condition) throw std::runtime_error(reason);
}

struct PoolEvidence {
  uint64_t live = 0;
  uint64_t peak = 0;
  unsigned allocations = 0;
  unsigned frees = 0;
  bool destroyed = false;
};

class CountingPool {
 public:
  CountingPool(std::shared_ptr<PoolEvidence> evidence, uint64_t limit)
      : evidence_(std::move(evidence)), limit_(limit) {}
  ~CountingPool() {
    if (!sizes_.empty() || evidence_->live != 0) std::terminate();
    evidence_->destroyed = true;
  }
  void* allocate(int64_t size) {
    if (size <= 0 || static_cast<uint64_t>(size) > limit_ - evidence_->live) {
      throw std::bad_alloc();
    }
    auto pointer = ::operator new(static_cast<size_t>(size));
    try { sizes_.emplace(pointer, size); }
    catch (...) { ::operator delete(pointer); throw; }
    evidence_->live += static_cast<uint64_t>(size);
    evidence_->peak = std::max(evidence_->peak, evidence_->live);
    ++evidence_->allocations;
    return pointer;
  }
  void free(void* pointer, int64_t size) {
    const auto position = sizes_.find(pointer);
    if (position == sizes_.end() || position->second != size) std::terminate();
    sizes_.erase(position);
    ::operator delete(pointer);
    evidence_->live -= static_cast<uint64_t>(size);
    ++evidence_->frees;
  }

 private:
  std::shared_ptr<PoolEvidence> evidence_;
  uint64_t limit_;
  std::unordered_map<void*, int64_t> sizes_;
};

using Payload = RetainedPoolBuffer<CountingPool>;
struct Output {
  std::unique_ptr<Payload> payload;
};

void retainedActualPayload() {
  constexpr uint64_t bytes = 8 * 1024 * 1024;
  auto evidence = std::make_shared<PoolEvidence>();
  auto pool = std::make_shared<CountingPool>(evidence, bytes);
  auto owner = std::make_unique<Payload>(pool, bytes);
  require(owner->size() == bytes && evidence->live == bytes, "Owned payload bypassed its pool");
  std::memset(owner->data(), 'r', owner->size());
  auto* context = owner.release();
  pool.reset();
  require(!evidence->destroyed && evidence->live == bytes && context->data()[bytes - 1] == 'r',
      "Actual buffer lost pool ownership before its consumer released it");
  // The same release callback used by the existing Native IOV bridge.
  Payload::release(nullptr, context);
  require(evidence->destroyed && evidence->live == 0 && evidence->allocations == 1 && evidence->frees == 1,
      "Transport release did not release the original pool and exact size");
}

void stagedFailureAndPublication() {
  auto evidence = std::make_shared<PoolEvidence>();
  auto pool = std::make_shared<CountingPool>(evidence, 8);
  std::array<Output, 2> outputs;
  outputs[0].payload = std::make_unique<Payload>(pool, 1);
  outputs[0].payload->data()[0] = 'a';
  {
    std::vector<std::unique_ptr<Output>> staged;
    auto item = std::make_unique<Output>();
    item->payload = std::make_unique<Payload>(pool, 4);
    staged.push_back(std::move(item));
    bool exhausted = false;
    try { (void)std::make_unique<Payload>(pool, 4); }
    catch (const std::bad_alloc&) { exhausted = true; }
    require(exhausted && !publishCompletedReadBuffers(outputs, staged) &&
        outputs[0].payload->data()[0] == 'a' && !outputs[1].payload,
        "Partial region failure changed caller output or bypassed the task pool limit");
  }
  require(evidence->live == 1, "Failed staged region leaked pool bytes");
  {
    std::vector<std::unique_ptr<Output>> staged;
    auto item = std::make_unique<Output>();
    item->payload = std::make_unique<Payload>(pool, 3);
    item->payload->data()[0] = 'b';
    staged.push_back(std::move(item));
    staged.push_back(nullptr);
    require(!publishCompletedReadBuffers(outputs, staged) && outputs[0].payload->data()[0] == 'a',
        "Null completed region caused partial publication");
    staged[1] = std::make_unique<Output>();
    staged[1]->payload = std::make_unique<Payload>(pool, 3);
    require(publishCompletedReadBuffers(outputs, staged) && outputs[0].payload->data()[0] == 'b' &&
        outputs[1].payload && evidence->live == 6, "Complete region publication ownership differs");
  }
  outputs = {};
  require(evidence->live == 0 && evidence->allocations == evidence->frees,
      "Published region output did not release its exact pool charges");
  for (const auto size : {uint64_t{0}, std::numeric_limits<uint64_t>::max()}) {
    bool rejected = false;
    try { (void)std::make_unique<Payload>(pool, size); }
    catch (const std::invalid_argument&) { rejected = true; }
    require(rejected, "Invalid region size reached the pool");
  }
}

void actualBoundedRangeAccounting() {
  constexpr uint64_t base = 100ULL * 1024 * 1024 * 1024;
  constexpr uint64_t bytes = 96ULL * 1024 * 1024 + 17;
  auto budget = std::make_shared<TaskObjectReadBudget>(bytes);
  uint64_t emitted = 0;
  unsigned calls = 0;
  {
    auto attempt = budget->begin(bytes);
    forEachBoundedReadRange(base, bytes, [&](uint64_t offset, uint64_t count) {
      require(offset == base + emitted && count > 0 && count <= kExactReadRangeBytes,
          "Bounded logical large-file region lost offset or transfer cap");
      attempt.startCall();
      attempt.completeCall(count);
      emitted += count;
      ++calls;
    });
  }
  const auto stats = budget->snapshot();
  require(emitted == bytes && calls == 13 && stats.requested_bytes == bytes &&
      stats.returned_bytes == bytes && stats.payload_calls == calls && stats.failed_calls == 0,
      "Bounded region logical byte evidence differs");
  auto failed = std::make_shared<TaskObjectReadBudget>(2 * kExactReadRangeBytes);
  try {
    auto attempt = failed->begin(2 * kExactReadRangeBytes);
    forEachBoundedReadRange(base, 2 * kExactReadRangeBytes, [&](uint64_t offset, uint64_t count) {
      attempt.startCall();
      if (offset != base) throw std::runtime_error("ordinary second joined read failed");
      attempt.completeCall(count);
    });
  } catch (const std::runtime_error&) {}
  const auto failedStats = failed->snapshot();
  require(failed->activeReads() == 0 && failedStats.returned_bytes == kExactReadRangeBytes &&
      failedStats.payload_calls == 2 && failedStats.failed_calls == 1,
      "Later bounded region failure forgot prior actual returned bytes");
  unsigned unexpected = 0;
  bool rejected = false;
  try {
    forEachBoundedReadRange(std::numeric_limits<uint64_t>::max() - 1, 2,
        [&](uint64_t, uint64_t) { ++unexpected; });
  } catch (const std::invalid_argument&) { rejected = true; }
  require(rejected && unexpected == 0, "Overflowing range issued a backend operation");
  std::cout << "PASS logical 96 MiB + 17 range at 100 GiB offset: 13 calls <=8 MiB, exact task accounting\n";
}
}  // namespace

int main() {
  try {
    retainedActualPayload();
    stagedFailureAndPublication();
    actualBoundedRangeAccounting();
    std::cout << "PASS actual task-owned 8 MiB payload, bounded region failure, atomic publication and callback release\n";
  } catch (const std::exception& failure) {
    std::cerr << failure.what() << '\n';
    return 1;
  }
}
