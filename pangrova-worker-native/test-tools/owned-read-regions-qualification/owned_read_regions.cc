// Actual shared pool-retention, output transfer, bounded range planning and
// task byte-accounting component; no Folly/Velox/provider dependencies.
#include "engine/resource/ExactRangePlan.h"
#include "engine/resource/RetainedPoolBuffer.h"
#include "engine/resource/TaskObjectReadBudget.h"

#include <algorithm>
#include <array>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <cstdio>
#include <cstring>
#include <ctime>
#include <iostream>
#include <optional>
#include <thread>
#include <unordered_map>
#include <vector>

#include <sys/stat.h>
#include <unistd.h>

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

using FixtureBytes = std::array<char, 4096>;

ssize_t readLocal(int descriptor, char* destination, size_t bytes, off_t offset) {
  ssize_t received;
  do { received = ::pread(descriptor, destination, bytes, offset); }
  while (received < 0 && errno == EINTR);
  return received;
}

void singleCallLifecycle(int descriptor, const FixtureBytes& expected) {
  {
    auto budget = std::make_shared<TaskObjectReadBudget>(expected.size());
    {
      auto metadata = budget->beginCall(0, TaskObjectReadBudget::Operation::METADATA);
      struct stat stat{};
      require(::fstat(descriptor, &stat) == 0 && stat.st_size == static_cast<off_t>(expected.size()),
          "Actual single-call file metadata differs");
      metadata.completeCall(0);
    }
    bool refused = false;
    try { (void)budget->beginCall(expected.size() + 1); }
    catch (const ObjectReadRejected& failure) {
      refused = failure.reason() == ObjectReadRejected::Reason::EXHAUSTED;
    }
    require(refused && budget->snapshot().requested_bytes == 0 && budget->activeReads() == 0,
        "Single-call reservation admitted more than its grant");
    {
      auto failed = budget->beginCall(expected.size());
      FixtureBytes output{};
      // An ordinary read at EOF returns no complete requested range.
      require(readLocal(descriptor, output.data(), output.size(), expected.size()) == 0,
          "Expected actual local EOF");
    }
    const auto stats = budget->snapshot();
    require(stats.requested_bytes == expected.size() && stats.returned_bytes == 0
        && stats.metadata_calls == 1 && stats.payload_calls == 1 && stats.failed_calls == 1
        && budget->activeReads() == 0, "Single-call metadata or failure evidence differs");
  }
  auto budget = std::make_shared<TaskObjectReadBudget>(expected.size());
  auto owner = std::make_optional(budget->beginCall(expected.size()));
  bool overlapRejected = false;
  try { owner->startCall(); } catch (const std::logic_error&) { overlapRejected = true; }
  FixtureBytes output{};
  const auto received = readLocal(descriptor, output.data(), output.size(), 0);
  require(received == static_cast<ssize_t>(output.size()) && output == expected,
      "Admitted actual local range differs");
  std::atomic_bool drained{false};
  std::thread drain([&] {
    budget->stopAndDrain();
    drained = true;
  });
  const auto until = std::chrono::steady_clock::now() + std::chrono::seconds(2);
  while (!budget->stopped() && std::chrono::steady_clock::now() < until) {
    std::this_thread::yield();
  }
  const bool entered = budget->stopped();
  if (!entered) budget->requestCancel();
  const bool held = !drained && budget->activeReads() == 1;
  bool revoked = false;
  try { (void)budget->beginCall(0); } catch (const ObjectReadRejected& failure) {
    revoked = failure.reason() == ObjectReadRejected::Reason::CANCELLED;
  }
  owner->completeCall(static_cast<uint64_t>(received));
  owner.reset();
  drain.join();
  const auto result = budget->snapshot();
  require(overlapRejected && entered && held && revoked && drained && budget->activeReads() == 0
      && result.requested_bytes == expected.size() && result.returned_bytes == expected.size()
      && result.payload_calls == 1 && result.failed_calls == 0,
      "Joined single-call result lost its exact cancellation, drain or ownership evidence");
  std::cout << "PASS real local single-call metadata, grant rejection, EOF failure, cancellation and drain\n";
}

struct ReadMeasurement {
  double wallMs;
  double cpuMs;
};

ReadMeasurement localReadMeasurement(int descriptor, const FixtureBytes& expected, unsigned threads,
    bool combined) {
  constexpr unsigned reads = 100000;
  const uint64_t calls = static_cast<uint64_t>(threads) * reads;
  const auto payload = calls * expected.size();
  auto budget = std::make_shared<TaskObjectReadBudget>(payload);
  std::atomic_uint ready{0};
  std::atomic_bool start{false};
  std::atomic_bool failed{false};
  std::vector<std::thread> workers;
  try {
    for (unsigned index = 0; index < threads; ++index) {
      workers.emplace_back([&] {
        FixtureBytes bytes{};
        ++ready;
        while (!start.load()) std::this_thread::yield();
        try {
          for (unsigned i = 0; i < reads; ++i) {
            auto attempt = combined ? budget->beginCall(bytes.size()) : budget->begin(bytes.size());
            if (!combined) attempt.startCall();
            const auto actual = readLocal(descriptor, bytes.data(), bytes.size(), 0);
            if (actual != static_cast<ssize_t>(bytes.size()) || bytes != expected) {
              failed = true;
              return;
            }
            attempt.completeCall(static_cast<uint64_t>(actual));
          }
        } catch (...) {
          failed = true;
        }
      });
    }
  } catch (...) {
    start = true;
    for (auto& worker : workers) worker.join();
    throw;
  }
  while (ready != threads) std::this_thread::yield();
  const auto began = std::chrono::steady_clock::now();
  const auto cpuBegan = std::clock();
  start = true;
  for (auto& worker : workers) worker.join();
  const auto elapsed = std::chrono::steady_clock::now() - began;
  const auto cpuEnded = std::clock();
  const auto counters = budget->snapshot();
  require(!failed && budget->activeReads() == 0 && counters.requested_bytes == payload
      && counters.returned_bytes == payload && counters.payload_calls == calls
      && counters.metadata_calls == 0 && counters.failed_calls == 0,
      "Local single-call comparison changed byte or call evidence");
  require(cpuBegan != static_cast<std::clock_t>(-1) && cpuEnded >= cpuBegan,
      "Cannot measure local process CPU time");
  return {std::chrono::duration<double, std::milli>(elapsed).count(),
      1000.0 * static_cast<double>(cpuEnded - cpuBegan) / CLOCKS_PER_SEC};
}

void actualSingleCallComparison() {
  const auto close = [](std::FILE* file) { (void)std::fclose(file); };
  std::unique_ptr<std::FILE, decltype(close)> file(std::tmpfile(), close);
  require(static_cast<bool>(file), "Cannot create ordinary local pread fixture");
  FixtureBytes expected{};
  for (size_t i = 0; i < expected.size(); ++i) expected[i] = static_cast<char>(i % 251);
  require(std::fwrite(expected.data(), 1, expected.size(), file.get()) == expected.size()
      && std::fflush(file.get()) == 0, "Cannot prepare ordinary local pread fixture");
  const int descriptor = ::fileno(file.get());
  require(descriptor >= 0, "Cannot open local pread fixture");
  singleCallLifecycle(descriptor, expected);
  for (unsigned threads : {1U, 4U}) {
    std::array<ReadMeasurement, 5> separate{}, combined{};
    for (size_t sample = 0; sample < separate.size(); ++sample) {
      if (sample % 2 == 0) {
        separate[sample] = localReadMeasurement(descriptor, expected, threads, false);
        combined[sample] = localReadMeasurement(descriptor, expected, threads, true);
      } else {
        combined[sample] = localReadMeasurement(descriptor, expected, threads, true);
        separate[sample] = localReadMeasurement(descriptor, expected, threads, false);
      }
      std::cout << "Local sample " << threads << " threads " << sample + 1
                << " separate wall/cpu ms=" << separate[sample].wallMs << '/' << separate[sample].cpuMs
                << " combined=" << combined[sample].wallMs << '/' << combined[sample].cpuMs << '\n';
    }
    const auto wallMs = [](const ReadMeasurement& a, const ReadMeasurement& b) { return a.wallMs < b.wallMs; };
    const auto cpuMs = [](const ReadMeasurement& a, const ReadMeasurement& b) { return a.cpuMs < b.cpuMs; };
    std::sort(separate.begin(), separate.end(), wallMs);
    std::sort(combined.begin(), combined.end(), wallMs);
    std::cout << "PASS " << threads << " concurrent local pread threads, " << threads * 100000
              << " calls per sample, exact " << threads * 409600000ULL << " bytes"
              << "; median wall separate=" << separate[2].wallMs << " ms, combined=" << combined[2].wallMs;
    std::sort(separate.begin(), separate.end(), cpuMs);
    std::sort(combined.begin(), combined.end(), cpuMs);
    std::cout << " ms; median process CPU separate=" << separate[2].cpuMs
              << " ms, combined=" << combined[2].cpuMs << " ms (local component only)\n";
  }
}
}  // namespace

int main() {
  try {
    retainedActualPayload();
    stagedFailureAndPublication();
    actualBoundedRangeAccounting();
    actualSingleCallComparison();
    std::cout << "PASS actual task-owned 8 MiB payload, bounded region failure, atomic publication and callback release\n";
  } catch (const std::exception& failure) {
    std::cerr << failure.what() << '\n';
    return 1;
  }
}
