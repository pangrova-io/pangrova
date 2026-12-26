// Actual shared pool-retention, output transfer, bounded range planning and
// task byte-accounting component; no Folly/Velox/provider dependencies.
#include "engine/resource/ExactRangePlan.h"
#include "engine/resource/RetainedPoolBuffer.h"
#include "engine/resource/TaskObjectReadBudget.h"
#include "engine/resource/TaskPayloadReadRanges.h"
#include "engine/resource/TaskVectorReadRanges.h"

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
#include <string_view>
#include <thread>
#include <unordered_map>
#include <vector>

#include <sys/stat.h>
#include <sys/uio.h>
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

struct BorrowedRange {
  BorrowedRange(char* data, size_t size) : data_(data), size_(size) {}
  char* data() const noexcept { return data_; }
  size_t size() const noexcept { return size_; }
  char* data_;
  size_t size_;
};

uint64_t actualVectorRead(int descriptor, uint64_t offset, const std::vector<BorrowedRange>& ranges) {
  std::array<char, 64 * 1024> skipped{};
  std::vector<iovec> vectors;
  uint64_t span = 0;
  for (const auto& range : ranges) {
    span += range.size();
    if (range.data()) {
      vectors.push_back({range.data(), range.size()});
    } else {
      for (size_t remaining = range.size(); remaining != 0;) {
        const auto count = std::min(skipped.size(), remaining);
        vectors.push_back({skipped.data(), count});
        remaining -= count;
      }
    }
  }
  require(span <= kExactReadRangeBytes, "Actual vector transfer exceeded its bounded span");
  ssize_t observed;
  do {
    observed = ::preadv(descriptor, vectors.data(), static_cast<int>(vectors.size()), offset);
  } while (observed < 0 && errno == EINTR);
  require(observed >= 0, "Actual local preadv failed");
  return static_cast<uint64_t>(observed);
}

void actualBorrowedVector(int descriptor, uint64_t start, size_t bytes) {
  constexpr size_t mib = 1024 * 1024;
  constexpr size_t prefix = 6 * mib;
  constexpr size_t gap = 3 * mib;
  std::vector<char> first(prefix), second(bytes - prefix - gap);
  const std::vector<BorrowedRange> ranges{{first.data(), first.size()}, {nullptr, gap},
      {second.data(), second.size()}};
  auto budget = std::make_shared<TaskObjectReadBudget>(bytes);
  unsigned calls = 0;
  {
    auto operation = budget->begin(bytes);
    const auto count = readBoundedTaskVector(start, ranges, operation,
        [&](uint64_t offset, const std::vector<BorrowedRange>& window) {
          require(offset == start + calls * kExactReadRangeBytes && budget->activeReads() == 1,
              "Actual vector lost its logical position or owner");
          ++calls;
          return actualVectorRead(descriptor, offset, window);
        }, [&] { require(budget->activeReads() == 1, "Vector owner was released before completion"); });
    require(count == bytes, "Actual borrowed vector span differs");
  }
  for (size_t i = 0; i < first.size(); ++i) {
    require(first[i] == static_cast<char>((start + i) % 251), "Actual vector first destination differs");
  }
  for (size_t i = 0; i < second.size(); ++i) {
    require(second[i] == static_cast<char>((start + prefix + gap + i) % 251),
        "Actual vector second destination lost skipped range");
  }
  const auto counters = budget->snapshot();
  require(calls == 3 && counters.requested_bytes == bytes && counters.returned_bytes == bytes
      && counters.payload_calls == 3 && counters.failed_calls == 0 && budget->activeReads() == 0,
      "Actual vector joined request/return accounting differs");
  // Ordinary EOF is part of the original borrowed-vector API. Preserve the
  // first short physical result and do not open the next bounded window.
  auto eofBudget = std::make_shared<TaskObjectReadBudget>(bytes);
  calls = 0;
  {
    auto operation = eofBudget->begin(bytes);
    const auto count = readBoundedTaskVector(start + bytes - 1, ranges, operation,
        [&](uint64_t offset, const std::vector<BorrowedRange>& window) {
          ++calls;
          return actualVectorRead(descriptor, offset, window);
        }, [] {});
    require(count == 1, "Actual short EOF vector result differs");
  }
  require(calls == 1 && eofBudget->requestedBytes() == bytes && eofBudget->completedReturnedBytes() == 1
      && eofBudget->snapshot().payload_calls == 1 && eofBudget->activeReads() == 0,
      "Short ordinary vector read started a later window or lost original accounting");
  std::cout << "PASS real POSIX preadv 19 MiB + 137 logical vector, 3 MiB skipped, "
               "3 bounded joined calls, correct borrower positions and ordinary EOF" << '\n';
}

void actualExactBorrowedVector(int descriptor, uint64_t start) {
  constexpr size_t smallCount = 2050;
  constexpr size_t smallBytes = 64;
  constexpr size_t gap = 3 * 1024 * 1024;
  constexpr size_t largeBytes = 9 * 1024 * 1024 + 137;
  constexpr size_t tailCount = 1025;
  std::vector<char> small(smallCount * smallBytes), large(largeBytes), tail(tailCount);
  std::vector<BorrowedRange> ranges;
  for (size_t i = 0; i < smallCount; ++i) {
    ranges.emplace_back(small.data() + i * smallBytes, smallBytes);
    if (i % 127 == 0) ranges.emplace_back(nullptr, 0);
  }
  ranges.emplace_back(nullptr, gap);
  ranges.emplace_back(nullptr, 0);
  ranges.emplace_back(large.data(), large.size());
  for (size_t i = 0; i < tailCount; ++i) ranges.emplace_back(tail.data() + i, 1);
  const uint64_t largeStart = start + small.size() + gap;
  const uint64_t tailStart = largeStart + large.size();
  constexpr auto window = kExactBorrowedScratchBytes;
  const std::array<std::pair<uint64_t, uint64_t>, 7> expected{{
      {start, window}, {start + window, window}, {start + 2 * window, 2 * smallBytes},
      {largeStart, kExactReadRangeBytes}, {largeStart + kExactReadRangeBytes, largeBytes - kExactReadRangeBytes},
      {tailStart, 1024}, {tailStart + 1024, 1}}};
  const uint64_t payload = small.size() + large.size() + tail.size();
  auto budget = std::make_shared<TaskObjectReadBudget>(payload);
  auto memory = std::make_shared<PoolEvidence>();
  auto pool = std::make_shared<CountingPool>(memory, window);
  size_t calls = 0;
  {
    auto operation = budget->begin(payload);
    readBoundedExactBorrowedVector(start, ranges,
        [&](uint64_t offset, uint64_t count, char* destination) {
          require(calls < expected.size() && expected[calls].first == offset
              && expected[calls].second == count && budget->activeReads() == 1,
              "Exact vector fetched a gap or lost original byte window");
          if (offset >= largeStart && offset < tailStart) {
            require(destination == large.data() + (offset - largeStart) && memory->live == 0,
                "Large exact vector destination was copied through scratch");
          }
          operation.startCall();
          const auto observed = readLocal(descriptor, destination, count, offset);
          require(observed == static_cast<ssize_t>(count), "Actual local exact vector range was short");
          operation.completeCall(count);
          ++calls;
        }, [&](uint64_t count) {
          return std::make_unique<Payload>(pool, count);
        }, [&] { require(budget->activeReads() == 1, "Exact vector lost its joined task owner"); });
  }
  const auto requireBytes = [](const std::vector<char>& bytes, uint64_t offset) {
    for (size_t i = 0; i < bytes.size(); ++i) {
      require(bytes[i] == static_cast<char>((offset + i) % 251), "Exact borrowed vector bytes differ");
    }
  };
  requireBytes(small, start);
  requireBytes(large, largeStart);
  requireBytes(tail, tailStart);
  const auto stats = budget->snapshot();
  require(calls == expected.size() && stats.requested_bytes == payload && stats.returned_bytes == payload
      && stats.payload_calls == calls && stats.failed_calls == 0 && budget->activeReads() == 0,
      "Exact vector changed original byte reservation or joined call accounting");
  require(memory->live == 0 && memory->peak == window && memory->allocations == 4
      && memory->frees == memory->allocations, "Exact vector scratch was not bounded by the original task pool");
  std::cout << "PASS exact borrowed contiguous local ranges: 3077 separate requests -> "
            << calls << " joined calls, skips never read, " << payload << " exact bytes and "
            << memory->peak << " maximum charged scratch bytes\n";

  // Ordinary constrained task pool: optional scratch must not make existing
  // borrowed reads depend on extra capacity or repeat any provider request.
  auto tightMemory = std::make_shared<PoolEvidence>();
  auto tightPool = std::make_shared<CountingPool>(tightMemory, 0);
  auto tightBudget = std::make_shared<TaskObjectReadBudget>(smallBytes * 2);
  std::array<char, smallBytes> left{}, right{};
  const std::vector<BorrowedRange> tightRanges{{left.data(), left.size()}, {right.data(), right.size()}};
  calls = 0;
  {
    auto operation = tightBudget->begin(smallBytes * 2);
    readBoundedExactBorrowedVector(start, tightRanges,
        [&](uint64_t offset, uint64_t count, char* destination) {
          require(offset == start + calls * smallBytes && count == smallBytes,
              "Constrained exact vector lost its direct-read position");
          operation.startCall();
          const auto received = readLocal(descriptor, destination, count, offset);
          require(received == static_cast<ssize_t>(count), "Constrained actual local read was short");
          operation.completeCall(count);
          ++calls;
        }, [&](uint64_t count) -> std::unique_ptr<Payload> {
          try { return std::make_unique<Payload>(tightPool, count); }
          catch (const std::bad_alloc&) { return {}; }
        }, [&] { require(tightBudget->activeReads() == 1, "Constrained exact vector lost owner"); });
  }
  require(calls == 2 && tightMemory->live == 0 && tightMemory->allocations == 0
      && tightBudget->snapshot().payload_calls == 2 && tightBudget->completedReturnedBytes() == smallBytes * 2
      && std::equal(left.begin(), left.end(), small.begin())
      && std::equal(right.begin(), right.end(), small.begin() + smallBytes),
      "Optional scratch exhausted changed ordinary direct exact read");
  std::cout << "PASS zero-headroom optional scratch preserves direct joined exact reads\n";
}

void actualBorrowedPayload() {
  constexpr uint64_t start = 13;
  constexpr size_t bytes = 2 * kExactReadRangeBytes + 3 * 1024 * 1024 + 137;
  const auto close = [](std::FILE* file) { (void)std::fclose(file); };
  std::unique_ptr<std::FILE, decltype(close)> file(std::tmpfile(), close);
  require(static_cast<bool>(file), "Cannot create actual Native large-read fixture");
  const auto dataAt = [](uint64_t position) { return static_cast<char>(position % 251); };
  std::array<char, 64 * 1024> scratch{};
  for (uint64_t offset = 0; offset < start + bytes;) {
    const auto count = std::min<uint64_t>(scratch.size(), start + bytes - offset);
    for (uint64_t i = 0; i < count; ++i) scratch[i] = dataAt(offset + i);
    require(std::fwrite(scratch.data(), 1, count, file.get()) == count, "Cannot write large-read fixture");
    offset += count;
  }
  require(std::fflush(file.get()) == 0, "Cannot flush large-read fixture");
  const auto descriptor = ::fileno(file.get());
  require(descriptor >= 0, "Cannot obtain large-read source descriptor");
  // The same component used by production borrowed pread and task-owned
  // regions writes directly into the caller's existing contiguous allocation.
  std::vector<char> destination(bytes);
  auto budget = std::make_shared<TaskObjectReadBudget>(bytes);
  unsigned calls = 0;
  {
    auto operation = budget->begin(bytes);
    readBoundedTaskPayload(start, destination, operation,
        [&](uint64_t offset, std::span<char> window) -> std::string_view {
          require(offset == start + calls * kExactReadRangeBytes
              && window.data() == destination.data() + (offset - start)
              && window.size() <= kExactReadRangeBytes
              && budget->activeReads() == 1,
              "Large borrowed read lost destination offset or original ownership");
          const auto received = readLocal(descriptor, window.data(), window.size(), offset);
          require(received == static_cast<ssize_t>(window.size()), "Actual large local read ended early");
          ++calls;
          return {window.data(), window.size()};
        }, [&] { require(budget->activeReads() == 1, "Large read lost ownership"); });
  }
  for (size_t i = 0; i < destination.size(); ++i) {
    require(destination[i] == dataAt(start + i), "Actual large borrowed payload differs");
  }
  const auto stats = budget->snapshot();
  require(calls == 3 && stats.payload_calls == 3 && stats.requested_bytes == bytes
      && stats.returned_bytes == bytes && stats.failed_calls == 0 && budget->activeReads() == 0,
      "Actual large Native borrowed-read accounting differs");
  // Some actual ReadFile implementations supply a separate borrowed view.
  // Copy that observed view into the requested caller span, without a second
  // whole-payload allocation or a second provider request.
  auto alternateBudget = std::make_shared<TaskObjectReadBudget>(scratch.size());
  {
    auto operation = alternateBudget->begin(scratch.size());
    readBoundedTaskPayload(start, std::span<char>(destination.data(), scratch.size()), operation,
        [&](uint64_t offset, std::span<char> window) -> std::string_view {
          const auto received = readLocal(descriptor, scratch.data(), window.size(), offset);
          require(received == static_cast<ssize_t>(window.size()), "Actual alternate local view read ended early");
          return {scratch.data(), window.size()};
        }, [] {});
  }
  require(std::equal(scratch.begin(), scratch.end(), destination.begin())
      && alternateBudget->completedReturnedBytes() == scratch.size()
      && alternateBudget->snapshot().payload_calls == 1,
      "Actual alternate backend result view did not complete caller destination");
  std::cout << "PASS actual borrowed 19 MiB + 137 file read: 3 joined <=8 MiB ranges, "
               "one caller payload, exact accounting and alternate view" << '\n';
  actualBorrowedVector(descriptor, start, bytes);
  actualExactBorrowedVector(descriptor, start);
}

void completeRegionPreflight() {
  const auto close = [](std::FILE* file) { (void)std::fclose(file); };
  std::unique_ptr<std::FILE, decltype(close)> file(std::tmpfile(), close);
  require(static_cast<bool>(file), "Cannot create actual local region fixture");
  const std::string_view original = "0123456789abcdefghijklmnopqrstuvwxyz";
  require(std::fwrite(original.data(), 1, original.size(), file.get()) == original.size()
      && std::fflush(file.get()) == 0, "Cannot prepare actual local regions");
  const auto descriptor = ::fileno(file.get());
  require(descriptor >= 0, "Cannot obtain local region file");
  struct Region {
    uint64_t offset;
    uint64_t length;
  };
  // Check the production descriptor bound independently of the scatter
  // helper, which would otherwise re-split an oversized staging window.
  std::vector<Region> windows;
  for (uint64_t i = 0; i <= kMaximumWindowRanges; ++i) windows.push_back({i, 1});
  windows.push_back({kMaximumWindowRanges + 1, kExactBorrowedScratchBytes - 1});
  windows.push_back({kMaximumWindowRanges + kExactBorrowedScratchBytes, 1});
  require(adjacentExactRegionEnd(windows, 0) == kMaximumWindowRanges &&
      adjacentExactRegionEnd(windows, kMaximumWindowRanges) == kMaximumWindowRanges + 2 &&
      adjacentExactRegionEnd(windows, kMaximumWindowRanges + 2) == windows.size(),
      "Owned exact window exceeded its descriptor or scratch limit");
  const std::array<Region, 2> invalid{{{0, 4}, {100, 4}}};
  const std::array<Region, 2> originallyValid{{{0, 4}, {24, 4}}};
  const auto read = [&](const std::array<Region, 2>& regions,
                        const std::shared_ptr<TaskObjectReadBudget>& budget, bool preflight) {
    uint64_t payload = 0;
    for (const auto& region : regions) {
      if (preflight) requireExactReadRange(original.size(), region.offset, region.length);
      else (void)exactReadAdd(region.offset, region.length);
      payload = exactReadAdd(payload, region.length);
    }
    auto reservation = budget->begin(payload);
    std::array<std::array<char, 4>, 2> joined{};
    for (size_t i = 0; i < regions.size(); ++i) {
      reservation.startCall();
      const auto received = readLocal(descriptor, joined[i].data(), regions[i].length, regions[i].offset);
      if (received < 0) throw std::runtime_error("Actual local region read failed");
      reservation.completeCall(static_cast<uint64_t>(received));
      if (static_cast<uint64_t>(received) != regions[i].length) {
        throw std::runtime_error("Actual local region read was incomplete");
      }
    }
    return joined;
  };

  auto former = std::make_shared<TaskObjectReadBudget>(8);
  bool refused = false;
  try { (void)read(invalid, former, false); } catch (const std::runtime_error&) { refused = true; }
  const auto prefix = former->snapshot();
  require(refused && prefix.requested_bytes == 8 && prefix.returned_bytes == 4
      && prefix.payload_calls == 2 && former->activeReads() == 0,
      "Former actual local invalid-later case does not observe its first range");

  auto invalidBudget = std::make_shared<TaskObjectReadBudget>(8);
  refused = false;
  try { (void)read(invalid, invalidBudget, true); } catch (const std::invalid_argument&) { refused = true; }
  const auto denied = invalidBudget->snapshot();
  require(refused && denied.requested_bytes == 0 && denied.returned_bytes == 0
      && denied.payload_calls == 0 && denied.failed_calls == 0 && invalidBudget->activeReads() == 0,
      "Invalid original region admitted or read payload before complete preflight");

  auto validBudget = std::make_shared<TaskObjectReadBudget>(8);
  const auto complete = read(originallyValid, validBudget, true);
  require(std::string_view(complete[0].data(), complete[0].size()) == "0123"
      && std::string_view(complete[1].data(), complete[1].size()) == "opqr"
      && validBudget->requestedBytes() == 8 && validBudget->completedReturnedBytes() == 8
      && validBudget->snapshot().payload_calls == 2, "Valid disjoint original regions differ");
  requireExactReadRange(original.size(), original.size(), 0);
  requireExactReadRange(original.size(), original.size() - 4, 4);
  bool outsideZero = false;
  try { requireExactReadRange(original.size(), original.size() + 1, 0); }
  catch (const std::invalid_argument&) { outsideZero = true; }
  require(outsideZero, "Zero-length original range escaped the admitted file extent");

  // Same admitted original length, but a real local file truncates after
  // opening. This is a backend outcome, not invalid input geometry.
  require(::ftruncate(descriptor, 4) == 0, "Cannot truncate the isolated local fixture");
  auto changed = std::make_shared<TaskObjectReadBudget>(8);
  refused = false;
  try { (void)read(originallyValid, changed, true); } catch (const std::runtime_error&) { refused = true; }
  const auto actual = changed->snapshot();
  require(refused && actual.requested_bytes == 8 && actual.returned_bytes == 4
      && actual.payload_calls == 2 && actual.failed_calls == 0 && changed->activeReads() == 0,
      "Real later short response lost the earlier joined region or original grant");
  std::cout << "PASS original owning-region preflight: invalid later formerly returned4/requested8, "
               "now returned0/requested0; valid-bound truncated backend still returns first4\n";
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

int main(int argc, char** argv) {
  if (argc != 1 && (argc != 2 || (std::string_view(argv[1]) != "region-preflight"
      && std::string_view(argv[1]) != "bounded-payload"))) return 2;
  try {
    if (argc == 2 && std::string_view(argv[1]) == "bounded-payload") {
      actualBorrowedPayload();
      return 0;
    }
    completeRegionPreflight();
    if (argc == 2) return 0;
    actualBorrowedPayload();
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
