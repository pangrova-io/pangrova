// Ordinary cancellation/rotation and byte-accounting regression for the
// production shared task and credential read owners; no provider SDK.
#include "engine/resource/storage/lease/StorageReadLease.h"

#include <future>
#include <iostream>
#include <thread>

using namespace pangrova::resource;
using Clock = StorageReadLease::Clock;
using namespace std::chrono_literals;

namespace {
void require(bool condition, const char* reason) {
  if (!condition) throw std::runtime_error(reason);
}

template <typename Call>
bool taskCancelled(Call&& call) {
  try {
    call();
    return false;
  } catch (const ObjectReadRejected& failure) {
    return failure.reason() == ObjectReadRejected::Reason::CANCELLED;
  }
}

template <typename Call>
RangeStatus rangeResult(Call&& call) {
  try {
    call();
    return RangeStatus::OK;
  } catch (const ScopedRangeReadError& failure) {
    return failure.status();
  }
}

template <typename Call>
bool logicRejected(Call&& call) {
  try {
    call();
    return false;
  } catch (const std::logic_error&) {
    return true;
  }
}

void expectAccounting(const std::shared_ptr<TaskObjectReadBudget>& budget,
    uint64_t requested, uint64_t returned, uint64_t calls, uint64_t failed = 0) {
  const auto counts = budget->snapshot();
  require(budget->activeReads() == 0 && counts.requested_bytes == requested &&
      counts.returned_bytes == returned && counts.payload_calls == calls &&
      counts.failed_calls == failed && counts.metadata_calls == 0,
      "Read owner lost or invented actual backend evidence");
}

void stopBetweenOrdinaryRanges() {
  auto budget = std::make_shared<TaskObjectReadBudget>(8);
  {
    auto attempt = budget->begin(8);
    attempt.startCall();
    attempt.completeCall(4);
    budget->requestCancel();
    require(taskCancelled([&] { attempt.startCall(); }),
        "Already admitted task began another range after stop");
  }
  expectAccounting(budget, 8, 4, 1);
  budget->stopAndDrain();
}

void ordinarySerialCallsAndFailure() {
  auto budget = std::make_shared<TaskObjectReadBudget>(8);
  {
    auto attempt = budget->begin(8);
    attempt.startCall();
    require(logicRejected([&] { attempt.startCall(); }),
        "One task attempt opened overlapping backend calls");
    attempt.completeCall(4);
    attempt.startCall();
    // Ordinary second call returns no acknowledgment and unwinds its owner.
  }
  expectAccounting(budget, 8, 4, 2, 1);

  auto exactBudget = std::make_shared<TaskObjectReadBudget>(8);
  const auto until = Clock::now() + 10s;
  auto lease = std::make_shared<StorageReadLease>(exactBudget, until, 1, 8);
  {
    auto exact = lease->admit(8, until);
    require(exact.status() == RangeStatus::OK, "Exact range was not admitted");
    exact.startCall();
    exact.completeCall(8);
    require(logicRejected([&] { exact.startCall(); }),
        "One exact range reserved two backend calls");
  }
  expectAccounting(exactBudget, 8, 8, 1);
}

void expiredWhileAdmitted() {
  auto budget = std::make_shared<TaskObjectReadBudget>(4);
  const auto until = Clock::now() + 200ms;
  auto lease = std::make_shared<StorageReadLease>(budget, until, 1, 4);
  {
    auto waiting = lease->admit(4, until);
    require(waiting.status() == RangeStatus::OK, "Ordinary exact reservation was not admitted");
    std::this_thread::sleep_until(until);
    require(rangeResult([&] { waiting.startCall(); }) == RangeStatus::DEADLINE,
        "Expired admitted range entered provider");
  }
  expectAccounting(budget, 4, 0, 0);
}

void jointDrain(bool wholeTask) {
  auto budget = std::make_shared<TaskObjectReadBudget>(8);
  const auto until = Clock::now() + 10s;
  auto lease = std::make_shared<StorageReadLease>(budget, until, 2, 8);
  auto replacement = std::make_shared<StorageReadLease>(budget, until, 1, 8);
  std::future<void> drain;
  bool stopped = false;
  bool early = false;
  RangeStatus rejected = RangeStatus::OK;
  RangeStatus rotated = RangeStatus::BUSY;
  {
    auto current = lease->admit(4, until);
    auto waiting = lease->admit(4, until);
    require(current.status() == RangeStatus::OK && waiting.status() == RangeStatus::OK,
        "Two ordinary ranges did not share their credential grant");
    current.startCall();
    drain = std::async(std::launch::async, [&] {
      if (wholeTask) budget->stopAndDrain();
      else lease->revokeAndDrain();
    });
    const auto limit = Clock::now() + 2s;
    while (waiting.status() != RangeStatus::REVOKED && Clock::now() < limit) {
      std::this_thread::yield();
    }
    stopped = waiting.status() == RangeStatus::REVOKED;
    early = drain.wait_for(0ms) == std::future_status::ready;
    rejected = rangeResult([&] { waiting.startCall(); });
    // A started operation may finish and report its actual backend bytes.
    current.completeCall(4);
    rotated = replacement->admit(0, until).status();
  }
  drain.get();
  require(stopped && !early && rejected == RangeStatus::REVOKED,
      "Task/credential drain allowed a subsequent unstarted provider call");
  require(rotated == (wholeTask ? RangeStatus::REVOKED : RangeStatus::OK),
      "Credential rotation and whole-task cancellation were conflated");
  expectAccounting(budget, 8, 4, 1);
}
// A local provider-contract fixture only, not a cloud SDK qualification. The
// observed timestamp/ETag originate in the callback, not in the requested
// authority or lease. Its range method is deliberately unavailable.
class LocalMetadataReader final : public ScopedObjectVersionReader {
 public:
  using Observe = std::function<ObservedObjectStat(const ScopedRangeReadContext&)>;
  explicit LocalMetadataReader(Observe observe) : observe_(std::move(observe)) {}
  void readRange(uint64_t, uint64_t, char*, const ScopedRangeReadContext&) const override {
    throw ScopedRangeReadError(RangeStatus::UNSUPPORTED);
  }
  ObservedObjectStat statExact(const ScopedRangeReadContext& context) const override {
    return observe_(context);
  }

 private:
  const Observe observe_;
};

class LocalRangeOnlyReader final : public ScopedObjectVersionReader {
 public:
  void readRange(uint64_t, uint64_t, char*, const ScopedRangeReadContext&) const override {
    throw ScopedRangeReadError(RangeStatus::UNSUPPORTED);
  }
};

uint64_t taskDeadlineEpoch() {
  const auto epoch = std::chrono::ceil<std::chrono::milliseconds>(
      std::chrono::system_clock::now().time_since_epoch()).count();
  require(epoch >= 0, "Test requires a valid wall clock");
  return static_cast<uint64_t>(epoch) + 10000;
}

const auto kObservedTime = std::chrono::sys_seconds{} + 1700000000s;
const uint64_t kObservedSize = 100ULL * 1024 * 1024 * 1024;

ObservedObjectStat localObserved(const ScopedRangeReadContext& context) {
  require(context.beforeCall && !context.stopped(), "Metadata fixture lacks an active joined owner");
  context.beforeCall();
  return ObservedObjectStat("retained-version", kObservedSize, kObservedTime, "original-etag");
}

void requireMetadataAccounting(const std::shared_ptr<TaskObjectReadBudget>& budget,
    uint64_t metadataCalls, uint64_t failedCalls, uint64_t payload = 0, uint64_t payloadCalls = 0) {
  const auto counts = budget->snapshot();
  require(budget->activeReads() == 0 && counts.metadata_calls == metadataCalls
      && counts.failed_calls == failedCalls && counts.requested_bytes == payload
      && counts.returned_bytes == payload && counts.payload_calls == payloadCalls,
      "Metadata owner charged payload or lost actual joined call evidence");
}

void metadataStatOwnsActualObservation() {
  auto budget = std::make_shared<TaskObjectReadBudget>(4);
  const auto until = Clock::now() + 10s;
  const auto epoch = taskDeadlineEpoch();
  auto lease = std::make_shared<StorageReadLease>(budget, until, 1, 4);
  LocalMetadataReader reader(localObserved);
  require(logicRejected([&] {
    (void)lease->statExact(reader, "retained-version", kObservedSize, epoch, until);
  }), "Metadata created an unissued task deadline");
  requireMetadataAccounting(budget, 0, 0);
  require(lease->exactReadDeadline(epoch) != nullptr, "Original read admission lost its deadline");
  // Even when the payload budget is fully consumed, metadata consumes no
  // payload. The original object size may exceed the entire byte grant.
  {
    auto payload = lease->admit(4, until);
    payload.startCall();
    payload.completeCall(4);
  }
  const auto observed = lease->statExact(reader, "retained-version", kObservedSize, epoch, until);
  require(observed.version == "retained-version" && observed.size == kObservedSize
      && observed.lastModified == kObservedTime && observed.etag == "original-etag",
      "Exact stat discarded actual provider metadata");
  requireMetadataAccounting(budget, 1, 0, 4, 1);

  LocalMetadataReader empty([](const ScopedRangeReadContext& context) {
    context.beforeCall();
    return ObservedObjectStat("empty-version", 0, kObservedTime, std::nullopt);
  });
  const auto zero = lease->statExact(empty, "empty-version", 0, epoch, until);
  require(zero.size == 0 && !zero.etag && zero.lastModified == kObservedTime,
      "Empty object metadata was confused with an empty range or default ETag");
  requireMetadataAccounting(budget, 2, 0, 4, 1);

  // Unqualified providers explicitly refuse before any backend call. The
  // ordinary owner does not create metadata from the issued receipt.
  LocalRangeOnlyReader unsupported;
  require(rangeResult([&] { (void)lease->statExact(unsupported, "retained-version", kObservedSize, epoch, until); })
      == RangeStatus::UNSUPPORTED, "An unqualified provider fabricated stat support");
  requireMetadataAccounting(budget, 2, 0, 4, 1);

  // This ordinary metadata mismatch cannot substitute a selected version or
  // size with a provider response of the same key at another revision.
  require(rangeResult([&] { (void)lease->statExact(reader, "other-version", kObservedSize, epoch, until); })
      == RangeStatus::RESPONSE, "Stat accepted a different observed provider version");
  require(rangeResult([&] { (void)lease->statExact(reader, "retained-version", kObservedSize + 1, epoch, until); })
      == RangeStatus::RESPONSE, "Stat accepted a different observed object size");
  requireMetadataAccounting(budget, 4, 2, 4, 1);

  LocalMetadataReader unjoined([](const ScopedRangeReadContext&) {
    return ObservedObjectStat("retained-version", kObservedSize, kObservedTime, std::nullopt);
  });
  require(rangeResult([&] { (void)lease->statExact(unjoined, "retained-version", kObservedSize, epoch, until); })
      == RangeStatus::RESPONSE, "Metadata without a joined backend start became a positive observation");
  requireMetadataAccounting(budget, 4, 2, 4, 1);

  require(logicRejected([&] {
    (void)lease->statExact(reader, "retained-version", kObservedSize, epoch + 1, until);
  }), "Metadata re-admitted the same task with another deadline epoch");
  require(rangeResult([&] {
    (void)lease->statExact(reader, "retained-version", kObservedSize, epoch, Clock::now() - 1ms);
  }) == RangeStatus::DEADLINE, "Expired metadata observation entered the provider");
  requireMetadataAccounting(budget, 4, 2, 4, 1);

  // A signing/local-preparation step may use the whole remaining time.
  // Its late call-start fence must still refuse before backend I/O.
  LocalMetadataReader late([](const ScopedRangeReadContext& context) {
    std::this_thread::sleep_until(context.deadline);
    context.beforeCall();
    return ObservedObjectStat("retained-version", kObservedSize, kObservedTime, std::nullopt);
  });
  require(rangeResult([&] {
    (void)lease->statExact(late, "retained-version", kObservedSize, epoch, Clock::now() + 100ms);
  }) == RangeStatus::DEADLINE, "Expired metadata preparation began a backend call");
  requireMetadataAccounting(budget, 4, 2, 4, 1);
}

void metadataJointDrain(bool wholeTask) {
  auto budget = std::make_shared<TaskObjectReadBudget>(4);
  const auto epoch = taskDeadlineEpoch();
  const auto until = Clock::now() + 10s;
  auto lease = std::make_shared<StorageReadLease>(budget, until, 1, 4);
  auto replacement = std::make_shared<StorageReadLease>(budget, until, 1, 4);
  const auto originalDeadline = lease->exactReadDeadline(epoch);
  require(originalDeadline != nullptr, "Original metadata task deadline was not admitted");
  std::promise<void> entered, release;
  auto enteredFuture = entered.get_future();
  auto released = release.get_future();
  LocalMetadataReader waiting([&](const ScopedRangeReadContext& context) {
    context.beforeCall();
    entered.set_value();
    released.get();
    return ObservedObjectStat("retained-version", kObservedSize, kObservedTime, std::nullopt);
  });
  auto observation = std::async(std::launch::async, [&] {
    return rangeResult([&] { (void)lease->statExact(waiting, "retained-version", kObservedSize, epoch, until); });
  });
  if (enteredFuture.wait_for(2s) != std::future_status::ready) {
    release.set_value();
    observation.wait();
    throw std::runtime_error("Metadata fixture did not enter its admitted call");
  }
  LocalMetadataReader reader(localObserved);
  const auto busy = rangeResult([&] {
    (void)lease->statExact(reader, "retained-version", kObservedSize, epoch, until);
  });
  const auto payloadBusy = lease->admit(1, until).status();
  auto drain = std::async(std::launch::async, [&] {
    if (wholeTask) budget->stopAndDrain();
    else lease->revokeAndDrain();
  });
  const auto bound = Clock::now() + 2s;
  while (lease->admit(0, until).status() != RangeStatus::REVOKED && Clock::now() < bound) {
    std::this_thread::yield();
  }
  const auto revoked = lease->admit(0, until).status();
  const auto early = drain.wait_for(0ms) == std::future_status::ready;
  release.set_value();
  const auto result = observation.get();
  drain.get();
  require(busy == RangeStatus::BUSY && payloadBusy == RangeStatus::BUSY
      && revoked == RangeStatus::REVOKED && !early && result == RangeStatus::REVOKED,
      "Metadata did not share the range concurrency limit or joined drain");
  // The late, joined positive provider observation was counted, but never
  // returned to a stopped owner. Credential rotation does not reset task
  // ownership or the exact anchored deadline.
  requireMetadataAccounting(budget, 1, 0);
  const auto rotated = rangeResult([&] {
    (void)replacement->statExact(reader, "retained-version", kObservedSize, epoch, until);
  });
  require(rotated == (wholeTask ? RangeStatus::REVOKED : RangeStatus::OK)
      && budget->requireExactReadDeadline(epoch) == originalDeadline,
      "Metadata credential rotation changed the task's read ownership");
  requireMetadataAccounting(budget, wholeTask ? 1 : 2, 0);
}
}  // namespace

int main() {
  try {
    stopBetweenOrdinaryRanges();
    ordinarySerialCallsAndFailure();
    expiredWhileAdmitted();
    jointDrain(false);
    jointDrain(true);
    metadataStatOwnsActualObservation();
    metadataJointDrain(false);
    metadataJointDrain(true);
    std::cout << "PASS serial task ranges, exact metadata observation, deadline, credential/task cancellation and joined byte accounting\n";
  } catch (const std::exception& failure) {
    std::cerr << failure.what() << '\n';
    return 1;
  }
}
