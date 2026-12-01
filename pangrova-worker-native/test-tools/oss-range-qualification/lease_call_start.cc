// Ordinary cancellation/rotation and byte-accounting regression for the
// production shared task and credential read owners; no provider SDK.
#include "engine/resource/StorageReadLease.h"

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
}  // namespace

int main() {
  try {
    stopBetweenOrdinaryRanges();
    ordinarySerialCallsAndFailure();
    expiredWhileAdmitted();
    jointDrain(false);
    jointDrain(true);
    std::cout << "PASS serial task ranges, one exact backend call, deadline, credential/task cancellation and joined byte accounting\n";
  } catch (const std::exception& failure) {
    std::cerr << failure.what() << '\n';
    return 1;
  }
}
