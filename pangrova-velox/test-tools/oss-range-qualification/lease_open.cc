// Exercises the real shared lifetime owner without provider or format SDKs.
#include "engine/resource/storage/lease/StorageReadLease.h"
#include "engine/resource/storage/lease/ScopedTaskReadDeadline.h"

#include <future>
#include <iostream>
#include <thread>
#include <vector>

using namespace pangrova::resource;
using Clock = StorageReadLease::Clock;
using namespace std::chrono_literals;

namespace {
void require(bool condition, const char* reason) {
  if (!condition) throw std::runtime_error(reason);
}

class LocalReader final : public ScopedObjectVersionReader {
 public:
  explicit LocalReader(std::atomic_bool& destroyed) : destroyed_(destroyed) {}
  ~LocalReader() override { destroyed_ = true; }
  void readRange(uint64_t, uint64_t, char*, const ScopedRangeReadContext&) const override {
    throw std::logic_error("Local test reader must not perform I/O");
  }

 private:
  std::atomic_bool& destroyed_;
};

template <typename Call>
RangeStatus status(Call&& call) {
  try {
    call();
    return RangeStatus::OK;
  } catch (const ScopedRangeReadError& error) {
    return error.status();
  }
}

void requireIdle(const std::shared_ptr<TaskObjectReadBudget>& budget, uint64_t expected) {
  const auto counters = budget->snapshot();
  require(budget->activeReads() == 0 && counters.requested_bytes == expected
      && counters.metadata_calls == 0 && counters.payload_calls == (expected ? 1 : 0)
      && counters.failed_calls == 0 && counters.returned_bytes == expected,
      "Opening changed backend accounting or retained an active owner");
}

void taskDeadlineConversion() {
  const auto now = Clock::time_point{1234ms};
  require(!ScopedTaskReadDeadline::admit(0, 1000, now), "Missing task deadline accepted");
  require(!ScopedTaskReadDeadline::admit(1000, 1000, now), "Expired task deadline accepted");
  require(!ScopedTaskReadDeadline::admit(2000, -1, now), "Invalid wall clock accepted");
  auto shortTask = ScopedTaskReadDeadline::admit(1001, 1000, now);
  require(shortTask && shortTask->callDeadline(1000, now) == now + 1ms, "Earlier task deadline was lost");
  auto longTask = ScopedTaskReadDeadline::admit(61000, 1000, now);
  require(longTask && longTask->callDeadline(1000, now) == now + 60s, "Exact call maximum changed");
  auto distant = ScopedTaskReadDeadline::admit(UINT64_MAX, 1000, now);
  require(distant && distant->callDeadline(1000, now) == now + 60s, "Distant deadline exceeded call maximum");

  auto backward = ScopedTaskReadDeadline::admit(11000, 1000, now);
  require(backward && backward->callDeadline(500, now + 5s) == now + 10s,
      "Wall rollback extended the original task allowance");
  require(!backward->callDeadline(500, now + 10s), "Expired monotonic task reopened");

  auto narrowed = ScopedTaskReadDeadline::admit(11000, 1000, now);
  require(narrowed && narrowed->callDeadline(9000, now + 3s) == now + 5s,
      "Forward wall change failed to shorten the admitted task");
  require(narrowed->callDeadline(500, now + 4s) == now + 5s,
      "Later wall rollback restored previously retired time");
  require(!narrowed->callDeadline(500, now + 5s), "Shortened deadline reopened");

  auto expiredWall = ScopedTaskReadDeadline::admit(11000, 1000, now);
  require(expiredWall && !expiredWall->callDeadline(11000, now + 1s), "Wall expiry was not enforced");
  require(!expiredWall->callDeadline(500, now + 2s), "Wall expiry was not sticky");

  auto invalidClock = ScopedTaskReadDeadline::admit(11000, 1000, now);
  require(invalidClock && !invalidClock->callDeadline(-1, now + 1s), "Invalid clock extended admission");
  require(!invalidClock->callDeadline(1000, now + 2s), "Invalid clock reopened admission");

  auto moved = ScopedTaskReadDeadline::admit(11000, 1000, now);
  require(moved.has_value(), "Valid task admission missing");
  auto live = std::move(*moved);
  require(!moved->callDeadline(1000, now) && live.callDeadline(1000, now) == now + 10s,
      "Moved deadline duplicated its admission");

  auto extreme = ScopedTaskReadDeadline::admit(UINT64_MAX, 0, Clock::time_point::min());
  require(extreme && !extreme->callDeadline(0, Clock::time_point::max()), "Monotonic difference overflow");
  const auto nearEnd = Clock::time_point::max() - 1ms;
  auto nearOverflow = ScopedTaskReadDeadline::admit(UINT64_MAX, 0, nearEnd);
  require(nearOverflow && !nearOverflow->callDeadline(0, nearEnd), "Call deadline addition overflow");
}

void concurrentDeadlineNarrowing() {
  const auto now = Clock::time_point{1234ms};
  auto task = ScopedTaskReadDeadline::admit(11000, 1000, now);
  require(task.has_value(), "Missing admitted task");
  std::vector<std::future<void>> observations;
  for (const int64_t epoch : {3000, 5000, 7000, 9000}) {
    observations.emplace_back(std::async(std::launch::async, [&, epoch] {
      const auto observed = task->callDeadline(epoch, now + 1s);
      require(observed && *observed <= now + 9s, "Concurrent wall change extended deadline");
    }));
  }
  for (auto& observation : observations) observation.get();
  require(task->callDeadline(1000, now + 2s) == now + 3s, "Concurrent observations lost earliest cutoff");
  require(!task->callDeadline(1000, now + 3s), "Concurrent deadline reopened");
}

void sharedTaskDeadlineAcrossSplitsAndCredentialRotation() {
  auto budget = std::make_shared<TaskObjectReadBudget>(4);
  const auto epoch = std::chrono::ceil<std::chrono::milliseconds>(
      std::chrono::system_clock::now().time_since_epoch()).count();
  const auto deadlineEpochMs = static_cast<uint64_t>(epoch) + 10000;
  std::vector<std::future<std::shared_ptr<const ScopedTaskReadDeadline>>> openings;
  for (unsigned split = 0; split < 8; ++split) {
    openings.emplace_back(std::async(std::launch::async, [&, deadlineEpochMs] {
      return budget->exactReadDeadline(deadlineEpochMs);
    }));
  }
  auto admitted = openings.front().get();
  require(admitted && admitted->callDeadline(), "Task read owner lost its original deadline");
  for (size_t index = 1; index < openings.size(); ++index) {
    require(openings[index].get() == admitted, "Concurrent split initialized a second task deadline");
  }
  const auto grant = Clock::now() + 10s;
  auto first = std::make_shared<StorageReadLease>(budget, grant, 1, 4);
  auto rotated = std::make_shared<StorageReadLease>(budget, grant, 1, 4);
  require(first->exactReadDeadline(deadlineEpochMs) == admitted, "Reader did not use task deadline owner");
  first->revokeAndDrain();
  require(rotated->exactReadDeadline(deadlineEpochMs) == admitted, "Credential rotation recreated task deadline");
  bool changed = false;
  try {
    (void)rotated->exactReadDeadline(deadlineEpochMs + 1);
  } catch (const std::invalid_argument&) {
    changed = true;
  }
  require(changed, "Another split changed the original task epoch");
  require(!admitted->callDeadline(static_cast<int64_t>(deadlineEpochMs), Clock::now()),
      "Forward wall expiry did not close the shared task");
  require(!rotated->exactReadDeadline(deadlineEpochMs)->callDeadline(),
      "Credential rotation reopened an expired shared task");
  requireIdle(budget, 0);

  auto initiallyExpired = std::make_shared<TaskObjectReadBudget>(4);
  require(!initiallyExpired->exactReadDeadline(1), "Past task deadline was admitted");
  require(!initiallyExpired->exactReadDeadline(1), "Expired initial task deadline was not sticky");
  changed = false;
  try {
    (void)initiallyExpired->exactReadDeadline(deadlineEpochMs);
  } catch (const std::invalid_argument&) {
    changed = true;
  }
  require(changed, "Expired task obtained another deadline");
  requireIdle(initiallyExpired, 0);
}

void ordinaryOpening() {
  auto budget = std::make_shared<TaskObjectReadBudget>(4);
  const auto deadline = Clock::now() + 10s;
  auto lease = std::make_shared<StorageReadLease>(budget, deadline, 1, 4);
  std::atomic_bool destroyed = false;
  auto factory = [&]() -> std::unique_ptr<ScopedObjectVersionReader> {
    require(budget->activeReads() == 1, "Factory did not retain task drain owner");
    require(lease->admit(1, deadline).status() == RangeStatus::BUSY,
        "Factory did not retain credential capacity");
    return std::make_unique<LocalReader>(destroyed);
  };
  auto reader = lease->openReader(deadline, factory);
  require(reader && !destroyed, "Opening lost valid local reader");
  requireIdle(budget, 0);
  {
    auto read = lease->admit(4, deadline);
    require(read.status() == RangeStatus::OK, "Opening consumed payload allowance");
    require(status([&] { lease->openReader(deadline, factory); }) == RangeStatus::BUSY,
        "Factory bypassed shared active-call limit");
    read.startCall();
    read.completeCall(4);
  }
  reader.reset();
  destroyed = false;
  reader = lease->openReader(deadline, factory);
  require(reader && !destroyed, "Zero-byte local opening is not a backend call");
  reader.reset();
  requireIdle(budget, 4);
  require(lease->admit(1, deadline).status() == RangeStatus::BUDGET_EXHAUSTED,
      "Opening altered the cumulative backend limit");
}

void refusalAndFailure() {
  auto budget = std::make_shared<TaskObjectReadBudget>(4);
  const auto deadline = Clock::now() + 10s;
  auto lease = std::make_shared<StorageReadLease>(budget, deadline, 1, 4);
  unsigned entered = 0;
  std::atomic_bool destroyed = false;
  auto factory = [&]() -> std::unique_ptr<ScopedObjectVersionReader> {
    ++entered;
    return std::make_unique<LocalReader>(destroyed);
  };
  require(status([&] { lease->openReader(Clock::now(), factory); }) == RangeStatus::DEADLINE,
      "Expired caller deadline accepted");
  auto expired = std::make_shared<StorageReadLease>(budget, Clock::now(), 1, 4);
  require(status([&] { expired->openReader(deadline, factory); }) == RangeStatus::DEADLINE,
      "Expired credential generation accepted");
  auto revoked = std::make_shared<StorageReadLease>(budget, deadline, 1, 4);
  revoked->revokeAndDrain();
  require(status([&] { revoked->openReader(deadline, factory); }) == RangeStatus::REVOKED,
      "Revoked credential generation accepted");
  require(entered == 0, "Rejected opening invoked its provider");
  bool failed = false;
  try {
    (void)lease->openReader(deadline, []() -> std::unique_ptr<ScopedObjectVersionReader> {
      throw std::runtime_error("Ordinary local provider construction failure");
    });
  } catch (const std::runtime_error&) {
    failed = true;
  }
  require(failed, "Provider construction failure was lost");
  requireIdle(budget, 0);
  failed = false;
  try {
    (void)lease->openReader(deadline, [] { return std::unique_ptr<ScopedObjectVersionReader>{}; });
  } catch (const std::invalid_argument&) {
    failed = true;
  }
  require(failed, "Empty local provider accepted");
  requireIdle(budget, 0);
  const auto shortDeadline = Clock::now() + 200ms;
  require(status([&] {
    (void)lease->openReader(shortDeadline, [&] {
      ++entered;
      std::this_thread::sleep_until(shortDeadline);
      return std::make_unique<LocalReader>(destroyed);
    });
  }) == RangeStatus::DEADLINE && entered == 1 && destroyed,
      "Expired in-flight construction escaped deadline");
  requireIdle(budget, 0);
  budget->stopAndDrain();
  require(status([&] { lease->openReader(deadline, factory); }) == RangeStatus::REVOKED && entered == 1,
      "Cancelled task invoked its provider");
  requireIdle(budget, 0);
}

void concurrentDrain(bool cancelTask) {
  auto budget = std::make_shared<TaskObjectReadBudget>(4);
  const auto deadline = Clock::now() + 10s;
  auto lease = std::make_shared<StorageReadLease>(budget, deadline, 1, 4);
  auto replacement = std::make_shared<StorageReadLease>(budget, deadline, 1, 4);
  std::promise<void> entered, release;
  auto releaseSignal = release.get_future();
  std::atomic_bool destroyed = false;
  auto opening = std::async(std::launch::async, [&] {
    return status([&] {
      (void)lease->openReader(deadline, [&]() -> std::unique_ptr<ScopedObjectVersionReader> {
        entered.set_value();
        releaseSignal.wait();
        return std::make_unique<LocalReader>(destroyed);
      });
    });
  });
  if (entered.get_future().wait_for(2s) != std::future_status::ready) {
    release.set_value();
    (void)opening.get();
    throw std::runtime_error("Local factory was not entered");
  }
  const auto active = budget->activeReads();
  auto draining = std::async(std::launch::async, [&] {
    if (cancelTask) budget->stopAndDrain();
    else lease->revokeAndDrain();
    return destroyed.load();
  });
  // Synchronize on the owner's closed admission, not an arbitrary sleep.
  auto observed = RangeStatus::BUSY;
  const auto limit = Clock::now() + 2s;
  while (observed != RangeStatus::REVOKED && Clock::now() < limit) {
    observed = lease->admit(0, deadline).status();
    std::this_thread::yield();
  }
  const bool early = draining.wait_for(0ms) == std::future_status::ready;
  const auto rotated = replacement->admit(0, deadline).status();
  // Always release the factory before making assertions or joining futures.
  release.set_value();
  const auto outcome = opening.get();
  const auto disposedAtDrain = draining.get();
  require(active == 1 && observed == RangeStatus::REVOKED && !early,
      "Credential/task drain did not join entered local factory");
  require(outcome == RangeStatus::REVOKED && disposedAtDrain && destroyed,
      "Unsuccessful local reader survived its drain owner");
  require(rotated == (cancelTask ? RangeStatus::REVOKED : RangeStatus::OK),
      "Credential rotation was conflated with common task cancellation");
  requireIdle(budget, 0);
}
}  // namespace

int main() {
  try {
    taskDeadlineConversion();
    concurrentDeadlineNarrowing();
    sharedTaskDeadlineAcrossSplitsAndCredentialRotation();
    ordinaryOpening();
    refusalAndFailure();
    concurrentDrain(false);
    concurrentDrain(true);
    std::cout << "PASS local opening, zero-byte accounting, sticky monotonic deadline, failure, credential rotation and task drain\n";
  } catch (const std::exception& failure) {
    std::cerr << failure.what() << '\n';
    return 1;
  }
}
