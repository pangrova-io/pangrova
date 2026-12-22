#include "engine/memory/BlockReservationAccount.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <barrier>
#include <limits>
#include <stdexcept>
#include <thread>
#include <vector>

namespace pangrova::memory {
namespace {

TEST(BlockReservationAccountTest, UsesCommittedCreditUntilAnEntireBlockCanBeReturned) {
  std::vector<int64_t> transfers;
  BlockReservationAccount account(8, [&](int64_t diff) {
    transfers.push_back(diff);
    return diff > 0 ? diff : -diff;
  });
  EXPECT_EQ(account.change(3), 3);
  EXPECT_EQ(account.change(5), 5);
  EXPECT_EQ(account.snapshot().reserved_bytes, 8);
  EXPECT_EQ(account.change(-3), 3);
  EXPECT_EQ(account.snapshot().used_bytes, 5);
  EXPECT_EQ(account.change(-5), 5);
  EXPECT_EQ(account.close(), 0);
  EXPECT_EQ(transfers, (std::vector<int64_t>{8, -8}));
  EXPECT_EQ(account.snapshot().transfers_in_flight, 0);
}

TEST(BlockReservationAccountTest, InsufficientPartialGrantIsReturnedWithoutCommittingUsage) {
  std::vector<int64_t> transfers;
  BlockReservationAccount account(8, [&](int64_t diff) {
    transfers.push_back(diff);
    return diff > 0 ? int64_t{3} : -diff;
  });
  EXPECT_EQ(account.change(6), 0);
  const auto snapshot = account.snapshot();
  EXPECT_EQ(snapshot.used_bytes, 0);
  EXPECT_EQ(snapshot.reserved_bytes, 0);
  EXPECT_EQ(snapshot.transfers_in_flight, 0);
  EXPECT_EQ(transfers, (std::vector<int64_t>{8, -3, 6, -3}));
  EXPECT_EQ(account.close(), 0);
}

TEST(BlockReservationAccountTest, DeniedRoundedGrantCanUseAnExactBudgetRemainder) {
  std::vector<int64_t> transfers;
  BlockReservationAccount account(8, [&](int64_t diff) {
    transfers.push_back(diff);
    if (diff == 8) return int64_t{0};
    return diff > 0 ? diff : -diff;
  });
  EXPECT_EQ(account.change(3), 3);
  EXPECT_EQ(account.snapshot().reserved_bytes, 3);
  EXPECT_EQ(account.change(-3), 3);
  EXPECT_EQ(account.close(), 3);
  EXPECT_EQ(transfers, (std::vector<int64_t>{8, 3, -3}));
}

TEST(BlockReservationAccountTest, PartialGrantMayCompleteRequestWithExistingCredit) {
  int64_t delegated = 0;
  int requests = 0;
  BlockReservationAccount account(8, [&](int64_t diff) {
    if (diff < 0) {
      delegated += diff;
      return -diff;
    }
    const auto grant = ++requests == 1 ? diff : int64_t{2};
    delegated += grant;
    return grant;
  });
  EXPECT_EQ(account.change(5), 5);
  EXPECT_EQ(account.change(5), 5);
  EXPECT_EQ(account.snapshot().used_bytes, 10);
  EXPECT_EQ(account.snapshot().reserved_bytes, delegated);
  EXPECT_EQ(account.change(-10), 10);
  EXPECT_EQ(account.close(), 2);
  EXPECT_EQ(delegated, 0);
}

TEST(BlockReservationAccountTest, ReclaimDuringExternalGrantCanReleaseAnotherPool) {
  BlockReservationAccount* active = nullptr;
  int64_t delegated = 0;
  int requests = 0;
  BlockReservationAccount account(8, [&](int64_t diff) {
    if (diff < 0) {
      delegated += diff;
      return -diff;
    }
    if (++requests == 2) {
      // Model the ordinary synchronous reclaim callback: another pool
      // returns its capacity while the requested allocation awaits a grant.
      EXPECT_EQ(active->change(-6), 6);
    }
    const auto grant = requests == 1 ? diff : int64_t{4};
    delegated += grant;
    return grant;
  });
  active = &account;
  EXPECT_EQ(account.change(6), 6);
  EXPECT_EQ(account.change(4), 4);
  EXPECT_EQ(account.snapshot().used_bytes, 4);
  EXPECT_EQ(account.snapshot().reserved_bytes, delegated);
  EXPECT_EQ(account.change(-4), 4);
  EXPECT_EQ(account.close(), 4);
  EXPECT_EQ(delegated, 0);
}

TEST(BlockReservationAccountTest, ConcurrentPoolsPreserveCommittedAccountingAndDrain) {
  constexpr int kThreads = 4;
  constexpr int kIterations = 1000;
  std::atomic<int64_t> delegated{0};
  std::atomic<bool> valid{true};
  BlockReservationAccount account(128, [&](int64_t diff) {
    delegated.fetch_add(diff, std::memory_order_relaxed);
    return diff > 0 ? diff : -diff;
  });
  std::vector<std::thread> pools;
  for (int i = 0; i < kThreads; ++i) {
    pools.emplace_back([&] {
      for (int step = 0; step < kIterations; ++step) {
        if (account.change(1) != 1) valid.store(false);
        const auto snapshot = account.snapshot();
        if (snapshot.used_bytes < 0 || snapshot.used_bytes > snapshot.reserved_bytes) {
          valid.store(false);
        }
        if (account.change(-1) != 1) valid.store(false);
      }
    });
  }
  for (auto& pool : pools) pool.join();
  EXPECT_TRUE(valid.load());
  EXPECT_EQ(account.snapshot().used_bytes, 0);
  EXPECT_EQ(account.snapshot().reserved_bytes, delegated.load());
  EXPECT_EQ(account.snapshot().transfers_in_flight, 0);
  account.close();
  EXPECT_EQ(delegated.load(), 0);
}

TEST(BlockReservationAccountTest, ConcurrentPoolsRespectTheBoundedExternalGrant) {
  constexpr int64_t kCapacity = 128;
  constexpr int64_t kRequest = 48;
  constexpr int kThreads = 8;
  constexpr int kIterations = 1000;
  std::atomic<int64_t> delegated{0};
  std::atomic<int64_t> successful{0};
  std::atomic<bool> valid{true};
  BlockReservationAccount account(64, [&](int64_t diff) {
    auto current = delegated.load();
    while (true) {
      const auto amount = diff > 0 ? std::min(diff, kCapacity - current) : -diff;
      if (amount <= 0 || (diff < 0 && amount > current)) {
        if (diff < 0) valid.store(false);
        return int64_t{0};
      }
      const auto next = diff > 0 ? current + amount : current - amount;
      if (delegated.compare_exchange_weak(current, next)) return amount;
    }
  });
  std::barrier begin(kThreads);
  std::vector<std::thread> pools;
  for (int i = 0; i < kThreads; ++i) {
    pools.emplace_back([&] {
      begin.arrive_and_wait();
      for (int step = 0; step < kIterations; ++step) {
        const auto grant = account.change(kRequest);
        if (grant == kRequest) {
          successful.fetch_add(1);
          if (account.change(-kRequest) != kRequest) valid.store(false);
        } else if (grant != 0) {
          valid.store(false);
        }
        const auto snapshot = account.snapshot();
        if (snapshot.used_bytes < 0 || snapshot.used_bytes > snapshot.reserved_bytes ||
            snapshot.reserved_bytes > kCapacity) {
          valid.store(false);
        }
      }
    });
  }
  for (auto& pool : pools) pool.join();
  EXPECT_TRUE(valid.load());
  EXPECT_GT(successful.load(), 0);
  EXPECT_EQ(account.snapshot().used_bytes, 0);
  EXPECT_EQ(account.snapshot().reserved_bytes, delegated.load());
  account.close();
  EXPECT_EQ(delegated.load(), 0);
}

TEST(BlockReservationAccountTest, SignedBoundaryNeverOverflowsBlockRounding) {
  constexpr auto kMaximum = std::numeric_limits<int64_t>::max();
  int64_t delegated = 0;
  BlockReservationAccount account(8, [&](int64_t diff) {
    delegated += diff;
    return diff > 0 ? diff : -diff;
  });
  EXPECT_THROW(account.change(std::numeric_limits<int64_t>::min()), std::invalid_argument);
  EXPECT_EQ(account.change(kMaximum), kMaximum);
  EXPECT_EQ(account.snapshot().reserved_bytes, kMaximum);
  EXPECT_EQ(account.change(-kMaximum), kMaximum);
  EXPECT_EQ(account.close(), 7);
  EXPECT_EQ(delegated, 0);
}

TEST(BlockReservationAccountTest, CloseWaitsForOwnerToDrainAndDoesNotReuseRetiredCredit) {
  BlockReservationAccount* active = nullptr;
  bool closeRejected = false;
  BlockReservationAccount account(8, [&](int64_t diff) {
    if (diff > 0) {
      try {
        active->close();
      } catch (const std::logic_error&) {
        closeRejected = true;
      }
    }
    return diff > 0 ? diff : -diff;
  });
  active = &account;
  EXPECT_EQ(account.change(2), 2);
  EXPECT_TRUE(closeRejected);
  EXPECT_EQ(account.change(-2), 2);
  EXPECT_EQ(account.close(), 0);
  EXPECT_EQ(account.close(), 0);
  EXPECT_THROW(account.change(1), std::logic_error);
}

TEST(BlockReservationAccountTest, DrainRejectsLiveUseAndCannotForgiveFailedFinalRelease) {
  int releases = 0;
  BlockReservationAccount account(8, [&](int64_t diff) -> int64_t {
    if (diff > 0) return diff == 8 ? 0 : diff;
    ++releases;
    throw std::runtime_error("release interrupted");
  });
  ASSERT_EQ(account.change(3), 3);
  EXPECT_THROW(account.closeAfterDrain(), std::logic_error);
  ASSERT_EQ(account.change(-3), 3);
  EXPECT_THROW(account.closeAfterDrain(), std::runtime_error);
  EXPECT_THROW(account.closeAfterDrain(), std::logic_error);
  EXPECT_EQ(releases, 1);
}

TEST(BlockReservationAccountTest, UncertainExternalReleaseDoesNotRestoreUsableCredit) {
  BlockReservationAccount account(8, [](int64_t diff) {
    return diff > 0 ? diff : int64_t{0};
  });
  EXPECT_EQ(account.change(8), 8);
  EXPECT_THROW(account.change(-8), std::runtime_error);
  EXPECT_EQ(account.snapshot().used_bytes, 0);
  EXPECT_EQ(account.snapshot().reserved_bytes, 0);
  EXPECT_EQ(account.snapshot().transfers_in_flight, 0);
  EXPECT_THROW(account.closeAfterDrain(), std::logic_error);
}

}  // namespace
}  // namespace pangrova::memory
