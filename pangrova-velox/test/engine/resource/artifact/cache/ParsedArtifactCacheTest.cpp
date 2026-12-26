// Copyright (c) Pangrova contributors. All rights reserved.
// Licensed under the Apache License, Version 2.0.

#include <gtest/gtest.h>

#include <future>
#include <memory>
#include <stdexcept>
#include <thread>

#include "engine/resource/artifact/cache/ParsedArtifactCache.h"

namespace pangrova::resource::test {
namespace {

struct ParsedValue final {
  int value;
};

class ParsedArtifactCacheTest : public ::testing::Test {
 protected:
  void SetUp() override {
    if (ParsedArtifactCache::instance().enabled()) {
      ParsedArtifactCache::instance().shutdown();
    }
  }

  void TearDown() override {
    if (ParsedArtifactCache::instance().enabled()) {
      ParsedArtifactCache::instance().shutdown();
    }
  }
};

std::shared_ptr<ParsedValue> load(const std::string& key, uint64_t bytes) {
  return ParsedArtifactCache::instance().getOrLoad<ParsedValue>(
      key,
      [bytes] { return bytes; },
      [bytes](uint64_t reservation) {
        EXPECT_EQ(reservation, bytes);
        return ParsedArtifactCache::LoadedArtifact<ParsedValue>{
            std::make_shared<ParsedValue>(ParsedValue{7}), bytes};
      });
}

TEST_F(ParsedArtifactCacheTest, CancelledFollowerLeavesTheLoadingOwnerAndReservationAlone) {
  auto& cache = ParsedArtifactCache::instance();
  cache.configure(100);
  std::promise<void> entered;
  std::promise<void> release;
  auto barrier = release.get_future();
  auto owner = std::async(std::launch::async, [&] {
    return cache.getOrLoad<ParsedValue>("index", [] { return 80; }, [&](uint64_t bytes) {
      entered.set_value();
      barrier.wait();
      return ParsedArtifactCache::LoadedArtifact<ParsedValue>{
          std::make_shared<ParsedValue>(ParsedValue{9}), bytes};
    });
  });
  entered.get_future().wait();
  auto follower = std::async(std::launch::async, [&] {
    int checks = 0;
    return cache.getOrLoad<ParsedValue>("index", [] { return 80; }, [](uint64_t) {
      ADD_FAILURE() << "A follower must not allocate another graph";
      return ParsedArtifactCache::LoadedArtifact<ParsedValue>{};
    }, [&] {
      // A checkpoint can inspect the cache. Do not hold its mutex here.
      (void)cache.enabled();
      if (++checks > 1) throw std::runtime_error("cancelled follower");
    });
  });
  const auto state = follower.wait_for(std::chrono::seconds(3));
  EXPECT_EQ(state, std::future_status::ready);
  EXPECT_EQ(load("over-budget", 30), nullptr);
  release.set_value();
  EXPECT_THROW(follower.get(), std::runtime_error);
  auto value = owner.get();
  ASSERT_NE(value, nullptr);
  EXPECT_EQ(value, load("index", 80));
  EXPECT_EQ(cache.usedBytes(), 80);
  EXPECT_THROW(cache.getOrLoad<ParsedValue>("index", [] { return 80; },
      [](uint64_t) { return ParsedArtifactCache::LoadedArtifact<ParsedValue>{}; },
      [] { throw std::runtime_error("cancelled hit"); }), std::runtime_error);
}

TEST_F(ParsedArtifactCacheTest, SharesOneHardQuotaAcrossArtifactKinds) {
  ParsedArtifactCache::instance().configure(100);
  auto pinned = load("diskann:first", 60);
  ASSERT_NE(pinned, nullptr);

  EXPECT_EQ(load("bm25:second", 60), nullptr);
  EXPECT_EQ(ParsedArtifactCache::instance().usedBytes(), 60);
  pinned.reset();

  EXPECT_NE(load("bm25:second", 60), nullptr);
  EXPECT_EQ(ParsedArtifactCache::instance().size(), 1);
  EXPECT_EQ(ParsedArtifactCache::instance().usedBytes(), 60);
}

TEST_F(ParsedArtifactCacheTest, PreservesLRUOrderAcrossMapGrowthAndRehash) {
  auto& cache = ParsedArtifactCache::instance();
  constexpr uint64_t entry_count = 1024;
  cache.configure(entry_count);
  std::weak_ptr<ParsedValue> oldest;
  std::weak_ptr<ParsedValue> next;
  for (uint64_t i = 0; i < entry_count; ++i) {
    auto entry = load("parsed:" + std::to_string(i), 1);
    ASSERT_NE(entry, nullptr);
    if (i == 0) {
      oldest = entry;
    } else if (i == 1) {
      next = entry;
    }
  }
  // Touch the oldest entry; the second inserted entry is now LRU.
  EXPECT_NE(load("parsed:0", 1), nullptr);
  EXPECT_NE(load("parsed:new", 1), nullptr);
  EXPECT_EQ(cache.size(), entry_count);
  EXPECT_EQ(cache.usedBytes(), entry_count);
  EXPECT_FALSE(oldest.expired());
  EXPECT_TRUE(next.expired());
}

TEST_F(ParsedArtifactCacheTest, ExplicitInvalidationRetainsLiveChargeAndNewKeyGenerationIsDistinct) {
  auto& cache = ParsedArtifactCache::instance();
  cache.configure(120);
  auto previous = load("hnsw:object", 60);
  ASSERT_NE(previous, nullptr);
  std::weak_ptr<ParsedValue> weak = previous;
  previous.reset();
  auto reacquired = weak.lock();
  ASSERT_NE(reacquired, nullptr);
  cache.evict("hnsw:object");
  EXPECT_EQ(cache.size(), 0);
  EXPECT_EQ(cache.usedBytes(), 60);

  auto replacement = cache.getOrLoad<ParsedValue>(
      "hnsw:object", [] { return 60; }, [](uint64_t) {
        return ParsedArtifactCache::LoadedArtifact<ParsedValue>{
            std::make_shared<ParsedValue>(ParsedValue{8}), 60};
      });
  ASSERT_NE(replacement, nullptr);
  EXPECT_NE(replacement.get(), reacquired.get());
  EXPECT_EQ(reacquired->value, 7);
  EXPECT_EQ(replacement->value, 8);
  EXPECT_EQ(cache.usedBytes(), 120);
  EXPECT_EQ(load("bm25:other", 60), nullptr);
  reacquired.reset();
  EXPECT_TRUE(weak.expired());
  EXPECT_EQ(cache.usedBytes(), 60);
  EXPECT_EQ(load("hnsw:object", 60), replacement);
}

struct BlockingPayload final {
  BlockingPayload(std::promise<void>& started, std::shared_future<void> release)
      : started_(started), release_(std::move(release)) {}
  ~BlockingPayload() {
    started_.set_value();
    release_.wait();
  }

  std::promise<void>& started_;
  std::shared_future<void> release_;
};

TEST_F(ParsedArtifactCacheTest, WeakExpirationDoesNotReleaseChargeBeforePayloadDestructionFinishes) {
  auto& cache = ParsedArtifactCache::instance();
  cache.configure(60);
  std::promise<void> destruction_started;
  std::promise<void> destruction_release;
  auto released = destruction_release.get_future().share();
  auto lease = cache.getOrLoad<BlockingPayload>(
      "parsed:destruction", [] { return 60; }, [&](uint64_t) {
        return ParsedArtifactCache::LoadedArtifact<BlockingPayload>{
            std::make_shared<BlockingPayload>(destruction_started, released), 60};
      });
  ASSERT_NE(lease, nullptr);
  std::weak_ptr<BlockingPayload> weak = lease;
  cache.evict("parsed:destruction");
  std::thread destroy([lease = std::move(lease)]() mutable { lease.reset(); });
  destruction_started.get_future().wait();
  // The lease control block has no strong owner, but the actual payload is
  // still in its destructor. Only the post-destruction receipt permits reuse.
  EXPECT_TRUE(weak.expired());
  EXPECT_EQ(cache.usedBytes(), 60);
  EXPECT_EQ(load("bm25:new", 60), nullptr);
  destruction_release.set_value();
  destroy.join();
  EXPECT_EQ(cache.usedBytes(), 0);
  EXPECT_NE(load("bm25:new", 60), nullptr);
}

TEST_F(ParsedArtifactCacheTest, ShutdownAndReconfigurationPreserveRetiredLeaseCharges) {
  auto& cache = ParsedArtifactCache::instance();
  cache.configure(100);
  auto lease = load("parsed:leased", 60);
  ASSERT_NE(lease, nullptr);
  EXPECT_THROW(cache.configure(50), std::invalid_argument);
  EXPECT_EQ(cache.capacityBytes(), 100);
  EXPECT_EQ(load("parsed:leased", 60), lease);
  cache.shutdown();
  EXPECT_FALSE(cache.enabled());
  EXPECT_EQ(cache.size(), 0);
  EXPECT_EQ(cache.usedBytes(), 60);
  EXPECT_EQ(load("parsed:new", 60), nullptr);
  EXPECT_THROW(cache.configure(50), std::invalid_argument);
  cache.configure(100);
  EXPECT_EQ(load("parsed:new", 60), nullptr);
  lease.reset();
  EXPECT_EQ(cache.usedBytes(), 0);
  EXPECT_NE(load("parsed:new", 60), nullptr);
}

TEST_F(ParsedArtifactCacheTest, InFlightInvalidationCannotPublishAndKeepsReservationUntilExit) {
  auto& cache = ParsedArtifactCache::instance();
  cache.configure(60);
  std::promise<void> load_started;
  std::promise<void> release_load;
  auto released = release_load.get_future().share();
  std::shared_ptr<ParsedValue> result;
  std::thread worker([&] {
    result = cache.getOrLoad<ParsedValue>(
        "parsed:pending", [] { return 60; }, [&](uint64_t) {
          load_started.set_value();
          released.wait();
          return ParsedArtifactCache::LoadedArtifact<ParsedValue>{
              std::make_shared<ParsedValue>(ParsedValue{7}), 60};
        });
  });
  load_started.get_future().wait();
  cache.evict("parsed:pending");
  EXPECT_EQ(cache.reservedBytes(), 60);
  EXPECT_EQ(load("parsed:pending", 60), nullptr);
  EXPECT_EQ(load("parsed:other", 60), nullptr);
  release_load.set_value();
  worker.join();
  EXPECT_EQ(result, nullptr);
  EXPECT_EQ(cache.reservedBytes(), 0);
  EXPECT_EQ(cache.size(), 0);
  EXPECT_NE(load("parsed:pending", 60), nullptr);
}

TEST_F(ParsedArtifactCacheTest, InvalidatedLoaderRetainsReservationWhileItsPayloadIsDestroyed) {
  auto& cache = ParsedArtifactCache::instance();
  cache.configure(60);
  std::promise<void> load_started;
  std::promise<void> load_release;
  std::promise<void> destruction_started;
  std::promise<void> destruction_release;
  auto return_payload = load_release.get_future().share();
  auto destroy_payload = destruction_release.get_future().share();
  std::shared_ptr<BlockingPayload> result;
  std::thread worker([&] {
    result = cache.getOrLoad<BlockingPayload>(
        "parsed:pending-destruction", [] { return 60; }, [&](uint64_t) {
          load_started.set_value();
          return_payload.wait();
          return ParsedArtifactCache::LoadedArtifact<BlockingPayload>{
              std::make_shared<BlockingPayload>(destruction_started, destroy_payload), 60};
        });
  });
  load_started.get_future().wait();
  cache.evict("parsed:pending-destruction");
  load_release.set_value();
  destruction_started.get_future().wait();
  EXPECT_EQ(cache.reservedBytes(), 60);
  EXPECT_EQ(cache.usedBytes(), 0);
  EXPECT_EQ(load("parsed:new", 60), nullptr);
  destruction_release.set_value();
  worker.join();
  EXPECT_EQ(result, nullptr);
  EXPECT_EQ(cache.reservedBytes(), 0);
  EXPECT_NE(load("parsed:new", 60), nullptr);
}

TEST_F(ParsedArtifactCacheTest, FailedShutdownFencesAdmissionAndWaitsForCallerDrainBeforeSuccess) {
  auto& cache = ParsedArtifactCache::instance();
  cache.configure(60);
  std::promise<void> load_started;
  std::promise<void> release_load;
  auto released = release_load.get_future().share();
  std::shared_ptr<ParsedValue> result;
  std::thread worker([&] {
    result = cache.getOrLoad<ParsedValue>(
        "parsed:pending", [] { return 60; }, [&](uint64_t) {
          load_started.set_value();
          released.wait();
          return ParsedArtifactCache::LoadedArtifact<ParsedValue>{
              std::make_shared<ParsedValue>(ParsedValue{7}), 60};
        });
  });
  load_started.get_future().wait();
  EXPECT_THROW(cache.shutdown(), std::logic_error);
  EXPECT_FALSE(cache.enabled());
  EXPECT_EQ(cache.reservedBytes(), 60);
  EXPECT_EQ(load("parsed:new", 60), nullptr);
  EXPECT_THROW(cache.configure(100), std::logic_error);
  release_load.set_value();
  worker.join();
  EXPECT_EQ(result, nullptr);
  EXPECT_EQ(cache.reservedBytes(), 0);
  EXPECT_NO_THROW(cache.shutdown());
  EXPECT_EQ(cache.usedBytes(), 0);
}

TEST_F(ParsedArtifactCacheTest, RejectsPayloadWithoutExclusiveOwnershipTransfer) {
  auto& cache = ParsedArtifactCache::instance();
  cache.configure(100);
  auto external = std::make_shared<ParsedValue>(ParsedValue{5});
  auto result = cache.getOrLoad<ParsedValue>(
      "parsed:shared", [] { return 60; }, [&](uint64_t) {
        return ParsedArtifactCache::LoadedArtifact<ParsedValue>{external, 60};
      });
  EXPECT_EQ(result, nullptr);
  EXPECT_EQ(external->value, 5);
  EXPECT_EQ(cache.usedBytes(), 0);
  EXPECT_EQ(cache.reservedBytes(), 0);
}

TEST_F(ParsedArtifactCacheTest, RejectsUnderstatedLoadedFootprint) {
  ParsedArtifactCache::instance().configure(100);
  auto result = ParsedArtifactCache::instance().getOrLoad<ParsedValue>(
      "bm25:understated",
      [] { return 40; },
      [](uint64_t) {
        return ParsedArtifactCache::LoadedArtifact<ParsedValue>{
            std::make_shared<ParsedValue>(ParsedValue{7}), 41};
      });

  EXPECT_EQ(result, nullptr);
  EXPECT_EQ(ParsedArtifactCache::instance().usedBytes(), 0);
  EXPECT_EQ(ParsedArtifactCache::instance().reservedBytes(), 0);
}

}  // namespace
}  // namespace pangrova::resource::test
