#pragma once

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <iterator>
#include <optional>
#include <stdexcept>
#include <tuple>
#include <utility>
#include <vector>

namespace pangrova::temporal {

enum class TemporalLookupMode : uint8_t {
  kAtOrBefore,
  kNearest,
};

struct TemporalEventKey {
  std::vector<int64_t> group;
  int64_t time_ns;
};

struct TemporalObservation {
  TemporalEventKey event;
  int64_t sequence;
  int64_t id;
  uint64_t source_row;
};

/** Bounded, deterministic observation lookup for the executable Native temporal relation. */
class TemporalObservationIndex {
 public:
  explicit TemporalObservationIndex(
      std::vector<TemporalObservation> observations,
      size_t group_arity,
      size_t max_observations)
      : observations_(std::move(observations)), group_arity_(group_arity) {
    if (group_arity_ == 0 || group_arity_ > 8 || max_observations == 0 ||
        observations_.size() > max_observations) {
      throw std::invalid_argument("Invalid bounded temporal observation index");
    }
    for (const auto& observation : observations_) {
      requireGroupArity(observation.event);
    }
    std::sort(observations_.begin(), observations_.end(),
              [](const auto& a, const auto& b) { return identity(a) < identity(b); });
    if (std::adjacent_find(observations_.begin(), observations_.end(),
            [](const auto& a, const auto& b) { return identity(a) == identity(b); }) != observations_.end()) {
      throw std::invalid_argument("Ambiguous duplicate temporal observation identity");
    }
  }

  [[nodiscard]] std::optional<uint64_t> find(
      const TemporalEventKey& reference,
      TemporalLookupMode mode,
      uint64_t tolerance_ns) const {
    requireGroupArity(reference);
    if (mode != TemporalLookupMode::kAtOrBefore && mode != TemporalLookupMode::kNearest) {
      throw std::invalid_argument("Invalid temporal lookup mode");
    }

    auto later = lowerBound(reference, observations_.end());
    if (later != observations_.end() && later->event.group == reference.group &&
        later->event.time_ns == reference.time_ns) {
      return later->source_row;
    }
    std::optional<uint64_t> best;
    uint64_t best_distance = tolerance_ns;
    if (later != observations_.begin()) {
      const auto previous = std::prev(later);
      if (previous->event.group == reference.group) {
        const auto distance = distanceAfter(reference.time_ns, previous->event.time_ns);
        if (distance <= tolerance_ns) {
          // At the matched timestamp the minimum explicit (sequence, ID) wins.
          best = lowerBound(previous->event, later)->source_row;
          best_distance = distance;
        }
      }
    }
    if (mode == TemporalLookupMode::kNearest && later != observations_.end() &&
        later->event.group == reference.group) {
      const auto distance = distanceAfter(later->event.time_ns, reference.time_ns);
      if (distance <= tolerance_ns && (!best || distance < best_distance)) {
        return later->source_row;
      }
    }
    return best;
  }

 private:
  using Iterator = std::vector<TemporalObservation>::const_iterator;

  static auto identity(const TemporalObservation& row) {
    return std::tie(row.event.group, row.event.time_ns, row.sequence, row.id);
  }

  Iterator lowerBound(const TemporalEventKey& position, Iterator end) const {
    return std::lower_bound(observations_.begin(), end, position, [](const auto& row, const auto& key) {
      return std::tie(row.event.group, row.event.time_ns) < std::tie(key.group, key.time_ns);
    });
  }

  static uint64_t distanceAfter(int64_t later, int64_t earlier) {
    // With signed ordering already established, modulo subtraction yields the
    // exact nonnegative mathematical distance even across both signed extremes.
    return static_cast<uint64_t>(later) - static_cast<uint64_t>(earlier);
  }

  void requireGroupArity(const TemporalEventKey& key) const {
    if (key.group.size() != group_arity_) {
      throw std::invalid_argument("Temporal partition key arity mismatch");
    }
  }

  std::vector<TemporalObservation> observations_;
  const size_t group_arity_;
};

} // namespace pangrova::temporal
