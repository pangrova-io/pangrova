#pragma once

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <functional>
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

/** Selects between canonical observations bracketing one already-partitioned reference. */
inline const TemporalObservation* selectTemporalNeighbor(
    int64_t reference_time,
    const TemporalObservation* before,
    const TemporalObservation* after,
    TemporalLookupMode mode,
    uint64_t tolerance_ns) {
  if (mode != TemporalLookupMode::kAtOrBefore && mode != TemporalLookupMode::kNearest) {
    throw std::invalid_argument("Invalid temporal lookup mode");
  }
  if ((before && before->event.time_ns > reference_time) ||
      (after && after->event.time_ns <= reference_time)) {
    throw std::invalid_argument("Temporal neighbors are not ordered around the reference");
  }
  // Ordered signed endpoints can differ by UINT64_MAX. Unsigned subtraction
  // preserves that exact distance; converting the operands before subtracting is essential.
  const auto distance = [](int64_t high, int64_t low) {
    return static_cast<uint64_t>(high) - static_cast<uint64_t>(low);
  };
  const auto before_distance = before ? distance(reference_time, before->event.time_ns) : 0;
  if (before && before_distance > tolerance_ns) {
    before = nullptr;
  }
  if (mode == TemporalLookupMode::kNearest && after) {
    const auto after_distance = distance(after->event.time_ns, reference_time);
    if (after_distance <= tolerance_ns && (!before || after_distance < before_distance)) {
      return after;
    }
  }
  return before;
}

namespace detail {

/** Validate and compact a canonical sorted observation run without holding its earlier rows. */
class CanonicalObservationRun {
 public:
  explicit CanonicalObservationRun(size_t group_arity) : group_arity_(group_arity) {
    if (group_arity_ == 0 || group_arity_ > previous_group_.size()) {
      throw std::invalid_argument("Temporal partition key arity mismatch");
    }
  }

  [[nodiscard]] bool retain(const TemporalObservation& row) {
    if (row.event.group.size() != group_arity_) {
      throw std::invalid_argument("Temporal partition key arity mismatch");
    }
    const auto previous_end = previous_group_.begin() + group_arity_;
    const auto new_group = !seen_ ||
        !std::equal(row.event.group.begin(), row.event.group.end(), previous_group_.begin());
    if (seen_ && new_group &&
        std::lexicographical_compare(row.event.group.begin(), row.event.group.end(), previous_group_.begin(),
                                     previous_end)) {
      throw std::invalid_argument("Temporal observation groups are not ordered");
    }
    const auto same_time = !new_group && row.event.time_ns == previous_time_;
    if (!new_group && row.event.time_ns < previous_time_) {
      throw std::invalid_argument("Temporal observation identities are not ordered");
    }
    if (same_time) {
      const auto identity = std::tie(row.sequence, row.id);
      const auto previous = std::tie(previous_sequence_, previous_id_);
      if (identity == previous) {
        throw std::invalid_argument("Ambiguous duplicate temporal observation identity");
      }
      if (identity < previous) {
        throw std::invalid_argument("Temporal observation identities are not ordered");
      }
    }
    if (new_group) std::copy(row.event.group.begin(), row.event.group.end(), previous_group_.begin());
    previous_time_ = row.event.time_ns;
    previous_sequence_ = row.sequence;
    previous_id_ = row.id;
    seen_ = true;
    return !same_time;
  }

 private:
  const size_t group_arity_;
  std::array<int64_t, 8> previous_group_{};
  int64_t previous_time_{0};
  int64_t previous_sequence_{0};
  int64_t previous_id_{0};
  bool seen_{false};
};

} // namespace detail

/** Bounded, deterministic observation lookup for the executable Native temporal relation. */
class TemporalObservationIndex {
 public:
  explicit TemporalObservationIndex(
      std::vector<TemporalObservation> observations,
      size_t group_arity,
      size_t max_observations,
      const std::function<void()>& checkpoint = {})
      : observations_(std::move(observations)), group_arity_(group_arity) {
    if (group_arity_ == 0 || group_arity_ > 8 || max_observations == 0 ||
        observations_.size() > max_observations) {
      throw std::invalid_argument("Invalid bounded temporal observation index");
    }
    size_t work = 0;
    const auto checkpointWork = [&] {
      if (checkpoint && (++work % 4096 == 0)) {
        checkpoint();
      }
    };
    for (const auto& observation : observations_) {
      checkpointWork();
      requireGroupArity(observation.event);
    }
    std::sort(observations_.begin(), observations_.end(), [&](const auto& a, const auto& b) {
      checkpointWork();
      return identity(a) < identity(b);
    });
    // Retain the first stable identity for each timestamp and still validate discarded identities.
    // The same finite-state run validator works across page boundaries without retaining loser rows.
    detail::CanonicalObservationRun run(group_arity_);
    size_t retained = 0;
    for (size_t read = 0; read < observations_.size(); ++read) {
      checkpointWork();
      if (run.retain(observations_[read])) {
        if (retained != read) observations_[retained] = std::move(observations_[read]);
        ++retained;
      }
    }
    observations_.resize(retained);
    if (checkpoint) {
      checkpoint();
    }
  }

  [[nodiscard]] std::optional<uint64_t> find(
      const TemporalEventKey& reference,
      TemporalLookupMode mode,
      uint64_t tolerance_ns) const {
    requireGroupArity(reference);
    auto later = lowerBound(reference, observations_.end());
    const TemporalObservation* before = nullptr;
    const TemporalObservation* after = nullptr;
    if (later != observations_.end() && later->event.group == reference.group &&
        later->event.time_ns == reference.time_ns) {
      before = &*later;
    } else {
      if (later != observations_.begin()) {
        const auto previous = std::prev(later);
        if (previous->event.group == reference.group) {
          before = &*previous;
        }
      }
      if (later != observations_.end() && later->event.group == reference.group) {
        after = &*later;
      }
    }
    const auto* winner = selectTemporalNeighbor(reference.time_ns, before, after, mode, tolerance_ns);
    if (!winner) {
      return std::nullopt;
    }
    return winner->source_row;
  }

 private:
  using Iterator = std::vector<TemporalObservation>::const_iterator;

  static std::tuple<const std::vector<int64_t>&, const int64_t&, const int64_t&, const int64_t&>
  identity(const TemporalObservation& row) {
    return std::tie(row.event.group, row.event.time_ns, row.sequence, row.id);
  }

  Iterator lowerBound(const TemporalEventKey& position, Iterator end) const {
    return std::lower_bound(observations_.begin(), end, position, [](const auto& row, const auto& key) {
      return std::tie(row.event.group, row.event.time_ns) < std::tie(key.group, key.time_ns);
    });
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
