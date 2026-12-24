#pragma once
#include "TemporalObservationIndex.h"
#include <bit>
#include <limits>
#include <numeric>
namespace pangrova::temporal::detail {
struct ObservationInterval {
  TemporalObservation row;
  int64_t begin;
  int64_t end;
};
/** Emits non-overlapping inclusive intervals in canonical group/time order. */
class CanonicalObservationIntervals {
 public:
  CanonicalObservationIntervals(size_t arity, TemporalLookupMode mode, uint64_t tolerance)
      : run_(arity), mode_(mode), tolerance_(tolerance) {
    if (mode != TemporalLookupMode::kAtOrBefore && mode != TemporalLookupMode::kNearest)
      throw std::invalid_argument("Invalid temporal lookup mode");
  }
  template <typename Emit> bool add(TemporalObservation row, Emit&& emit) {
    if (finished_) throw std::invalid_argument("Temporal observation stream ended");
    if (!run_.retain(row)) return false;
    if (current_) {
      const bool same_group = current_->event.group == row.event.group;
      const auto time = current_->event.time_ns;
      emit(interval(std::move(*current_), previous_, same_group ? std::optional<int64_t>(row.event.time_ns) : std::nullopt));
      previous_ = same_group ? std::optional<int64_t>(time) : std::nullopt;
    }
    current_ = std::move(row);
    return true;
  }
  template <typename Emit> void finish(Emit&& emit) {
    if (finished_) return;
    if (current_) { emit(interval(std::move(*current_), previous_, std::nullopt)); current_.reset(); }
    finished_ = true;
  }
 private:
  static constexpr uint64_t sign = uint64_t{1} << 63;
  static constexpr uint64_t umax = std::numeric_limits<uint64_t>::max();
  static int64_t value(uint64_t off) { return std::bit_cast<int64_t>(off ^ sign); }
  ObservationInterval interval(TemporalObservation row, std::optional<int64_t> before, std::optional<int64_t> after) const {
    const auto center = row.event.time_ns;
    const auto at = static_cast<uint64_t>(center) ^ sign;
    const auto low = value(tolerance_ > at ? 0 : at - tolerance_);
    const auto high = value(tolerance_ > umax-at ? umax : at + tolerance_);
    if (mode_ == TemporalLookupMode::kAtOrBefore)
      return {std::move(row), center, after ? std::min(high, *after - 1) : high};
    return {std::move(row), before ? std::max(low, std::midpoint(*before,center)+1) : low,
        after ? std::min(high,std::midpoint(center,*after)) : high};
  }
  CanonicalObservationRun run_;
  TemporalLookupMode mode_;
  uint64_t tolerance_;
  std::optional<TemporalObservation> current_;
  std::optional<int64_t> previous_;
  bool finished_{false};
};
/** Sweep over LocalMerge's ordered interval-start/reference events. */
class CanonicalIntervalSweep {
 public:
  explicit CanonicalIntervalSweep(size_t arity) : arity_(arity) {
    if (!arity || arity > 8) throw std::invalid_argument("Temporal partition key arity mismatch");
  }
  void admit(ObservationInterval row) {
    requireArity(row.row.event);
    if (row.begin > row.row.event.time_ns || row.end < row.row.event.time_ns ||
        (last_reference_ && std::tie(row.row.event.group,row.begin)<=std::tie(last_reference_->group,last_reference_->time_ns)) ||
        (active_ && (row.row.event.group<active_->row.event.group ||
                     (row.row.event.group==active_->row.event.group && row.begin<=active_->end)))) {
      throw std::invalid_argument("Temporal interval stream is not ordered");
    }
    active_ = std::move(row);
  }
  std::optional<uint64_t> match(TemporalEventKey ref) {
    requireArity(ref);
    if ((last_reference_ && std::tie(ref.group,ref.time_ns)<std::tie(last_reference_->group,last_reference_->time_ns)) ||
        (active_ && std::tie(ref.group,ref.time_ns)<std::tie(active_->row.event.group,active_->begin)))
      throw std::invalid_argument("Temporal reference stream is not ordered");
    std::optional<uint64_t> result;
    if (active_ && active_->row.event.group==ref.group && ref.time_ns<=active_->end)
      result=active_->row.source_row;
    last_reference_=std::move(ref);
    return result;
  }
 private:
  void requireArity(const TemporalEventKey& key) const {
    if (key.group.size()!=arity_) throw std::invalid_argument("Temporal partition key arity mismatch");
  }
  size_t arity_;
  std::optional<ObservationInterval> active_;
  std::optional<TemporalEventKey> last_reference_;
};

}
