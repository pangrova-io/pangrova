#include "capabilities/artifact/ArtifactVectorSearch.h"

#include <algorithm>
#include <array>
#include <bit>
#include <cmath>
#include <limits>
#include <stdexcept>
#include <utility>

#include "capabilities/artifact/RowLocatorIndex.h"
#include "capabilities/artifact/VectorCandidateRescorer.h"
#include "engine/resource/artifact/cache/ImmutableArtifactCache.h"
#include "vector/VectorDistance.h"
#include "vector/diskann/DiskAnnIndexCache.h"

namespace pangrova::artifact {

std::vector<float> ArtifactVectorSearch::boundQuery(
    const protocol::v2::CapabilityInvocation& invocation) {
  const protocol::v2::NamedValue* option = nullptr;
  for (const auto& candidate : invocation.options()) {
    if (candidate.name() == "query_vector") {
      if (option) throw std::runtime_error("Duplicate ANN query_vector option");
      option = &candidate;
    }
  }
  if (!option) throw std::runtime_error("Missing ANN query_vector option");
  const auto& value = option->value();
  if (!value.has_tensor_value()) {
    throw std::runtime_error("ANN query_vector must be a typed tensor");
  }
  const auto& tensor = value.tensor_value();
  if (tensor.element_type() != protocol::v2::TensorValue::ELEMENT_TYPE_FLOAT32 ||
      tensor.shape_size() != 1 || tensor.shape(0) == 0 ||
      tensor.shape(0) > 65'536 ||
      tensor.packed_little_endian_values().size() !=
          tensor.shape(0) * sizeof(float)) {
    throw std::runtime_error("ANN query_vector tensor shape is invalid");
  }
  std::vector<float> result(static_cast<size_t>(tensor.shape(0)));
  const auto& packed = tensor.packed_little_endian_values();
  for (size_t index = 0; index < result.size(); ++index) {
    const auto offset = index * sizeof(uint32_t);
    uint32_t bits = 0;
    for (size_t byte = 0; byte < sizeof(uint32_t); ++byte) {
      bits |= static_cast<uint32_t>(
          static_cast<unsigned char>(packed[offset + byte])) << (byte * 8);
    }
    result[index] = std::bit_cast<float>(bits);
    if (!std::isfinite(result[index])) {
      throw std::runtime_error("ANN query_vector contains a non-finite value");
    }
  }
  return result;
}

struct ArtifactVectorSearch::State {
  explicit State(pangrova::resource::OwnerMemoryResource& owner, LocatorMode mode)
      : resource(owner), locator_mode(mode), row_locators(owner), eligible(&owner) {}
  using Roles = std::array<const protocol::v2::ArtifactObject*, 3>;
  Roles validateBundle(std::span<const protocol::v2::ArtifactObject> objects) {
    Roles roles{};
    for (const auto& object : objects) {
      if (object.scope() != protocol::v2::ARTIFACT_OBJECT_SCOPE_SOURCE_OBJECT ||
          object.source_object_id().empty() || object.row_count() == 0 ||
          (!object_id.empty() && object_id != object.source_object_id())) {
        throw std::runtime_error("ANN source bundle identity is inconsistent");
      }
      object_id = object.source_object_id();
      size_t ordinal = object.object_role() == "DISKANN_GRAPH" ? 0
          : object.object_role() == "RAW_VECTORS" ? 1
          : object.object_role() == "ROW_LOCATORS" ? 2 : 3;
      if (ordinal == 3 || object.ordinal() != ordinal || roles[ordinal]) {
        throw std::runtime_error("ANN source bundle role is duplicated or invalid");
      }
      roles[ordinal] = &object;
    }
    if (roles[0]->row_count() != roles[1]->row_count() ||
        roles[0]->row_count() != roles[2]->row_count()) {
      throw std::runtime_error("ANN source bundle row counts differ");
    }
    return roles;
  }
  void materializeBundle(const Roles& roles, uint64_t remaining_read_bytes,
      const std::function<void()>& checkpoint,
      const std::shared_ptr<pangrova::resource::TaskObjectReadBudget>& task_budget,
      const std::string& storage_binding, const std::string& storage_authority) {
    auto materialize = [&](size_t ordinal) {
      checkpoint();
      auto lease = resource::ImmutableArtifactCache::instance().materialize(
          *roles[ordinal], remaining_read_bytes - downloaded, task_budget,
          storage_binding, storage_authority, {}, &resource);
      if (lease.downloaded_bytes > remaining_read_bytes - downloaded) {
        throw std::runtime_error("ANN immutable read grant exceeded");
      }
      downloaded += lease.downloaded_bytes;
      checkpoint();
      return lease;
    };
    graph = materialize(0);
    raw = materialize(1);
    locators = materialize(2);
  }
  void loadGraph(const Roles& roles, int64_t query_dimension,
      const std::function<void()>& checkpoint) {
    dimension = query_dimension;
    index = vector::diskann::DiskAnnIndexCache::instance().getOrLoad(
        graph.local_path, dimension, checkpoint);
    if (!index) {
      throw std::runtime_error("ANN graph failed immutable format, memory, or medoid reachability validation; "
          "rebuild disconnected legacy index generations");
    }
    if (index->dimension() != dimension || index->numVectors() <= 0 ||
        static_cast<uint64_t>(index->numVectors()) != roles[0]->row_count()) {
      throw std::runtime_error("ANN graph differs from its signed source bundle");
    }
    const uint64_t count = roles[0]->row_count();
    const uint64_t row_bytes = static_cast<uint64_t>(dimension) * sizeof(float);
    if (count > std::numeric_limits<uint64_t>::max() / row_bytes ||
        raw.size_bytes != count * row_bytes) {
      throw std::runtime_error("ANN raw-vector object has an invalid size");
    }
  }
  void loadLocators(uint64_t count, const std::function<void()>& checkpoint) {
    row_locators.load(locators.local_path, count,
        locator_mode == LocatorMode::TRACK_ELIGIBILITY
            ? RowLocatorIndex::Lookup::BIDIRECTIONAL
            : RowLocatorIndex::Lookup::FORWARD_ONLY,
        checkpoint);
    if (locator_mode == LocatorMode::TRACK_ELIGIBILITY) {
      eligible.resize(row_locators.size(), 0);
    }
  }
  pangrova::resource::OwnerMemoryResource& resource;
  const LocatorMode locator_mode;
  std::string object_id;
  int64_t dimension = 0;
  resource::MaterializedArtifact graph;
  resource::MaterializedArtifact raw;
  resource::MaterializedArtifact locators;
  std::shared_ptr<vector::diskann::VamanaIndex> index;
  RowLocatorIndex row_locators;
  pangrova::resource::OwnerVector<uint8_t> eligible;
  uint64_t eligible_count = 0;
  uint64_t downloaded = 0;
};

ArtifactVectorSearch::ArtifactVectorSearch(
    std::span<const protocol::v2::ArtifactObject> objects,
    int64_t dimension,
    uint64_t remaining_read_bytes,
    pangrova::resource::OwnerMemoryResource& resource,
    const std::function<void()>& checkpoint,
    std::shared_ptr<pangrova::resource::TaskObjectReadBudget> task_budget, LocatorMode locatorMode,
    const std::string& storage_binding, const std::string& storage_authority)
    : state_(std::make_unique<State>(resource, locatorMode)) {
  if (objects.size() != 3 || dimension <= 0 || dimension > 65'536 || !checkpoint) {
    throw std::invalid_argument("ANN search requires a complete bounded source bundle");
  }
  const auto roles = state_->validateBundle(objects);
  state_->materializeBundle(roles, remaining_read_bytes, checkpoint, task_budget, storage_binding, storage_authority);
  state_->loadGraph(roles, dimension, checkpoint);
  state_->loadLocators(roles[0]->row_count(), checkpoint);
}

ArtifactVectorSearch::~ArtifactVectorSearch() = default;

void ArtifactVectorSearch::addEligible(uint64_t physical_position) {
  if (state_->locator_mode != LocatorMode::TRACK_ELIGIBILITY) {
    throw std::logic_error("Unfiltered ANN does not admit eligibility mutation");
  }
  const auto node = state_->row_locators.nodeForPosition(physical_position);
  if (!node || state_->eligible.at(*node)) {
    throw std::runtime_error("ANN eligibility locator is unknown or duplicated");
  }
  state_->eligible[*node] = 1;
  ++state_->eligible_count;
}

uint64_t ArtifactVectorSearch::eligibleCount() const { return state_->eligible_count; }
uint64_t ArtifactVectorSearch::rowCount() const { return state_->row_locators.size(); }
const std::string& ArtifactVectorSearch::sourceObjectId() const { return state_->object_id; }
uint64_t ArtifactVectorSearch::downloadedBytes() const { return state_->downloaded; }
std::array<resource::MaterializedArtifact, 3> ArtifactVectorSearch::materializedObjects() const {
  return {state_->graph, state_->raw, state_->locators};
}

pangrova::resource::OwnerVector<uint64_t> ArtifactVectorSearch::searchUnfiltered(
    std::span<const float> query,
    uint64_t candidate_limit,
    uint64_t exact_rescore_limit,
    uint64_t search_list_size,
    const std::function<void()>& checkpoint) {
  if (query.size() != static_cast<size_t>(state_->dimension) || !checkpoint ||
      candidate_limit == 0 || exact_rescore_limit == 0 ||
      exact_rescore_limit > candidate_limit || search_list_size == 0 ||
      candidate_limit > 100'000 || search_list_size > 100'000) {
    throw std::invalid_argument("ANN unfiltered work differs from its bound query");
  }
  checkpoint();
  auto nodes = [&] {
    auto candidates = state_->index->searchCandidates(query.data(), candidate_limit,
        search_list_size, state_->resource, checkpoint);
    pangrova::resource::OwnerVector<int64_t> ordinals(&state_->resource);
    ordinals.reserve(candidates.size());
    for (const auto& candidate : candidates) {
      checkpoint();
      ordinals.push_back(candidate.nodeId);
    }
    return ordinals;
  }();
  // All unfiltered ANN producers use the same exact candidate rank. The
  // existing locator owner and the unchanged candidate/exploration grant
  // remain authoritative; no additional graph or source row is discovered.
  const auto scored = VectorCandidateRescorer::select(state_->raw.local_path,
      state_->row_locators, state_->raw.size_bytes, std::move(nodes), query,
      vector::DistanceMetric::L2, exact_rescore_limit, state_->resource, checkpoint);
  pangrova::resource::OwnerVector<uint64_t> output(&state_->resource);
  output.reserve(scored.size());
  for (const auto& item : scored) output.push_back(static_cast<uint64_t>(item.rowId));
  checkpoint();
  return output;
}

pangrova::resource::OwnerVector<uint64_t> ArtifactVectorSearch::search(
    std::span<const float> query,
    const VectorSearchWork& work,
    VectorSearchUsage& usage,
    const std::function<void()>& checkpoint) {
  if (state_->locator_mode != LocatorMode::TRACK_ELIGIBILITY) {
    throw std::logic_error("ANN eligibility was not admitted for this source");
  }
  if (query.size() != static_cast<size_t>(state_->dimension) || !checkpoint ||
      work.output_limit == 0 || work.max_expanded == 0 ||
      work.max_rescored < work.output_limit) {
    throw std::invalid_argument("ANN search work differs from its bound query");
  }
  checkpoint();
  pangrova::resource::OwnerVector<uint64_t> output(&state_->resource);
  if (state_->eligible_count == 0) {
    return output;
  }
  if (usage.expanded >= work.max_expanded) {
    throw std::runtime_error("ANN graph exploration grant exhausted");
  }
  ExactVectorReadCursor raw(state_->raw.local_path, state_->raw.size_bytes, query.size());
  pangrova::resource::OwnerVector<float> scratch(&state_->resource);
  vector::AllocatedVectorTopKHeap<resource::OwnerAllocator<vector::ScoredRow>> heap(
      static_cast<size_t>(std::min(work.output_limit, state_->eligible_count)), &state_->resource);
  // Keep only a small bounded window of eligible, already-discovered graph
  // nodes. The authoritative graph walk and its work grant do not change.
  constexpr uint64_t kRescoreBatch = 256;
  const auto batch_capacity = std::min({kRescoreBatch, state_->eligible_count,
      work.max_expanded - usage.expanded,
      work.max_rescored - std::min(work.max_rescored, usage.rescored)});
  pangrova::resource::OwnerVector<int64_t> nodes(&state_->resource);
  nodes.reserve(static_cast<size_t>(batch_capacity));
  const auto flush = [&] {
    raw.visitCandidates(nodes, state_->row_locators, query, vector::DistanceMetric::L2, scratch,
        [&](auto scored) { heap.push(scored.rowId, scored.distance); }, checkpoint);
    nodes.clear();
  };
  auto stats = state_->index->traverse(query.data(), work.max_expanded - usage.expanded,
      state_->resource, checkpoint, [&](int64_t node, float) {
        if (!state_->eligible.at(static_cast<size_t>(node))) {
          return;
        }
        if (usage.rescored >= work.max_rescored) {
          throw std::runtime_error("ANN exact-rescore grant exhausted");
        }
        ++usage.rescored;
        nodes.push_back(node);
        if (nodes.size() == batch_capacity) flush();
      });
  if (!nodes.empty()) flush();
  usage.expanded += stats.expanded;
  const auto wanted = static_cast<size_t>(
      std::min<uint64_t>(work.output_limit, state_->eligible_count));
  if (heap.size() < wanted) {
    // Cardinality shortfall only. A full candidate list can still miss
    // nearer eligible rows outside the bounded graph walk.
    usage.candidate_shortfall += wanted - heap.size();
  }
  for (const auto& candidate : heap.drainSorted()) {
    output.push_back(static_cast<uint64_t>(candidate.rowId));
  }
  return output;
}

}  // namespace pangrova::artifact
