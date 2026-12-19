// Copyright (c) Pangrova contributors. All rights reserved.
// Licensed under the Apache License, Version 2.0.

#include "capabilities/artifact/Bm25EligibleSource.h"

#include <stdexcept>
#include <utility>

namespace pangrova::artifact {
namespace {

ArtifactSourceScope validateSource(ArtifactSourceScope scope, const std::string& postings_object_id,
    uint64_t expected_count, const std::shared_ptr<const text::bm25::Bm25Segment>& segment,
    const std::shared_ptr<const Bm25CorpusLease>& corpus) {
  if (!segment || !corpus || postings_object_id.empty() || expected_count == 0
      || postings_object_id == scope.locator_object_id || postings_object_id == corpus->objectId()
      || scope.locator_object_id == corpus->objectId() || scope.generation != corpus->generation()
      || segment->documentCount() != expected_count || corpus->documentCount() < expected_count) {
    throw std::invalid_argument("BM25 source segment, locators or corpus differ from the admitted generation");
  }
  return scope;
}

}  // namespace

Bm25CorpusLease::Bm25CorpusLease(ArtifactGenerationScope generation, std::string object_id,
    std::shared_ptr<const text::bm25::Bm25CorpusStats> statistics)
    : generation_(std::move(generation)), object_id_(std::move(object_id)), statistics_(std::move(statistics)) {
  if (!statistics_ || object_id_.empty() || generation_.artifact_id.empty() || generation_.generation.empty()
      || generation_.source_identity.empty() || generation_.source_id.empty()
      || generation_.source_snapshot.empty()) {
    throw std::invalid_argument("BM25 corpus lease requires its admitted immutable generation and statistics");
  }
}

Bm25EligibleQuery::Bm25EligibleQuery(std::shared_ptr<const Bm25CorpusLease> corpus,
    text::bm25::Bm25PreparedQuery prepared)
    : corpus_(std::move(corpus)), prepared_(std::move(prepared)) {}

Bm25EligibleQuery Bm25CorpusLease::prepare(std::shared_ptr<const Bm25CorpusLease> corpus,
    const std::vector<std::string>& tokens, double k1, double b,
    const std::function<void()>& checkpoint) {
  if (!corpus) throw std::invalid_argument("BM25 eligible query requires its retained corpus lease");
  auto prepared = text::bm25::Bm25PreparedQuery::prepare(tokens, k1, b, corpus->statistics_, checkpoint);
  return Bm25EligibleQuery(std::move(corpus), std::move(prepared));
}

Bm25EligibleSource::Bm25EligibleSource(ArtifactSourceScope scope, std::string postings_object_id,
    uint64_t expected_count, std::shared_ptr<const text::bm25::Bm25Segment> segment,
    std::shared_ptr<const Bm25CorpusLease> corpus, const std::string& locator_path,
    resource::OwnerMemoryResource& owner, const std::function<void()>& checkpoint)
    : postings_object_id_(std::move(postings_object_id)), segment_(std::move(segment)), corpus_(std::move(corpus)),
      eligibility_(validateSource(std::move(scope), postings_object_id_, expected_count, segment_, corpus_),
          locator_path, expected_count, owner, checkpoint), owner_(owner) {}

resource::OwnerVector<EligibleBm25Row> Bm25EligibleSource::search(
    Bm25EligibleQuery& query, uint64_t limit, const std::function<void()>& checkpoint) const {
  if (query.corpus_.get() != corpus_.get()) {
    throw std::invalid_argument("BM25 prepared query does not own this retained corpus lease");
  }
  const auto positions = eligibility_.positions();
  const auto mask = eligibility_.mask();
  auto ranked = segment_->searchEligiblePhysicalRows(query.prepared_, limit, positions, mask, owner_, checkpoint);
  resource::OwnerVector<EligibleBm25Row> result(&owner_);
  result.reserve(ranked.size());
  for (const auto& row : ranked) {
    if (checkpoint && result.size() % 256 == 0) checkpoint();
    if (row.document >= positions.size() || !mask[row.document]) {
      throw std::logic_error("BM25 rank does not identify an eligible document ordinal");
    }
    result.push_back({positions[row.document], row.score});
  }
  if (checkpoint) checkpoint();
  return result;
}

}  // namespace pangrova::artifact
