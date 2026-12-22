// Copyright (c) Pangrova contributors. All rights reserved.
// Licensed under the Apache License, Version 2.0.
#pragma once

#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <vector>

#include "capabilities/artifact/ArtifactRowEligibility.h"
#include "indexing/text/bm25/Bm25CorpusStats.h"
#include "indexing/text/bm25/Bm25Segment.h"

namespace pangrova::artifact {

class Bm25CorpusLease;
class Bm25EligibleSource;

/**
 * Prepared query retains the exact corpus lease, not merely equivalent statistics.
 * As with the underlying prepared scorer, use one query per ranking consumer.
 */
class Bm25EligibleQuery final {
 public:
  Bm25EligibleQuery(Bm25EligibleQuery&&) noexcept = default;
  Bm25EligibleQuery& operator=(Bm25EligibleQuery&&) noexcept = default;
  Bm25EligibleQuery(const Bm25EligibleQuery&) = delete;
  Bm25EligibleQuery& operator=(const Bm25EligibleQuery&) = delete;

 private:
  friend class Bm25CorpusLease;
  friend class Bm25EligibleSource;
  Bm25EligibleQuery(std::shared_ptr<const Bm25CorpusLease> corpus,
      text::bm25::Bm25PreparedQuery prepared);
  std::shared_ptr<const Bm25CorpusLease> corpus_;
  text::bm25::Bm25PreparedQuery prepared_;
};

/** One task's retained generation-wide corpus object and actual statistics lease. */
class Bm25CorpusLease final {
 public:
  Bm25CorpusLease(ArtifactGenerationScope generation, std::string object_id,
      std::shared_ptr<const text::bm25::Bm25CorpusStats> statistics);

  const ArtifactGenerationScope& generation() const noexcept { return generation_; }
  const std::string& objectId() const noexcept { return object_id_; }
  uint64_t documentCount() const noexcept { return statistics_->documentCount(); }
  static Bm25EligibleQuery prepare(std::shared_ptr<const Bm25CorpusLease> corpus,
      const std::vector<std::string>& tokens, double k1, double b,
      const std::function<void()>& checkpoint = {});

 private:
  const ArtifactGenerationScope generation_;
  const std::string object_id_;
  const std::shared_ptr<const text::bm25::Bm25CorpusStats> statistics_;
};

struct EligibleBm25Row final {
  uint64_t position;
  double score;
};

/**
 * Qualified source-local BM25 ranking owner. Segment and locator sidecar must
 * already have been checksum-verified against the bound generation. This
 * private component never acquires or proves publication or authorization.
 * The resource owner must outlive the source and every returned result vector.
 */
class Bm25EligibleSource final {
 public:
  Bm25EligibleSource(ArtifactSourceScope scope, std::string postings_object_id,
      uint64_t expected_count, std::shared_ptr<const text::bm25::Bm25Segment> segment,
      std::shared_ptr<const Bm25CorpusLease> corpus, const std::string& locator_path,
      resource::OwnerMemoryResource& owner, const std::function<void()>& checkpoint);

  Bm25EligibleSource(const Bm25EligibleSource&) = delete;
  Bm25EligibleSource& operator=(const Bm25EligibleSource&) = delete;

  void addEligible(const EligibleSourceRow& row) { eligibility_.add(row); }
  void seal() noexcept { eligibility_.seal(); }
  uint64_t eligibleCount() const noexcept { return eligibility_.eligibleCount(); }
  const ArtifactSourceScope& scope() const noexcept { return eligibility_.scope(); }
  const std::string& postingsObjectId() const noexcept { return postings_object_id_; }
  resource::OwnerVector<EligibleBm25Row> search(Bm25EligibleQuery& query, uint64_t limit,
      const std::function<void()>& checkpoint = {}) const;

 private:
  const std::string postings_object_id_;
  const std::shared_ptr<const text::bm25::Bm25Segment> segment_;
  const std::shared_ptr<const Bm25CorpusLease> corpus_;
  ArtifactRowEligibility eligibility_;
  resource::OwnerMemoryResource& owner_;
};

}  // namespace pangrova::artifact
