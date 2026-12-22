// SchemaEvolution: Reusable utility for Iceberg/Paimon schema evolution.
// Applies column mapping (reorder + null-fill) and type promotion (widening
// casts) directly on RowVector, avoiding Arrow round-trip overhead.
//
// Stateless free functions — all memory allocated from the caller's MemoryPool.
//
// Placement: velox/ — Velox integration utilities.
// Validates: Requirements R6.6, R13.4
#pragma once

#include <string>
#include <unordered_map>
#include <vector>

#include "engine/split/SplitConfig.h"
#include "velox/vector/ComplexVector.h"

namespace pangrova::velox {

// Resolve the protocol type spelling used by TypePromotionConfig to a Velox
// type. Reader factories use this to request the physical source type before
// applyTypePromotion materializes the planned logical type.
facebook::velox::TypePtr resolveSchemaEvolutionType(
    const std::string& type_name);

// Apply column mapping based on field IDs: reorder columns to match
// output_type, with the original physical data taking precedence over
// partition metadata. Exact mappings explicitly declaring an absent source
// retain their default/NULL behavior; metadata only fills otherwise missing
// logical partition columns. Same-schema empty mappings remain zero-copy.
facebook::velox::RowVectorPtr applyColumnMapping(
    const facebook::velox::RowVectorPtr& input,
    const std::vector<split::ColumnMappingConfig>& column_mappings,
    const facebook::velox::RowTypePtr& output_type,
    facebook::velox::memory::MemoryPool* pool,
    const std::unordered_map<std::string, std::string>& partition_values = {});

// Apply type promotion (widening casts) on columns that need type changes.
// When type_promotions is empty, returns input unchanged (zero overhead).
facebook::velox::RowVectorPtr applyTypePromotion(
    const facebook::velox::RowVectorPtr& input,
    const std::vector<split::TypePromotionConfig>& type_promotions,
    facebook::velox::memory::MemoryPool* pool);

}  // namespace pangrova::velox
