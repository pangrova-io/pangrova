/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.pangrova.coordinator.query.audit;

import org.pangrova.common.concurrency.ThreadSafe;
import org.pangrova.governance.api.lineage.SourceSnapshot;
import org.pangrova.planner.analysis.PlannedQuery;
import org.pangrova.planner.api.lineage.ColumnDerivation;
import org.pangrova.query.api.lineage.QueryLineageMetadata;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Holds, for the lifetime of each query, the logical lineage of its compiled plan and the exact
 * source revisions its dispatched splits pinned.
 *
 * <p>Lifetime: an entry is created when the compiled plan is bound to the query owner and released
 * when the terminal audit fact is emitted — the same window during which
 * {@code QueryStateMachine} retains the authoritative lineage metadata. Nothing here is a cache:
 * entries are never time-expired or shed under pressure, so a query that runs for hours publishes
 * every revision it read instead of silently publishing a weaker lineage.</p>
 *
 * <p>Size follows the number of queries the coordinator has not finished.
 * {@link #MAX_TRACKED_QUERIES} only raises a saturation warning for operators because a query that
 * never reached its terminal audit path would mean a lifecycle bug elsewhere; it never changes what
 * a query publishes.</p>
 */
@ThreadSafe
public final class QueryLineageCapture implements SourceSnapshotObserver {

    private static final Logger LOG = LoggerFactory.getLogger(QueryLineageCapture.class);

    static final int MAX_TRACKED_QUERIES = 10_000;

    private final ConcurrentHashMap<String, List<String>> columnNamesMap = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, SourceObservations> observationsMap = new ConcurrentHashMap<>();

    /** Per-query physical source identities and the revisions their dispatched splits pinned. */
    private static final class SourceObservations {
        private final Map<String, String> logicalToPhysical = new ConcurrentHashMap<>();
        private final Map<String, SourceSnapshot> byPhysicalSource = new ConcurrentHashMap<>();
    }

    /**
     * Captures column names for a query. Uses pre-optimization names when available
     * because HEP rules (e.g. PROJECT_TO_LOGICAL_PROJECT_AND_WINDOW) replace SQL
     * aliases with synthetic names like w0$o0.
     */
    public void captureColumnNames(String queryId, List<String> preOptNames,
                                   PlannedQuery plannedQuery) {
        List<String> names = (preOptNames != null && !preOptNames.isEmpty())
                ? preOptNames
                : plannedQuery.columnNames();
        columnNamesMap.put(queryId, names);
    }

    /**
     * Captures lineage from a compiled query plan and registers its sources for revision joining.
     * Source tables come from table references (scans); write targets come from the DML write
     * target if present.
     */
    public QueryLineageMetadata captureLineageInfo(String queryId, PlannedQuery plannedQuery) {
        List<String> sources = new ArrayList<>();
        List<String> targets = new ArrayList<>();
        Map<String, String> logicalToPhysical = new ConcurrentHashMap<>();
        for (List<String> ref : plannedQuery.tableReferences()) {
            var physical = org.pangrova.connector.api.metadata.table.QualifiedTableName.resolve(ref);
            var logical = plannedQuery.physicalToLogicalDynamicTables()
                    .getOrDefault(physical, physical).toString();
            logicalToPhysical.put(logical, physical.toString());
            sources.add(logical);
        }
        plannedQuery.dmlWriteTarget().ifPresent(t ->
                targets.add(String.join(".", t.qualifiedTableName())));
        register(queryId).logicalToPhysical.putAll(logicalToPhysical);
        return metadata(sources, targets, plannedQuery.columnLineage());
    }

    /**
     * Records the exact revision one dispatched split pinned for its source. One query reads one
     * revision per source, so a second distinct revision for the same source is an execution
     * contract violation rather than a lineage detail to reconcile.
     */
    @Override
    public void observe(String queryId, String sourceId, String connectorId, String identity) {
        if (queryId == null || sourceId == null || sourceId.isEmpty() || identity == null || identity.isEmpty()) {
            return;
        }
        var observations = register(queryId);
        var snapshot = new SourceSnapshot(connectorId, identity);
        var existing = observations.byPhysicalSource.putIfAbsent(sourceId, snapshot);
        if (existing != null && !existing.equals(snapshot)) {
            throw new IllegalStateException("Query " + queryId + " dispatched two source revisions for "
                    + sourceId + ": " + existing.identity() + " and " + snapshot.identity());
        }
    }

    /** Attaches the observed source revisions to the matching input datasets of a captured lineage. */
    public QueryLineageMetadata withObservedSnapshots(String queryId, QueryLineageMetadata metadata) {
        var observations = observationsMap.get(queryId);
        if (observations == null || observations.byPhysicalSource.isEmpty()) {
            return metadata;
        }
        var inputs = metadata.inputs().stream().map(dataset -> {
            var physical = observations.logicalToPhysical.getOrDefault(dataset.name(), dataset.name());
            var snapshot = observations.byPhysicalSource.get(physical);
            return snapshot == null ? dataset : new QueryLineageMetadata.Dataset(
                    dataset.namespace(), dataset.name(), dataset.columns(), snapshot);
        }).toList();
        if (!inputs.isEmpty() && inputs.stream().allMatch(d -> d.sourceSnapshot() == null)) {
            // A revision the captured plan cannot name would publish lineage that looks complete but
            // is not, so the join miss is reported instead of dropped.
            LOG.warn("event=lineage_snapshot_join_miss queryId={} observed={} inputs={}",
                    queryId, observations.byPhysicalSource.size(), metadata.inputs().size());
        }
        return new QueryLineageMetadata(inputs, metadata.outputs());
    }

    private SourceObservations register(String queryId) {
        if (observationsMap.size() >= MAX_TRACKED_QUERIES && !observationsMap.containsKey(queryId)) {
            LOG.warn("event=lineage_registry_saturated trackedQueries={}", observationsMap.size());
        }
        return observationsMap.computeIfAbsent(queryId, key -> new SourceObservations());
    }

    private static QueryLineageMetadata metadata(List<String> sources, List<String> targets,
                                                 List<ColumnDerivation> columns) {
        var inputs = sources.stream().map(name ->
                new QueryLineageMetadata.Dataset(
                        "pangrova", name, List.of(), null)).toList();
        var outputColumns = columns.stream().map(column ->
                new QueryLineageMetadata.Column(column.outputColumn(),
                        column.sourceColumns().stream().map(source ->
                                new QueryLineageMetadata.SourceColumn(
                                        "pangrova", source.table(), source.column())).toList(),
                        column.expression())).toList();
        var outputs = targets.stream().map(name ->
                new QueryLineageMetadata.Dataset(
                        "pangrova", name, outputColumns, null)).toList();
        return new QueryLineageMetadata(inputs, outputs);
    }

    /** Releases the observed source revisions of a query whose terminal audit fact was emitted. */
    public void releaseLineage(String queryId) {
        observationsMap.remove(queryId);
    }

    /** Returns and removes captured column names for a query. */
    /** Retains the explicit result schema of a trusted query that does not recompile its output. */
    public void captureDeclaredColumnNames(String queryId, List<String> names) {
        if (names.isEmpty()) throw new IllegalArgumentException("Declared result requires output names");
        columnNamesMap.put(queryId, List.copyOf(names));
    }

    public List<String> removeColumnNames(String queryId) {
        return columnNamesMap.remove(queryId);
    }

    /** Queries whose lineage is still tracked; the registry grows only if a query misses its release. */
    int trackedQueries() {
        return observationsMap.size();
    }
}
