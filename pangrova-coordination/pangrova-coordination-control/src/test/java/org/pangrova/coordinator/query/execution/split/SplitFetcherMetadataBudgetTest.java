package org.pangrova.coordinator.query.execution.split;

import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.planner.metadata.catalog.PlanningRelationAuthority;
import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.connector.api.enums.FileGranularity;
import org.pangrova.connector.api.enums.ReadSnapshotState;
import org.pangrova.connector.api.enums.TableDeclarationEvidence;
import org.pangrova.connector.api.metadata.ConnectorMetadata;
import org.pangrova.connector.api.metadata.ConnectorSplit;
import org.pangrova.connector.api.metadata.ConnectorSplitManager;
import org.pangrova.connector.api.metadata.ConnectorSplitSource;
import org.pangrova.connector.api.metadata.Constraint;
import org.pangrova.connector.api.metadata.SplitPlanningBudget;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.ConnectorTableHandle;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.ConnectorTableReadMetadata;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.metadata.table.TableStatistics;
import org.pangrova.coordinator.generation.GeneratedBuildTestConnectors.FixedCatalogRegistry;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.catalog.CatalogHandle;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.planner.analysis.SplitSourceDescriptor;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.security.api.identity.UserIdentity;

import java.lang.reflect.Proxy;
import java.time.Instant;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.ArrayList;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Bounded metadata enrollment wiring with generated descriptors, not an SDK/backend benchmark. */
class SplitFetcherMetadataBudgetTest {
    @Test
    void durableVisitorStreamsHalfMillionMembersUnderOneDeadlineAndMetadataGrant() {
        var observed = new ArrayList<SplitPlanningBudget>();
        var sources = new ArrayList<StreamingSource>();
        var registry = registry(250_000, observed, sources);
        var budget = new SplitPlanningBudget(System.nanoTime() + TimeUnit.SECONDS.toNanos(30), 500_000,
                FileGranularity.WHOLE_OBJECT, new SplitPlanningBudget.EncodedMetadataBudget(1_000_000));
        var count = new AtomicInteger();

        SplitFetcher.visitBoundConnectorSplits(List.of(scan("a"), scan("b")), registry, Map.of(), List.of(),
                session(), budget, ignored -> count.incrementAndGet());

        assertThat(count).hasValue(500_000);
        assertThat(observed).extracting(SplitPlanningBudget::remainingSplits).containsExactly(500_000, 250_000);
        assertThat(observed).allSatisfy(value -> {
            assertThat(value.deadlineNanos()).isEqualTo(budget.deadlineNanos());
            assertThat(value.encodedMetadata()).isSameAs(budget.encodedMetadata());
            assertThat(value.fileGranularity()).isEqualTo(FileGranularity.WHOLE_OBJECT);
        });
        assertThat(budget.encodedMetadata().remainingBytes()).isEqualTo(999_998);
        assertThat(sources).allSatisfy(source -> {
            assertThat(source.closeCount).isOne();
            assertThat(source.maxRequested).isLessThanOrEqualTo(64);
        });
    }

    @Test
    void ordinaryVisitorRetainsItsOriginalStageBudget() {
        var observed = new ArrayList<SplitPlanningBudget>();
        var sources = new ArrayList<StreamingSource>();
        var registry = registry(100_001, observed, sources);
        var count = new AtomicInteger();

        assertThatThrownBy(() -> SplitFetcher.visitRawConnectorSplits(List.of(scan("a")), registry, Map.of(),
                List.of(), session(), FileGranularity.WHOLE_OBJECT, ignored -> count.incrementAndGet()))
                .isInstanceOfSatisfying(PangrovaException.class,
                        limit -> assertThat(limit.getErrorCode())
                                .isEqualTo(PangrovaErrorCode.CONNECTOR_SPLIT_LIMIT_REACHED));
        assertThat(observed).singleElement().satisfies(value -> {
            assertThat(value.remainingSplits()).isEqualTo(100_000);
            assertThat(value.encodedMetadata().remainingBytes())
                    .isEqualTo(SplitPlanningBudget.DEFAULT_MAX_ENCODED_METADATA_BYTES - 1);
        });
        assertThat(count.get()).isBetween(100_000 - 63, 100_000);
        assertThat(sources).singleElement().satisfies(source -> assertThat(source.closeCount).isOne());
    }

    private static SplitSourceDescriptor scan(String name) {
        var handle = new ConnectorTableHandle() {};
        var selected = new ConnectorReadSelection(handle,
                new ConnectorTableReadMetadata(new ConnectorTableMetadata(new SchemaTableName("db", name), List.of(), List.of(), Map.of()), TableDeclarationEvidence.EXACT),
                TableStatistics.UNKNOWN, ReadSnapshotState.SNAPSHOT, OptionalLong.of(7), "selected-" + name,
                Optional.empty(), Optional.empty(), Optional.empty());
        return new SplitSourceDescriptor(PlanningRelationAuthority.physical(new QualifiedTableName("lake", "db", name)), Constraint.EMPTY, List.of(), Optional.of(selected));
    }

    private static QuerySession session() {
        return new QuerySession("metadata-enrollment", Map.of(),
                new UserIdentity("reader", Set.of(), Map.of(), Instant.EPOCH), "tenant", Optional.empty(),
                new org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory().capture(),
                new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                java.util.Map.of(), false, java.util.OptionalLong.empty(),
                java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty());
    }

    private static FixedCatalogRegistry registry(int count, List<SplitPlanningBudget> observed,
            List<StreamingSource> sources) {
        var descriptor = new CatalogDescriptor("lake", CatalogType.CONNECTOR, "fixture", CatalogState.ACTIVE,
                Map.of(), "", Set.of("tenant"));
        var metadata = ConnectorMetadata.class.cast(Proxy.newProxyInstance(
                ConnectorMetadata.class.getClassLoader(), new Class<?>[]{ConnectorMetadata.class},
                (proxy, method, arguments) -> { throw new AssertionError(method); }));
        var manager = ConnectorSplitManager.class.cast(Proxy.newProxyInstance(
                ConnectorSplitManager.class.getClassLoader(), new Class<?>[]{ConnectorSplitManager.class},
                (proxy, method, arguments) -> {
                    assertThat(method.getName()).isEqualTo("getBoundSplits");
                    var budget = (SplitPlanningBudget) arguments[arguments.length - 1];
                    observed.add(budget);
                    assertThat(budget.encodedMetadata().reserve(1)).isOne();
                    var source = new StreamingSource(count);
                    sources.add(source);
                    return source;
                }));
        var handle = CatalogHandle.class.cast(Proxy.newProxyInstance(
                CatalogHandle.class.getClassLoader(), new Class<?>[]{CatalogHandle.class},
                (proxy, method, arguments) -> switch (method.getName()) {
                    case "getDescriptor" -> descriptor;
                    case "getState" -> CatalogState.ACTIVE;
                    case "getStorageContract" -> Optional.empty();
                    case "getMetadata" -> metadata;
                    case "getSplitManager" -> manager;
                    default -> throw new AssertionError(method);
                }));
        return new FixedCatalogRegistry(handle);
    }

    private static final class StreamingSource implements ConnectorSplitSource {
        private static final ConnectorSplit MEMBER = new ConnectorSplit() {};
        private int remaining;
        private int closeCount;
        private int maxRequested;

        StreamingSource(int count) { remaining = count; }

        @Override public List<ConnectorSplit> getNextBatch(int maxSize) {
            maxRequested = Math.max(maxRequested, maxSize);
            int amount = Math.min(maxSize, remaining);
            remaining -= amount;
            return Collections.nCopies(amount, MEMBER);
        }

        @Override public boolean isFinished() { return remaining == 0; }

        @Override public void close() { closeCount++; }
    }
}
