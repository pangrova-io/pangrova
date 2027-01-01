package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.metastore.api.ImmutableRootRef.ObjectRef;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.MaterializationDeclaration;
import org.pangrova.protocol.meta.v1.MaterializationDirectory;
import org.pangrova.protocol.meta.v1.MaterializationGeneration;
import org.pangrova.protocol.meta.v1.MaterializationHead;
import org.pangrova.protocol.meta.v1.MaterializationHistoryPage;
import org.pangrova.protocol.meta.v1.MaterializationRefreshEvent;
import org.pangrova.protocol.meta.v1.MaterializationSourceTable;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

final class MaterializationAuthorityClientTest {
    private static final Instant NOW = Instant.ofEpochSecond(300);

    @Test
    void directoryRetainsExactGenerationAndOriginalSourceIdentity() throws Exception {
        var result = MaterializationAuthorityClient.decode(directory(head()), NOW);
        assertEquals(1, result.size());
        assertEquals(new UUID(1, 2), result.get(0).generation());
        assertEquals("exact-version", result.get(0).publication().versionId());
        assertEquals("35".repeat(32), result.get(0).contentSha256());
        assertEquals(new UUID(2, 3), result.get(0).sources().get(0).tableUuid());
        assertThrows(UnsupportedOperationException.class, result::clear);
        assertThrows(UnsupportedOperationException.class, result.get(0).sources()::clear);
    }

    @Test
    void changedIdentityIncompleteHeadAndTornDirectoryFailClosed() throws Exception {
        var original = head();
        malformed(directory(original).toBuilder().clearPublicationRevision().build());
        malformed(directory(original.toBuilder().clearSuspended().build()));
        malformed(directory(original.toBuilder().clearSources().build()));
        malformed(directory(original.toBuilder().addSources(original.getSources(0)).build()));
        malformed(directory(original.toBuilder().setGenerationId(id(0, 0)).build()));
        malformed(directory(original.toBuilder().setPublishedAt(MetaWireCodec.encodeInstant(NOW.plusSeconds(1)))
                .build()));
        malformed(directory(original).toBuilder().addRows(original.toBuilder().setName("z")).build());
        malformed(directory(original).toBuilder().addRows(original.toBuilder().setGenerationId(id(3, 4))).build());
        malformed(directory(original).toBuilder().addRows(original.toBuilder().setName("a")
                .setGenerationId(id(3, 4))).build());
    }

    @Test
    void scheduleChangesRequireAnExactEpochAndBoundedPositiveTarget() throws Exception {
        var row = declaration(head());
        var initial = MaterializationDirectory.newBuilder().setPublicationRevision(5).addDeclarations(row);
        assertEquals(Optional.empty(), MaterializationAuthorityClient.declarations(
                initial.build(), NOW, List.of()).get(0).targetLagOverride());
        for (long value : List.of(1L, 10_000L, 31_536_000_000L)) {
            var directory = initial.clone().setDeclarations(0, row.toBuilder().setTargetLagOverrideMs(value)
                    .setSchedule(row.getSchedule().toBuilder().setTargetLagMs(value))).build();
            assertEquals(Optional.of(java.time.Duration.ofMillis(value)), MaterializationAuthorityClient.declarations(
                    directory, NOW, List.of()).get(0).targetLagOverride());
        }
        for (var invalid : List.of(row.toBuilder().setEpoch(0).setTargetLagOverrideMs(1),
                row.toBuilder().setTargetLagOverrideMs(0), row.toBuilder().setTargetLagOverrideMs(-1),
                row.toBuilder().setTargetLagOverrideMs(31_536_000_001L))) {
            var directory = initial.clone().setDeclarations(0, invalid).build();
            assertThrows(IllegalArgumentException.class,
                    () -> MaterializationAuthorityClient.declarations(directory, NOW, List.of()));
        }
    }

    @Test
    void declarationCannotShadowAPublishedNameOrInventStatusAcrossCuts() throws Exception {
        var published = head();
        var message = declaration(published);
        var directory = MaterializationDirectory.newBuilder().setPublicationRevision(5)
                .addDeclarations(message).build();
        var rows = MaterializationAuthorityClient.declarations(directory, NOW, List.of());
        assertEquals(1, rows.size());
        assertEquals(new UUID(7, 9), rows.get(0).incarnation());
        assertEquals(new UUID(2, 3), rows.get(0).sources().get(0).tableUuid());
        assertEquals("exact-version", rows.get(0).original().versionId());
        assertThrows(UnsupportedOperationException.class, rows::clear);
        var active = generation()
                .setGenerationId(id(11, 12)).setRevision(4).setPublishedAt(published.getPublishedAt());
        var current = directory.toBuilder().setDeclarations(0, message.toBuilder().setActive(active)
                .setSchedule(message.getSchedule().toBuilder().setLastSuccess(published.getPublishedAt()))).build();
        var generation = MaterializationAuthorityClient.declarations(current, NOW, List.of()).get(0).active();
        assertEquals(new UUID(11, 12), generation.orElseThrow().id());
        assertEquals(4, generation.orElseThrow().revision());
        for (var invalid : List.of(active.clone().setRevision(6), active.clone().clearPublishedAt(),
                active.clone().setGenerationId(message.getIncarnation()), active.clone().clearRevision(),
                active.clone().clearPhysicalTableUuid(), active.clone().clearCommitFingerprint(),
                active.clone().clearSourceHeadRevisions(), active.clone().setSourceHeadRevisions(0, 0),
                active.clone().clearMetadataLocationSha256(),active.clone().clearDefinitionCutRevision(),
                active.clone().setRefreshKind("UNKNOWN"))) {
            var broken = directory.toBuilder().setDeclarations(0, message.toBuilder().setActive(invalid)
                    .setSchedule(message.getSchedule().toBuilder().setLastSuccess(published.getPublishedAt()))).build();
            assertThrows(IllegalArgumentException.class,
                    () -> MaterializationAuthorityClient.declarations(broken, NOW, List.of()));
        }
        var heads = MaterializationAuthorityClient.decode(directory(published), NOW);
        assertThrows(IllegalArgumentException.class,
                () -> MaterializationAuthorityClient.declarations(directory, NOW, heads));
        for (var rejected : List.of(
                directory.toBuilder().setPublicationRevision(0),
                directory.toBuilder().addDeclarations(message.toBuilder().setName("z")),
                directory.toBuilder().setDeclarations(0, message.toBuilder().clearEpoch()),
                directory.toBuilder().setDeclarations(0, message.toBuilder().clearSuspended()),
                directory.toBuilder().setDeclarations(0, message.toBuilder().clearDynamicTable()),
                directory.toBuilder().setDeclarations(0, message.toBuilder().setCatalogRevision(0)),
                directory.toBuilder().setDeclarations(0, message.toBuilder().clearSchedule()),
                directory.toBuilder().setDeclarations(0, message.toBuilder().setSchedule(message.getSchedule().toBuilder().setObjectEpoch(2))),

                directory.toBuilder().setDeclarations(0, message.toBuilder().clearSources()),
                directory.toBuilder().setDeclarations(0, message.toBuilder()
                        .setUpdatedAt(MetaWireCodec.encodeInstant(NOW.plusSeconds(1)))))) {
            assertThrows(IllegalArgumentException.class,
                    () -> MaterializationAuthorityClient.declarations(rejected.build(), NOW, List.of()));
        }
    }

    @Test
    void generationDeferralsCannotTargetTheActiveHeadOrAnotherIncarnation() throws Exception {
        var at = MetaWireCodec.encodeInstant(NOW);
        var message = declaration(head()).toBuilder().setDynamicTable(false)
                .setCreatedAt(MetaWireCodec.encodeInstant(NOW.minusSeconds(3)))
                .setActive(generation().setGenerationId(id(3, 4))
                        .setRevision(4).setPublishedAt(at))
                .setSchedule(org.pangrova.protocol.meta.v1.MaterializationScheduleStatus.newBuilder()
                        .setObjectEpoch(1).setScheduleVersion(1).setPhase("SUSPENDED").setLastSuccess(at)).build();
        var directory = MaterializationDirectory.newBuilder().setPublicationRevision(5)
                .addDeclarations(message).build();
        var visible = MaterializationAuthorityClient.declarations(directory, NOW, List.of());
        var selected = new MaterializationAuthorityClient.HistorySelection(Optional.of(visible.get(0).name()), 2,
                org.pangrova.protocol.meta.v1.MaterializationHistoryRequest.Kind.GC);
        var row = org.pangrova.protocol.meta.v1.MaterializationGcEvent.newBuilder()
                .setIncarnation(message.getIncarnation()).setGenerationId(id(1, 2)).setEntryId(id(1, 2))
                .setState("PENDING").setDecision("DEFER").setEvidence("retention pending")
                .setCreatedAt(at).setUpdatedAt(at).build();
        var page = MaterializationHistoryPage.newBuilder().setSelection(selected.request()).addGcEntries(row).build();
        var reply = directory.toBuilder().setHistory(page).build();
        var records = MaterializationAuthorityClient.gcHistory(reply, selected, visible, NOW);
        assertEquals(new UUID(1, 2), records.get(0).generationId());
        var later = NOW.plusSeconds(86400);
        for (String state : List.of("PENDING", "APPLIED")) {
            var collection = row.toBuilder().setDecision("COLLECT").setState(state)
                    .setEvidence("retired metadata only").setUpdatedAt(MetaWireCodec.encodeInstant(later));
            var observed = reply.toBuilder().setHistory(page.toBuilder().setGcEntries(0, collection)).build();
            var history = MaterializationAuthorityClient.gcHistory(observed, selected, visible, later);
            assertEquals(state, history.get(0).state());
            assertEquals("COLLECT", history.get(0).decision());
            assertEquals(NOW, history.get(0).created());
            assertEquals(later, history.get(0).updated());
            assertThrows(IllegalArgumentException.class,
                    () -> MaterializationAuthorityClient.gcHistory(observed, selected, visible, NOW));
        }
        for (var changed : List.of(row.toBuilder().setEntryId(id(3, 4)).setGenerationId(id(3, 4)),
                row.toBuilder().setIncarnation(id(3, 4)), row.toBuilder().setDecision("COLLECT"),
                row.toBuilder().setState("APPLIED"), row.toBuilder().clearEvidence())) {
            var invalid = reply.toBuilder().setHistory(page.toBuilder().setGcEntries(0, changed)).build();
            assertThrows(IllegalArgumentException.class,
                    () -> MaterializationAuthorityClient.gcHistory(invalid, selected, visible, NOW));
        }
    }

    @Test
    void refreshHistoryKeepsPublishedPredecessorsAndUnsignedAttemptOrder() throws Exception {
        var at = MetaWireCodec.encodeInstant(NOW);
        var message = declaration(head()).toBuilder().setDynamicTable(false)
                .setCreatedAt(MetaWireCodec.encodeInstant(NOW.minusSeconds(3)))
                .setActive(generation().setGenerationId(id(Long.MIN_VALUE, 1))
                        .setRevision(4).setPublishedAt(at))
                .setSchedule(org.pangrova.protocol.meta.v1.MaterializationScheduleStatus.newBuilder()
                        .setObjectEpoch(1).setScheduleVersion(1).setPhase("SUSPENDED").setLastSuccess(at)).build();
        var directory = MaterializationDirectory.newBuilder().setPublicationRevision(5)
                .addDeclarations(message).build();
        var declarations = MaterializationAuthorityClient.declarations(directory, NOW, List.of());
        var selected = new MaterializationAuthorityClient.HistorySelection(
                Optional.of(declarations.get(0).name()), 3,
                org.pangrova.protocol.meta.v1.MaterializationHistoryRequest.Kind.REFRESH);
        var current = MaterializationRefreshEvent.newBuilder().setIncarnation(message.getIncarnation())
                .setDefinitionRevision(1).setRefreshKind("FULL").setTrigger("MANUAL").setState("PUBLISHED")
                .setAttemptId(message.getActive().getGenerationId()).setDefiner("owner").setRequesting("owner")
                .setCreatedAt(MetaWireCodec.encodeInstant(NOW.minusSeconds(1))).setUpdatedAt(at).build();
        var prior = current.toBuilder().setAttemptId(id(1, 3)).setUpdatedAt(current.getCreatedAt()).build();
        var building = prior.toBuilder().setAttemptId(id(1, 2)).setState("BUILDING").build();
        var scope = new MaterializationAuthorityClient.Scope("tenant", "owner", 7, 0);
        var page = MaterializationHistoryPage.newBuilder().setSelection(selected.request())
                .addRefreshes(current).addRefreshes(prior).addRefreshes(building).build();
        var reply = directory.toBuilder().setHistory(page).build();
        var rows = MaterializationAuthorityClient.refreshHistory(reply, scope, selected, declarations, NOW);
        assertEquals(List.of(new UUID(Long.MIN_VALUE, 1), new UUID(1, 3), new UUID(1, 2)),
                rows.stream().map(MaterializationAuthorityClient.Refresh::attemptId).toList());
        assertEquals("BUILDING", rows.get(2).state());
        var incremental=prior.toBuilder().setRefreshKind("INCREMENTAL_APPEND_ONLY").build();
        assertEquals("INCREMENTAL_APPEND_ONLY",MaterializationAuthorityClient.refreshHistory(
                directory.toBuilder().setHistory(page.toBuilder().setRefreshes(1,incremental)).build(),
                scope,selected,declarations,NOW).get(1).refreshKind());
        assertThrows(IllegalArgumentException.class,()->MaterializationAuthorityClient.refreshHistory(
                directory.toBuilder().setHistory(page.toBuilder().setRefreshes(0,current.toBuilder()
                        .setRefreshKind("INCREMENTAL_APPEND_ONLY"))).build(),scope,selected,declarations,NOW));

        assertEquals(declarations.get(0), rows.get(0).declaration());
        assertThrows(UnsupportedOperationException.class, rows::clear);

        var all = new MaterializationAuthorityClient.HistorySelection(Optional.empty(), 3,
                org.pangrova.protocol.meta.v1.MaterializationHistoryRequest.Kind.REFRESH);
        for (var invalid : List.of(page.toBuilder().clearSelection(),
                page.toBuilder().setSelection(all.request()),
                page.toBuilder().setRefreshes(0, prior).setRefreshes(1, current),
                page.toBuilder().setRefreshes(1, building), page.toBuilder().addRefreshes(building),
                page.toBuilder().setRefreshes(0, current.toBuilder().setState("BUILDING")),
                page.toBuilder().setRefreshes(0, current.toBuilder().setIncarnation(id(7, 10))),
                page.toBuilder().setRefreshes(0, current.toBuilder().setDefinitionRevision(2)),
                page.toBuilder().setRefreshes(0, current.toBuilder().setRequesting("other")),
                page.toBuilder().setRefreshes(0, current.toBuilder().setDefiner("other")),
                page.toBuilder().setRefreshes(0, current.toBuilder().setErrorCode("wrong")),
                page.toBuilder().setRefreshes(0, current.toBuilder().setUpdatedAt(current.getCreatedAt())),
                page.toBuilder().setRefreshes(0, current.toBuilder()
                        .setCreatedAt(MetaWireCodec.encodeInstant(NOW.plusSeconds(1)))))) {
            var broken = directory.toBuilder().setHistory(invalid).build();
            assertThrows(IllegalArgumentException.class, () ->
                    MaterializationAuthorityClient.refreshHistory(broken, scope, selected, declarations, NOW));
        }
    }

    private static MaterializationGeneration.Builder generation() {
        return MaterializationGeneration.newBuilder().setRefreshKind("FULL").setDefinitionCutRevision(1)
                .setPhysicalTableUuid(id(91, 3))
                .setCommitFingerprint(ByteString.copyFrom(java.util.HexFormat.of().parseHex("33".repeat(32))))
                .setMetadataLocationSha256(ByteString.copyFrom(java.util.HexFormat.of().parseHex("45".repeat(32))))
                .addSourceHeadRevisions(7);
    }

    private static MaterializationDeclaration declaration(MaterializationHead published) {
        return MaterializationDeclaration.newBuilder()
                .setCatalog(published.getCatalog()).setCatalogIncarnation(published.getCatalogIncarnation())
                .setCatalogRevision(2).setSchema(published.getSchema()).setName(published.getName())
                .setIncarnation(id(7, 9)).setEpoch(1).setDynamicTable(true).setSuspended(true)
                .setSchedule(org.pangrova.protocol.meta.v1.MaterializationScheduleStatus.newBuilder()
                        .setObjectEpoch(1).setScheduleVersion(1).setPhase("SUSPENDED"))
                .setCreatedAt(published.getPublishedAt()).setUpdatedAt(published.getPublishedAt())
                .setCanonicalDefinitionRef(published.getCanonicalPublicationRef())
                .addAllSources(published.getSourcesList()).build();
    }

    private static void malformed(MaterializationDirectory reply) {
        assertThrows(IllegalArgumentException.class, () -> MaterializationAuthorityClient.decode(reply, NOW));
    }

    private static MaterializationDirectory directory(MaterializationHead row) {
        return MaterializationDirectory.newBuilder().setPublicationRevision(3).addRows(row).build();
    }

    private static ByteString id(long most, long least) {
        return ByteString.copyFrom(java.nio.ByteBuffer.allocate(16).putLong(most).putLong(least).array());
    }

    static MaterializationHead head() throws Exception {
        var original = new ExactObjectRevision(StorageType.S3, "77".repeat(32), "private/publication",
                "exact-version", 128);
        var buffer = new ByteArrayOutputStream();
        try (var out = new DataOutputStream(buffer)) {
            ImmutableRootRefCodec.writeObject(out, new ObjectRef(original, "35".repeat(32)));
        }
        return MaterializationHead.newBuilder().setCatalog("lake").setCatalogIncarnation("lake-1")
                .setName("revenue").setSchema("sales").setGenerationId(id(1, 2)).setDefinitionRevision(1)
                .setPublishedAt(MetaWireCodec.encodeInstant(NOW)).setSuspended(false)
                .setCanonicalPublicationRef(ByteString.copyFrom(buffer.toByteArray()))
                .addSources(MaterializationSourceTable.newBuilder().setCatalog("lake")
                        .setCatalogIncarnation("lake-1").setSchema("raw").setTable("orders").setTableUuid(id(2, 3)))
                .build();
    }
}
