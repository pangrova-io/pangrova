package org.pangrova.coordinator.file.importing;

import org.pangrova.common.enums.StagePublicationMode;

import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.StageSourceSelection;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.FileColumnDeclaration;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.file.api.importing.StageImportManifest;
import org.pangrova.file.api.importing.StageImportRows;
import org.pangrova.filesystem.api.blob.BlobObjectId;
import org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory;
import org.pangrova.parser.api.ast.InsertStatement;
import org.pangrova.parser.syntax.AntlrSqlParser;
import org.pangrova.persistence.file.api.importing.StageImportJobStore;
import org.pangrova.persistence.file.api.importing.StageImportStore;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.security.api.exception.AccessDeniedException;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.types.enums.PangrovaType;
import org.pangrova.types.mapping.PangrovaTypeConverter;

import java.lang.reflect.Proxy;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Existing child admission consumes canonical typed FILE evidence, not an isolated property string. */
class StageImportFileDeclarationTest {
    private static final String FILE = FileColumnDeclaration.COLUMN_PREFIX;
    private static final String STORAGE = FileColumnDeclaration.STORAGE_PREFIX;
    private static final UserIdentity USER = new UserIdentity("alice", Set.of(), Map.of("tenant_id", "tenant"),
            Instant.EPOCH);
    private static final SchemaTableName NAME = new SchemaTableName("db", "corpus");

    @Test
    void exactAdmittedChildRequiresTheSameCanonicalManagedDeclarationAndMimePolicy() {
        var fixture = fixture();
        var file = new ConnectorTableMetadata.Column("payload", PangrovaType.STRUCT, OptionalInt.empty(),
                PangrovaTypeConverter.fromSqlTypeName("FILE"));
        var managed = Map.of(FILE + "payload", "true", STORAGE + "payload", "MANAGED");
        fixture.admit(metadata(file, managed));
        assertThatThrownBy(() -> fixture.admit(metadata(file, Map.of())))
                .isInstanceOf(AccessDeniedException.class);
        assertThatThrownBy(() -> fixture.admit(metadata(file, Map.of(FILE + "payload", "true"))))
                .isInstanceOf(AccessDeniedException.class);
        assertThatThrownBy(() -> fixture.admit(metadata(
                new ConnectorTableMetadata.Column("payload", PangrovaType.BIGINT), managed)))
                .isInstanceOf(AccessDeniedException.class);
        assertThatThrownBy(() -> fixture.admit(metadata(
                new ConnectorTableMetadata.Column("payload", PangrovaType.STRUCT), managed)))
                .isInstanceOf(AccessDeniedException.class);
        assertThatThrownBy(() -> fixture.admit(metadata(file, Map.of(FILE + "payload", "true",
                STORAGE + "payload", "MANAGED", "pangrova.file.allowed_types", "application/pdf"))))
                .isInstanceOf(AccessDeniedException.class);
    }

    @Test
    void originalStageAcceptanceRejectsAnotherRequestOrStatement() {
        var original = fixture();
        var permit = original.admission().requireCurrent(original.session());
        assertThat(permit).isEqualTo(original.session().stageImportWrite().orElseThrow());
        original.admission().requireOriginal(original.session(), original.sql(), original.request());
        assertThatThrownBy(() -> original.admission().requireOriginal(original.session(),
                original.sql() + " ", original.request())).isInstanceOf(AccessDeniedException.class);
        var other = fixture();
        assertThatThrownBy(() -> original.admission().requireOriginal(original.session(),
                original.sql(), other.request())).isInstanceOf(AccessDeniedException.class);
        assertThatThrownBy(() -> original.admission().requireCurrent(other.session()))
                .isInstanceOf(AccessDeniedException.class);
    }

    private static ConnectorTableMetadata metadata(ConnectorTableMetadata.Column column,
            Map<String, String> properties) {
        return new ConnectorTableMetadata(NAME, List.of(column.name()), List.of(column), properties);
    }

    private static Fixture fixture() {
        var destination = new StageImportJobStore.Destination("table-id",
                new StageImportRows.Target("lake", "db", "corpus", "payload"), "physical",
                "catalog-incarnation", 1, 0);
        var submission = new StageImportJobStore.Submission(UUID.randomUUID(), "tenant", "alice",
                UUID.randomUUID(), Instant.EPOCH, "profile", UUID.randomUUID(), 1, destination,
                "b".repeat(64), StagePublicationMode.GOVERNED_CONTENT, StageSourceSelection.discoverCurrent(List.of("a.png")));
        var source = new StageImportManifest.Source("a.png", "version", "etag", 7);
        var manifest = submission.manifest(Instant.EPOCH, List.of(source));
        var object = new BlobObjectId(Sha256Digests.sha256Hex("tenant"), "c".repeat(64), source.sizeBytes());
        var receipt = new StageImportManifest.CopyReceipt(source.sha256(), object,
                submission.backendSha256(), "image/png");
        var verified = new StageImportManifest.VerifiedCopy(receipt, "pangrova-blob://v2/"
                + object.tenantScope() + "/" + "d".repeat(64) + "/" + object.checksum());
        var joined = Set.of(source.sha256());
        var plan = StageImportRows.plan(manifest, List.of(verified), joined, destination.target());
        var binding = new StageImportStore.StageWriteIntent(plan.childExecutionId(), destination.tableId(),
                "lake", "db", "corpus", "payload", destination.physicalTableId(), destination.catalogIncarnation(),
                1, 0, plan.rowManifestSha256(), plan.sqlSha256(), plan.expectedRows());
        var job = new StageImportJobStore.Job(submission, List.of(source), Optional.of(manifest),
                false, true, Optional.empty());
        var state = new StageImportStore.State(manifest, List.of(receipt), List.of(verified), joined,
                Optional.of(binding), Optional.empty(), false);
        var admission = new StageImportWriteAdmission(port(StageImportJobStore.class, "owned", job),
                port(StageImportStore.class, "read", state), port(StageImportJobService.Authority.class, "current", USER));
        var parent = new ExecutionAnchor(submission.executionId(), "owner", "incarnation", 1,
                Instant.EPOCH, Instant.EPOCH.plusSeconds(60));
        var session = new QuerySession(plan.childExecutionId(), Map.of(), USER, "tenant", Optional.empty(),
                new OtelExecutionTraceContextFactory().capture(),
                new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                java.util.Map.of(), false, java.util.OptionalLong.empty(),
                java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty()).withStageImportWrite(
                        StageImportWriteAdmission.permit(binding, manifest.importId(), manifest.sha256(), parent));
        var request = StageImportChildWriter.original(manifest, plan.childExecutionId(), plan.sqlSha256(),
                plan.rowManifestSha256());
        return new Fixture(admission, session, plan.sql(), (InsertStatement) new AntlrSqlParser().parse(plan.sql()),
                request);
    }

    private record Fixture(StageImportWriteAdmission admission, QuerySession session, String sql,
                           InsertStatement statement, org.pangrova.query.api.journal.QueryAcceptanceRequest request) {
        void admit(ConnectorTableMetadata metadata) { admission.require(session, sql, statement, metadata); }
    }

    /** Controlled existing authority ports for a unit test; no real managed writer is admitted. */
    private static <T> T port(Class<T> type, String methodName, Object result) {
        return type.cast(Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[]{type},
                (proxy, method, args) -> {
                    if (!method.getName().equals(methodName)) throw new AssertionError("Unexpected fixture operation");
                    return result;
                }));
    }
}
