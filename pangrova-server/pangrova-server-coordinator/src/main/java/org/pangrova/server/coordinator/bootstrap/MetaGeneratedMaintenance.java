package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import org.pangrova.connector.api.commit.WriteDeclarationSnapshot;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.coordinator.ai.embedding.GeneratedAppendCompiler;
import org.pangrova.coordinator.ai.embedding.GeneratedValueRetainedSource;
import org.pangrova.persistence.generation.api.generatedvalue.GeneratedValueSnapshotPin;
import org.pangrova.coordinator.generation.source.GeneratedValueSourceEvidence;
import org.pangrova.coordinator.metadata.RetainedCatalogDeployment;
import org.pangrova.coordinator.task.ConnectorMetadataCompilation;
import org.pangrova.generation.codec.column.GeneratedColumnMetadataCodec;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.metastore.client.GeneratedWorkReader;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.protocol.v2.GeneratedColumnSet;

import java.io.IOException;
import java.time.Instant;
import java.util.Map;
import java.util.Optional;
import java.util.function.Supplier;

/** The current maintenance holder discovers the original INSERT redo; foreground notifications are not durable work. */
final class MetaGeneratedMaintenance {
    private final Supplier<CoordinatorMetaRuntime> runtime;
    private final MetaQueryJournalPublisher journal;
    private final CatalogRegistry catalogs;
    private final GeneratedAppendCompiler compiler;
    private final MetaGeneratedBuilds builds;
    private final MetaGeneratedOutputs outputs;

    MetaGeneratedMaintenance(Supplier<CoordinatorMetaRuntime> runtime, MetaQueryJournalPublisher journal,
            CatalogRegistry catalogs, GeneratedAppendCompiler compiler, MetaGeneratedBuilds builds,
            MetaGeneratedOutputs outputs) {
        this.runtime = java.util.Objects.requireNonNull(runtime);
        this.journal = java.util.Objects.requireNonNull(journal);
        this.catalogs = java.util.Objects.requireNonNull(catalogs);
        this.compiler = java.util.Objects.requireNonNull(compiler);
        this.builds = java.util.Objects.requireNonNull(builds);
        this.outputs = java.util.Objects.requireNonNull(outputs);
    }

    /** Re-open from an empty token on a new owner or expired cursor. Never remember a tenant as a grant. */
    org.pangrova.metastore.api.MetadataPage<String,ByteString> activeTenants(Optional<ByteString> after,
            Instant end, MetaCallDeadline workflow) throws IOException {
        var term = builds.term(end, workflow);
        return runtime.get().generatedPublication().work().activeTenants(term.getHolder(), term.getEpoch(),
                after, end, workflow);
    }

    /** One bounded scheduling turn. Each item is reread through the elected holder; a later term starts its own scan. */
    record Batch(Optional<ByteString> next, Map<String, String> blocked) {}

    Batch page(String tenant, Optional<ByteString> after, Instant end, MetaCallDeadline wf)
            throws IOException {
        var active = runtime.get();
        var scope = builds.scope(tenant, end, wf);
        var reader = active.generatedPublication().work();
        var page = reader.discover(scope, after, end, wf);
        var blocked = new java.util.LinkedHashMap<String, String>();
        for (var work : page.rows()) {
            if (work.publication().filter(p -> p.state() == GeneratedWorkReader.State.PUBLISHED).isPresent()) continue;
            try {
                advance(scope, work.query(), end, wf);
            } catch (IOException | RuntimeException unavailable) {
                blocked.put(work.query(), unavailable.getClass().getSimpleName());
            }
        }
        if (!scope.equals(builds.scope(tenant, end, wf))) throw new IOException("Generated maintenance holder replaced");
        return new Batch(page.next(), Map.copyOf(blocked));
    }

    enum Progress { ADMITTED, AWAITING_NATIVE, PUBLISHED, CANCELLED }

    Progress advance(GeneratedWorkReader.Scope scope, String query, Instant end, MetaCallDeadline wf) throws IOException {
        var active = runtime.get();
        if (!scope.equals(builds.scope(scope.tenant(), end, wf))) throw new IOException("Generated maintenance term changed");
        var reader = active.generatedPublication().work();
        var work = reader.original(scope, query, end, wf);
        var write = journal.generatedWrite(reader, scope, query, end, wf);
        var head = work.source();
        var table = new QualifiedTableName(head.catalog(), head.schema(), head.table());
        var session = new Session(table, work.principal(), work.tenant());
        String snapshot = Long.toString(head.snapshot());
        Selection fixed;
        try (var tx = new ConnectorMetadataCompilation()) {
            fixed = tx.execute(session, scoped -> {
                var deployment = RetainedCatalogDeployment.open(catalogs, head.catalog(), work.tenant());
                var descriptor = deployment.descriptor();
                if (!head.incarnation().equals(descriptor.incarnationId()) || head.revision() != descriptor.revision()) {
                    throw new SecurityException("Generated catalog differs from original INSERT incarnation/revision");
                }
                var metadata = deployment.queryCatalog(scoped).metadata();
                var selected = GeneratedValueSourceEvidence.select(table, snapshot, scoped, metadata);
                var original = selected.read().declaration().requireExactDeclaration();
                var columns = GeneratedColumnMetadataCodec.decode(original.properties());
                var declaration = WriteDeclarationSnapshot.capture(table, original, columns.toByteArray(), true);
                if (!declaration.equals(write.authorizationReceipt().declaration())
                        || !head.uuid().toString().equals(selected.evidence().schema().tableIdentity().formatTableUuid())
                        || !work.declaration().equals(org.pangrova.common.crypto.Sha256Digests.sha256Hex(columns.toByteArray()))) {
                    throw new SecurityException("Original generated definition or SDK snapshot changed");
                }
                deployment.verifyCurrent();
                return new Selection(columns, GeneratedValueRetainedSource.source(write, deployment, selected));
            });
        }
        var definitions = fixed.definitions();
        boolean missing = false, pending = false, cancelled = false;
        for (var column : definitions.getDefinitionsList()) {
            var target = active.generationJobs().generatedTarget(work, column.getTargetColumn(), end, wf);
            if (target.isEmpty()) missing = true;
            else if (target.orElseThrow().cancelled().isPresent()) {
                cancelled = true;
                builds.releaseCancelled(scope, work, fixed.source(), definitions, column.getTargetColumn(),
                        target.orElseThrow(), end, wf);
            }
            else if (target.orElseThrow().publication().isEmpty()) pending = true;
        }
        if (cancelled) return Progress.CANCELLED;
        if (missing) {
            compiler.submitCommitted(write, definitions, table, snapshot, session);
            return Progress.ADMITTED;
        }
        if (pending) return Progress.AWAITING_NATIVE;
        outputs.publish(scope, write, definitions, end, wf);
        return Progress.PUBLISHED;
    }

    private record Selection(GeneratedColumnSet definitions, GeneratedValueSnapshotPin.Source source) {}

    private record Session(QualifiedTableName table, String principal, String tenant) implements ConnectorSession {
        @Override public Optional<org.pangrova.connector.api.query.ConnectorQueryAuthority> getQueryAuthority() {
            return Optional.empty();
        }
        @Override public String getUser() { return principal; }
        @Override public Optional<String> getCatalog() { return Optional.of(table.catalog()); }
        @Override public Optional<String> getSchema() { return Optional.of(table.schema()); }
        @Override public Map<String,String> getProperties() { return Map.of("tenant_id",tenant); }
    }
}
