package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat;
import org.pangrova.connector.api.metadata.ManagedTableCatalogAuthority.Actor;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.metastore.client.ManagedIcebergCatalogIntentCodec;
import org.pangrova.metastore.client.ManagedIcebergCatalogIntentCodec.DdlPermit;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.query.dispatch.StatementExecutionContext;
import org.pangrova.server.coordinator.bootstrap.MetaQueryJournalPublisher.InitialQueryEvent;

import java.time.Instant;
import java.util.HexFormat;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiFunction;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataObject;
import org.pangrova.metastore.client.ManagedIcebergCatalogIntentCodec.CreateTable;
import org.pangrova.metastore.client.ManagedIcebergCatalogIntentCodec.GeneratedColumns;
import org.pangrova.metastore.client.ManagedIcebergCatalogIntentCodec.GeneratedHead;
import org.pangrova.planner.metadata.TableDeclarationCompiler;

/** A query-scoped capability. The SDK can bind only the exact target of this admitted CREATE. */
final class MetaIcebergCreation {
    private final StatementExecutionContext context;
    private final InitialQueryEvent binding;
    private final QualifiedTableName target;
    private final CoordinatorMetaCatalogAuthority.Access access;
    private final Optional<GeneratedColumns> generated;
    private final BiFunction<String, String, MetadataObject> capture;
    @FunctionalInterface
    interface OriginalOutput {
        MetadataObject create(String root, String uri, byte[] bytes,
                java.util.function.Function<org.pangrova.metastore.client.TransferTarget,
                        org.pangrova.metastore.client.OrdinaryIcebergSeedClient.Intent> authorize,
                Instant deadline, Runnable requireCurrent);
    }
    private final OriginalOutput output;
    private final java.util.concurrent.atomic.AtomicBoolean writing = new java.util.concurrent.atomic.AtomicBoolean();
    private final AtomicReference<CreateTable> issued = new AtomicReference<>();

    MetaIcebergCreation(StatementExecutionContext context, InitialQueryEvent binding, QualifiedTableName target,
            CoordinatorMetaCatalogAuthority.Access access, Optional<GeneratedColumns> generated,
            BiFunction<String, String, MetadataObject> capture, OriginalOutput output) {
        this.context = context;
        this.binding = binding;
        this.target = target;
        this.access = access;
        this.generated = generated;
        this.capture = capture;
        this.output = output;
    }

    StatementExecutionContext context() { return context; }
    InitialQueryEvent binding() { return binding; }
    QualifiedTableName target() { return target; }
    CoordinatorMetaCatalogAuthority.Access access() { return access; }

    boolean requiresOrdinaryOrigin(Actor actor, String catalog, String schema, String table, String root, int format) {
        requireTarget(actor, catalog, schema, table);
        return generated.isEmpty() && format == 2 && (root.startsWith("s3://") || root.startsWith("oss://"));
    }

    CreateTable prepareOrdinary(Actor actor, String catalog, String schema, String table, UUID uuid,
                                String incarnation, long catalogRevision, String root, String uri, byte[] sdkBytes, java.util.Map<Integer,String> sdkFields) {
        if (!requiresOrdinaryOrigin(actor, catalog, schema, table, root, 2) || !writing.compareAndSet(false, true)) {
            throw new SecurityException("Missing original ordinary Iceberg CREATE");
        }
        if (sdkBytes.length == 0 || sdkBytes.length > ExternalTableMetadataFormat.MAX_OBSERVATION_BYTES) {
            throw new IllegalArgumentException("Invalid empty Iceberg SDK metadata byte count");
        }
        var deadline = binding.admissionExpiry().isBefore(binding.owner().anchor().expiresAt())
                ? binding.admissionExpiry() : binding.owner().anchor().expiresAt();
        access.workflow().limit(deadline);
        var fields=java.util.Map.copyOf(sdkFields);
        var original = output.create(root, uri, sdkBytes.clone(), transferTarget -> {
            var prepared = new ManagedIcebergCatalogIntentCodec.Intent(binding.owner().coordinatorCertificate(),
                    actor.tenant(), actor.principal(), catalog, incarnation, catalogRevision,
                    new CreateTable(schema, table, uuid, root, uri, 2, Optional.of(new DdlPermit(
                            binding.owner(), binding.acceptanceSha256(), access.revision(), Optional.empty()))));
            var seed = new org.pangrova.metastore.client.OrdinaryIcebergSeedClient.Intent(prepared, transferTarget, fields);
            CoordinatorMetaSqlSessionAdmission.attestIcebergSeed(context.session().sqlSessionAdmission().orElseThrow(),
                    access.runtime().sourceIssuerAuthority(), seed, deadline, access.workflow());
            return seed;
        }, deadline, this::requireOriginal);
        requireTarget(actor, catalog, schema, table);
        var publication = MetaIcebergOriginals.decoder().publication(uuid, root, original, Optional.empty());
        if (!fields.equals(publication.fields()) || publication.snapshot().isPresent() || publication.sequence() != 0
                || TableDeclarationCompiler.generatedDeclaration(publication.properties()).isPresent()) {
            throw new SecurityException("Not the requested empty ordinary Iceberg declaration");
        }
        var metadata = original.receipt();
        var head = new ManagedIcebergCatalogIntentCodec.OrdinaryInitial(
                new org.pangrova.metastore.api.ImmutableRootRef.ObjectRef(metadata.revision(), metadata.sha256()),
                publication.fields());
        var permit = new DdlPermit(binding.owner(), binding.acceptanceSha256(), access.revision(),
                Optional.empty(), Optional.of(head));
        var action = new CreateTable(schema, table, uuid, root, uri, 2, Optional.of(permit));
        if (!issued.compareAndSet(null, action)) throw new SecurityException("Iceberg CREATE was already prepared");
        return action;
    }

    CreateTable prepare(Actor actor, String catalog, String schema, String table,
            UUID uuid, String root, String uri, int format) {
        requireTarget(actor, catalog, schema, table);
        if (requiresOrdinaryOrigin(actor, catalog, schema, table, root, format)) {
            throw new SecurityException("Ordinary Iceberg CREATE requires the SDK output and its original PUT");
        }
        var head = generated.map(columns -> {
            var bytes = capture.apply(root, uri);
            var publication = MetaIcebergOriginals.decoder().publication(uuid, root, bytes, Optional.empty());
            var declaration = TableDeclarationCompiler
                    .generatedDeclaration(publication.properties()).orElseThrow();
            if (!columns.declaration().equals(declaration.sha256())) {
                throw new SecurityException("Generated Iceberg CREATE differs from its SDK declaration");
            }
            return new GeneratedHead(columns, bytes.receipt().revision(),
                    bytes.receipt().sha256(), publication.snapshot(), publication.sequence());
        });
        var permit = new DdlPermit(binding.owner(), binding.acceptanceSha256(), access.revision(), head);
        var action = new CreateTable(schema, table, uuid, root, uri, format, Optional.of(permit));
        if (!issued.compareAndSet(null, action)) throw new SecurityException("Iceberg CREATE was already prepared");
        return action;
    }

    private void requireTarget(Actor actor, String catalog, String schema, String table) {
        if (actor.publication() != null || !binding.subject().tenant().equals(actor.tenant())
                || !binding.subject().principal().equals(actor.principal()) || !target.catalog().equals(catalog)
                || !target.schema().equals(schema) || !target.table().equals(table)) {
            throw new SecurityException("Iceberg CREATE target or actor changed");
        }
        requireOriginal();
    }

    ByteString attest(ManagedIcebergCatalogIntentCodec.Intent intent, Instant deadline, MetaCallDeadline workflow) {
        if (!(intent.action() instanceof CreateTable create) || !create.equals(issued.get())) {
            throw new SecurityException("Only the original Iceberg CREATE can publish this binding");
        }
        requireTarget(new Actor(intent.tenant(), intent.principal()), intent.catalog(),
                create.namespace(), create.table());
        var end = binding.admissionExpiry().isBefore(deadline) ? binding.admissionExpiry() : deadline;
        if (binding.owner().anchor().expiresAt().isBefore(end)) end = binding.owner().anchor().expiresAt();
        workflow.limit(end);
        CoordinatorMetaSqlSessionAdmission.attestIcebergDdl(context.session().sqlSessionAdmission().orElseThrow(),
                access.runtime().sourceIssuerAuthority(), intent, end, workflow);
        requireOriginal();
        return ByteString.copyFrom(HexFormat.of().parseHex(Sha256Digests.sha256Hex(
                "PANGROVA-META-ORIGINAL-ICEBERG-CREATE-OP-V17\0" + context.queryId())));
    }

    private void requireOriginal() {
        access.requireLive();
        if (!binding.equals(CoordinatorMetaSqlSessionAdmission.requireDdl(context))) {
            throw new SecurityException("Iceberg CREATE admission changed");
        }
    }
}
