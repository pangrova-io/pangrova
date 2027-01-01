package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import org.pangrova.connector.api.enums.ConnectorFormat;
import org.pangrova.connector.api.enums.ConnectorRole;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceTableState;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.runtime.lifecycle.ConnectorPluginInventory;
import org.pangrova.coordinator.metadata.NativeDatasetControlClient;
import org.pangrova.coordinator.metadata.OrdinaryPublicationStorage;
import org.pangrova.coordinator.metadata.WorkerNativeDatasetControl;
import org.pangrova.coordinator.query.session.SessionContextConverter;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metastore.client.LanceDeclarationClient;
import org.pangrova.metastore.client.SourcePublicationIntentCodec.SourceIdentity;
import org.pangrova.protocol.catalog.ConnectorServiceContracts;
import org.pangrova.protocol.catalog.LanceDeclarationFormat;
import org.pangrova.query.dispatch.StatementExecutionContext;
import org.pangrova.server.coordinator.bootstrap.MetaQueryJournalPublisher.InitialQueryEvent;
import org.pangrova.server.coordinator.bootstrap.catalog.MetaCatalogDeploymentProjection;

import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.function.Function;
import java.util.function.Supplier;

/** A pure schema observation precedes one authorized declaration. No table files are created by this command. */
record MetaLanceCreation(MetaCatalogDeploymentProjection catalogs, Optional<Path> plugins,
        Supplier<List<WorkerInfo>> active, Supplier<NativeDatasetControlClient> controls) {
    static <T> T installed(Optional<Path> plugins, Function<LanceDeclarationFormat, T> action) {
        try (var inventory = ConnectorPluginInventory.open(MetaLanceCreation.class.getClassLoader(),
                ConnectorRole.COORDINATOR, plugins, ConnectorServiceContracts.INSTANCE);
                var lease = inventory.acquireService(ConnectorFormat.LANCE.connectorId(), LanceDeclarationFormat.class)
                        .orElseThrow(() -> new IllegalStateException("Lance declaration format is not installed"))) {
            return lease.call(action);
        }
    }

    void publish(StatementExecutionContext context, InitialQueryEvent binding, CatalogDescriptor descriptor,
            CoordinatorMetaCatalogAuthority.Access access, ConnectorTableMetadata definition) {
        var deployment = new SourceCatalogDeployment(descriptor.name(), descriptor.incarnationId(),
                descriptor.revision());
        requireCurrent(context, binding, deployment, descriptor, access);
        var deadline = earlier(access.deadline(), earlier(binding.admissionExpiry(), binding.owner().anchor().expiresAt()));
        access.workflow().limit(deadline);
        var id = LanceDeclarationClient.physicalId(context.queryId(), binding.acceptanceSha256());
        var warehouse = descriptor.properties().get("warehouse");
        if (warehouse == null || warehouse.isBlank()) throw new IllegalArgumentException("Missing Lance warehouse");
        var uri = warehouse.replaceAll("/+$", "") + "/" + id + ".lance";
        var scope = OrdinaryPublicationStorage.declarationScope(descriptor, uri);
        var source = new SourceIdentity(access.tenant(), descriptor.name(), definition.table().schema(),
                definition.table().table(), id, uri, deployment.incarnation(), 1, deployment.revision(), scope);
        var runtime = access.runtime();
        var schema = new LanceDeclarationClient.Name(access.tenant(), binding.subject().principal(),
                access.revision(), descriptor.name(), descriptor.incarnationId(), descriptor.revision(),
                definition.table().schema(), "");
        var parent = runtime.sourcePublicationAuthority().lanceNamespaces().inspect(runtime.sourceActor(deadline),
                schema, org.pangrova.protocol.meta.v1.ReadLanceNamespaceRequest.Purpose.CREATE_TABLE, deadline,
                access.workflow());
        if (!parent.live() && parent.generation() != 0) {
            throw new IllegalStateException("Dropped Lance schema requires explicit creation");
        }
        var event = org.pangrova.common.enums.CdcTargetKind.fromProperties(definition.properties())
                == org.pangrova.common.enums.CdcTargetKind.EVENT_TABLE;
        if (event) runtime.realtimeCreation().requireQualified();
        var original = declare(context, descriptor, definition, source, deadline);
        var intent = new LanceDeclarationClient.Intent(binding.owner(), binding.acceptanceSha256(),
                binding.subject().principal(), access.revision(), parent.generation(), source,
                ByteString.copyFrom(original.schemaSha256()),
                ByteString.copyFrom(original.payload()));
        requireCurrent(context, binding, deployment, descriptor, access);
        CoordinatorMetaSqlSessionAdmission.attestLance(context.session().sqlSessionAdmission().orElseThrow(),
                runtime.sourceIssuerAuthority(), intent, deadline, access.workflow());
        requireCurrent(context, binding, deployment, descriptor, access);
        runtime.sourcePublicationAuthority().lanceDeclarations().create(intent, deadline, access.workflow());
        if (event) {
            runtime.realtimeCreation().initialize(descriptor, original, definition, intent, plugins,
                    deadline, access.workflow(), () -> requireCurrent(context, binding, deployment, descriptor, access));
        }
    }

    private SourceTableState declare(StatementExecutionContext context, CatalogDescriptor descriptor,
            ConnectorTableMetadata definition, SourceIdentity source, Instant deadline) {
        var connector = SessionContextConverter.toConnectorSession(context.session(), source.catalog(), source.schema());
        try (var client = controls.get()) {
            return installed(plugins, format -> format.declareForPublication(source.catalog(), source.tenant(), source.tableId(),
                    source.datasetUri(), definition, profile -> WorkerNativeDatasetControl.observeManagedSchema(
                            descriptor, connector, definition.typedColumns(), profile, active.get(), client, deadline),
                    names -> WorkerNativeDatasetControl.observeManagedBlobSchema(descriptor, connector,
                            definition.typedColumns(), names, active.get(), client, deadline)));
        }
    }

    private void requireCurrent(StatementExecutionContext context, InitialQueryEvent binding,
            SourceCatalogDeployment deployment, CatalogDescriptor expected, CoordinatorMetaCatalogAuthority.Access access) {
        access.requireLive();
        access.workflow().requireLive();
        if (!binding.equals(CoordinatorMetaSqlSessionAdmission.requireDdl(context))
                || !catalogs.requireLancePublication(deployment, access.tenant()).equals(expected)) {
            throw new SecurityException("Lance catalog or original admission changed");
        }
    }

    private static Instant earlier(Instant a, Instant b) {
        return a.isBefore(b) ? a : b;
    }
}
