package org.pangrova.server.coordinator.bootstrap;

import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.metadata.ManagedTableCatalogAuthority;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metastore.client.ManagedIcebergCatalogAuthorityClient;
import org.pangrova.metastore.client.ManagedIcebergCatalogIntentCodec;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.protocol.meta.v1.SourceAuthorityUnavailable.Reason;

import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

/**
 * Production Coordinator binding between the connector catalog-owner port and
 * the selected mTLS SourceAuthority managed Iceberg catalog channel. Every
 * operation uses one fresh typed read/CAS request bound to the exact catalog
 * incarnation/revision and the authenticated session tenant/principal; no
 * PostgreSQL catalog table or local metadata fallback is consulted.
 */
@Internal
final class CoordinatorMetaIcebergCatalogAuthority implements ManagedTableCatalogAuthority, ManagedTableCatalogAuthority.OriginalCreate {
    private static final Duration CALL_TIMEOUT = Duration.ofSeconds(5);
    private static final Duration MAX_CALL_TIMEOUT = Duration.ofSeconds(10);

    private final CoordinatorMetaRuntime runtime;
    private final String catalog;
    private final String incarnation;
    private final long revision;
    private final java.util.Optional<MetaIcebergCreation> creation;

    CoordinatorMetaIcebergCatalogAuthority(CoordinatorMetaRuntime runtime, CatalogDescriptor descriptor) {
        this(runtime, descriptor, java.util.Optional.empty());
    }

    CoordinatorMetaIcebergCatalogAuthority(CoordinatorMetaRuntime runtime, CatalogDescriptor descriptor,
            java.util.Optional<MetaIcebergCreation> creation) {
        this.creation = Objects.requireNonNull(creation);
        this.runtime = Objects.requireNonNull(runtime, "runtime");
        Objects.requireNonNull(descriptor, "descriptor");
        if (!"iceberg".equals(descriptor.provider())) {
            throw new IllegalArgumentException(
                    "Managed Meta table catalog authority requires the Iceberg provider");
        }
        this.catalog = descriptor.name();
        this.incarnation = descriptor.incarnationId();
        this.revision = descriptor.revision();
    }

    @Override
    public Observation listNamespaces(Actor actor) {
        return read(actor, new ManagedIcebergCatalogAuthorityClient.ListNamespaces());
    }

    @Override
    public Observation namespace(Actor actor, String namespace) {
        return read(actor, new ManagedIcebergCatalogAuthorityClient.NamespaceName(namespace));
    }

    @Override
    public Observation listTables(Actor actor, String namespace) {
        return read(actor, new ManagedIcebergCatalogAuthorityClient.ListTables(namespace));
    }

    @Override
    public Observation table(Actor actor, String namespace, String table) {
        return read(actor, new ManagedIcebergCatalogAuthorityClient.LoadTable(namespace, table));
    }

    @Override
    public Receipt createNamespace(Actor actor, String namespace, Map<String, String> properties) {
        return mutate(actor, new ManagedIcebergCatalogIntentCodec.CreateNamespace(namespace, properties));
    }

    @Override
    public Receipt alterNamespace(Actor actor, String namespace, long expectedRevision,
                                  Map<String, String> updates, List<String> removals) {
        return mutate(actor, new ManagedIcebergCatalogIntentCodec.AlterNamespace(
                namespace, expectedRevision, updates, removals));
    }

    @Override
    public Receipt dropNamespace(Actor actor, String namespace, long expectedRevision) {
        return mutate(actor, new ManagedIcebergCatalogIntentCodec.DropNamespace(namespace, expectedRevision));
    }

    @Override
    public boolean requiresOrdinaryOrigin(Actor actor, String namespace, String table, String root, int formatVersion) {
        return creation.orElseThrow(() -> new SecurityException("No original Iceberg CREATE statement"))
                .requiresOrdinaryOrigin(actor, catalog, namespace, table, root, formatVersion);
    }

    @Override
    public Receipt createOrdinaryTable(Actor actor, String namespace, String table, String uuid,
                                       String root, String metadataUri, byte[] sdkBytes, java.util.Map<Integer, String> sdkFields) {
        var selected = creation.orElseThrow(() -> new SecurityException("No original Iceberg CREATE statement"));
        return mutate(actor, selected.prepareOrdinary(actor, catalog, namespace, table, UUID.fromString(uuid),
                incarnation, revision, root, metadataUri, sdkBytes, sdkFields));
    }

    @Override
    public Receipt createTable(Actor actor, String namespace, String table, String tableUuid,
                               String location, String metadataLocation, int formatVersion) {
        var selected = creation.orElseThrow(() -> new SecurityException("No original Iceberg CREATE statement"));
        return mutate(actor, selected.prepare(actor, catalog, namespace, table, UUID.fromString(tableUuid),
                location, metadataLocation, formatVersion));
    }

    @Override
    public Receipt commitTable(Actor actor, String namespace, String table, String tableUuid,
                               long expectedHeadRevision, String expectedMetadataLocation,
                               int formatVersion, String nextMetadataLocation) {
        var evidence = java.util.Optional.ofNullable(actor.publication()).map(publication -> {
            if (!(publication instanceof MetaWriteJournal.Selected authorization)) {
                throw new SecurityException("Unknown managed write authority");
            }
            return authorization.permit();
        });
        return mutate(actor, new ManagedIcebergCatalogIntentCodec.CommitTable(
                namespace, table, UUID.fromString(tableUuid), expectedHeadRevision,
                expectedMetadataLocation, formatVersion, nextMetadataLocation, evidence,
                actor.publication() instanceof MetaWriteJournal.Selected pending
                        ? pending.stream() : java.util.Optional.empty(),
                actor.publication() instanceof MetaWriteJournal.Selected pending
                        ? pending.generated(nextMetadataLocation) : java.util.Optional.empty()));
    }

    @Override
    public Receipt renameTable(Actor actor, String namespace, String table, String tableUuid, long expectedHeadRevision,
                               String expectedMetadataLocation, String newNamespace, String newTable) {
        return mutate(actor, new ManagedIcebergCatalogIntentCodec.RenameTable(
                namespace, table, UUID.fromString(tableUuid), expectedHeadRevision,
                expectedMetadataLocation, newNamespace, newTable));
    }

    @Override
    public Receipt dropTable(Actor actor, String namespace, String table, String tableUuid, long expectedHeadRevision,
                             String expectedMetadataLocation) {
        return mutate(actor, new ManagedIcebergCatalogIntentCodec.DropTable(
                namespace, table, UUID.fromString(tableUuid), expectedHeadRevision, expectedMetadataLocation));
    }

    private Observation read(Actor actor, ManagedIcebergCatalogAuthorityClient.Query query) {
        Objects.requireNonNull(actor, "actor");
        try {
            var call = begin();
            var client = client(call.workflow());
            var result = client.read(actor.tenant(), actor.principal(), catalog, incarnation, revision, query,
                    call.deadline(), call.workflow());
            if (result instanceof ManagedIcebergCatalogAuthorityClient.Observation observation) {
                call.workflow().requireLive();
                return observation(observation.value());
            }
            var unavailable = (ManagedIcebergCatalogAuthorityClient.ReadUnavailable) result;
            if (unavailable.reason() == Reason.PERMISSION_DENIED) {
                throw new SecurityException("Managed Meta catalog denied Iceberg read");
            }
            throw new IllegalStateException(
                    "Managed Meta catalog Iceberg read unavailable: " + unavailable.reason());
        } catch (StatusRuntimeException rpc) {
            var code = rpc.getStatus().getCode();
            if (code == Status.Code.PERMISSION_DENIED || code == Status.Code.UNAUTHENTICATED) {
                throw new SecurityException("Managed Meta catalog denied Iceberg read");
            }
            throw new IllegalStateException("Managed Meta catalog Iceberg read unavailable", rpc);
        } catch (IllegalArgumentException malformed) {
            throw new IllegalStateException("Managed Meta catalog Iceberg read response is malformed", malformed);
        }
    }

    private Receipt mutate(Actor actor, ManagedIcebergCatalogIntentCodec.Action action) {
        Objects.requireNonNull(actor, "actor");
        try {
            var call = begin();
            var client = client(call.workflow());
            var intent = client.intent(actor.tenant(), actor.principal(), catalog, incarnation, revision, action);
            var operation = creation.isPresent()
                    ? creation.orElseThrow().attest(intent, call.deadline(), call.workflow())
                    : ManagedIcebergCatalogAuthorityClient.newOperation();
            var pending = actor.publication() instanceof MetaWriteJournal.Selected selected ? selected : null;
            if (pending != null) {
                if (!(action instanceof ManagedIcebergCatalogIntentCodec.CommitTable write)
                        || write.permit().orElseThrow() != pending.permit()) {
                    throw new SecurityException("Write reservation is restricted to the original guarded table");
                }
                pending.candidate(intent, operation, call.deadline(), call.workflow());
            }
            var result = client.mutate(intent, operation, call.deadline(), call.workflow());
            if (result instanceof ManagedIcebergCatalogAuthorityClient.Committed committed) {
                var receipt = committed.receipt();
                if (pending != null) pending.confirm();
                return new Receipt(Outcome.APPLIED, receipt.namespaceRevision(), receipt.headRevision(),
                        receipt.metadataLocation(), "applied");
            }
            if (result instanceof ManagedIcebergCatalogAuthorityClient.Conflict conflict) {
                return Receipt.conflict(conflict.detail());
            }
            if (result instanceof ManagedIcebergCatalogAuthorityClient.Denied denied) {
                return Receipt.denied(denied.detail());
            }
            var unavailable = (ManagedIcebergCatalogAuthorityClient.Unavailable) result;
            if (unavailable.mayHaveCommitted() && pending != null) {
                return pending.resolve(intent, operation, call.deadline(), call.workflow());
            }
            return unavailable.mayHaveCommitted()
                    ? Receipt.unknown(unavailable.detail())
                    : Receipt.unavailable(unavailable.detail());
        } catch (StatusRuntimeException rpc) {
            var code = rpc.getStatus().getCode();
            if (code == Status.Code.DATA_LOSS) {
                return Receipt.unknown("Invalid managed Meta catalog Iceberg mutation receipt: " + code);
            }
            if (code == Status.Code.PERMISSION_DENIED || code == Status.Code.UNAUTHENTICATED) {
                return Receipt.denied("Managed Meta catalog denied Iceberg mutation");
            }
            return Receipt.unavailable("Managed Meta catalog Iceberg mutation unavailable: " + code);
        } catch (IllegalStateException unavailable) {
            return Receipt.unavailable("Managed Meta catalog authority unavailable: "
                    + unavailable.getMessage());
        }
    }

    private ManagedIcebergCatalogAuthorityClient client(MetaCallDeadline workflow) {
        try {
            // A selected renewal temporarily suspends Ready. Join only that transition
            // within this read or proposal's original budget, before issuing any RPC.
            runtime.requireConfirmedReady(workflow);
            return runtime.managedIcebergCatalogAuthority();
        } catch (IllegalStateException unavailable) {
            throw new IllegalStateException("Managed Meta catalog authority requires live Coordinator readiness",
                    unavailable);
        }
    }

    private static Call begin() {
        Instant deadline = Instant.now().plus(CALL_TIMEOUT).truncatedTo(ChronoUnit.MICROS);
        return new Call(deadline, MetaCallDeadline.start(deadline, MAX_CALL_TIMEOUT));
    }

    private static Observation observation(ManagedIcebergCatalogAuthorityClient.ManagedObservation value) {
        List<Namespace> namespaces = new ArrayList<>(value.namespaces().size());
        for (var item : value.namespaces()) {
            namespaces.add(new Namespace(item.namespace(), item.properties(), item.revision()));
        }
        List<Table> tables = new ArrayList<>(value.tables().size());
        for (var item : value.tables()) {
            tables.add(new Table(item.namespace(), item.table(), item.tableUuid(), item.location(),
                    item.metadataLocation(), item.previousMetadataLocation(), item.formatVersion(),
                    item.headRevision()));
        }
        return new Observation(value.present(), namespaces, tables);
    }

    private record Call(Instant deadline, MetaCallDeadline workflow) {}
}
