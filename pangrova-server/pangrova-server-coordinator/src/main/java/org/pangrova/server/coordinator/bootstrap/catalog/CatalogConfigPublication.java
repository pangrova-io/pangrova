package org.pangrova.server.coordinator.bootstrap.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.concurrency.ManagedExecutorFactory;
import org.pangrova.connector.api.enums.WarehouseRoute;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metastore.client.TransferTarget;
import org.pangrova.metastore.client.CatalogCellVerifier;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.metastore.client.SourceCatalogAuthorityClient;
import org.pangrova.metastore.client.SourceCatalogIntentCodec;
import org.pangrova.metastore.client.SourceCatalogIntentCodec.CatalogDraft;
import org.pangrova.metastore.client.SourceCatalogIntentCodec.CatalogProjection;
import org.pangrova.metastore.client.SourceCatalogIntentCodec.DraftIntent;
import org.pangrova.protocol.meta.v1.CoordinatorCatalogConfigPolicy;

import java.io.IOException;
import java.time.Instant;
import java.util.HexFormat;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;
import java.util.function.Function;

/** Publish a canonical descriptor through the exact policy selected by the installed catalog baseline. */
@Internal
public final class CatalogConfigPublication {
    private final ObjectLocation location;
    private final ObjectStoreAccessor accessor;
    private final CatalogConfigProviderPolicy policy;
    private final String acceptance;

    CatalogConfigPublication(ObjectLocation location, ObjectStoreAccessor accessor,
            CoordinatorCatalogConfigPolicy qualification) {
        this.location = location;
        this.accessor = accessor;
        this.policy = CatalogConfigProviderPolicy.fromObservation(qualification);
        this.acceptance = HexFormat.of().formatHex(qualification.getAcceptanceSha256().toByteArray());
    }

    /** All evidence refers to a single authenticated statement and its original admission. */
    public record Request(String tenant, String principal, SourceCatalogIntentCodec.DdlOwner owner,
            Instant deadline, MetaCallDeadline workflow, Function<DraftIntent, String> attest) {}

    /** Reuse the original identity and storage declaration. No provider or owner switch is permitted. */
    public void alter(MetaCatalogDeploymentProjection installed, String name, String commitment,
            Map<String, String> changes, Request request, SourceCatalogAuthorityClient coordinator,
            SourceCatalogAuthorityClient provider) throws IOException {
        var entry = installed.currentEntry(name, commitment);
        var original = entry.descriptor();
        if (changes.isEmpty() || changes.keySet().stream().anyMatch("connector"::equalsIgnoreCase)) {
            throw new IllegalArgumentException("Catalog alteration requires non-provider properties");
        }
        var properties = new TreeMap<>(original.properties());
        changes.forEach((key, value) -> {
            if (value == null) properties.remove(key);
            else properties.put(key, value);
        });
        var next = new CatalogDescriptor(name, original.type(), original.provider(), original.state(),
                properties, original.comment(), original.allowedTenants(), original.incarnationId(),
                Math.incrementExact(original.revision()), original.deploymentUse(), original.storageContract());
        if (entry.nativeOwner().isPresent() && entry.nativeOwner().get().internalMetaManaged()
                != CatalogDescriptorMaterializer.selectsMetaCatalogType(original.provider(), properties)) {
            throw new IllegalArgumentException("Catalog alteration cannot change the native format owner");
        }
        if (original.storageContract() != null) {
            org.pangrova.protocol.catalog.CatalogStorageRoutingContract.validateRaw(original.storageContract(), properties);
        } else if (entry.nativeOwner().filter(CatalogCellVerifier.NativeFormatOwner::internalMetaManaged).isPresent()) {
            throw new IllegalArgumentException("Managed catalog has no sealed storage owner");
        }
        publish(next, entry.nativeOwner(), Optional.of(commitment), request, coordinator, provider);
    }

    /** The original execution identifies a new incarnation. The first revision requires absence at apply. */
    public void create(CatalogDescriptor descriptor, Request request, SourceCatalogAuthorityClient coordinator,
            SourceCatalogAuthorityClient provider) throws IOException {
        if (descriptor.revision() != 1 || !descriptor.allowedTenants().equals(java.util.Set.of(request.tenant()))) {
            throw new IllegalArgumentException("Creation requires a tenant-local first revision");
        }
        Optional<CatalogCellVerifier.NativeFormatOwner> owner = Optional.empty();
        if ("iceberg".equals(descriptor.provider()) || "paimon".equals(descriptor.provider())) {
            boolean managed = CatalogDescriptorMaterializer.selectsMetaCatalogType(descriptor.provider(), descriptor.properties());
            if (managed && descriptor.storageContract() == null) {
                throw new IllegalArgumentException("Managed catalog requires its installed storage owner");
            }
            owner = Optional.of(new CatalogCellVerifier.NativeFormatOwner(managed, managed
                    ? com.google.protobuf.ByteString.copyFromUtf8(descriptor.incarnationId())
                    : com.google.protobuf.ByteString.EMPTY));
        }
        publish(descriptor, owner, Optional.empty(), request, coordinator, provider);
    }

    private void publish(CatalogDescriptor next, Optional<CatalogCellVerifier.NativeFormatOwner> owner,
            Optional<String> expectedPrevious, Request request, SourceCatalogAuthorityClient coordinator,
            SourceCatalogAuthorityClient provider) throws IOException {
        var prepared = CatalogConfigTransferObjects.prepare(next, accessor, location, policy);
        var target = new TransferTarget(prepared.intent().target(), prepared.intent().sha256());
        var draft = new CatalogDraft(projection(next, owner), target, CatalogDescriptorMaterializer.fingerprint(next));
        var intent = new DraftIntent(request.owner().anchor().executionId(), request.tenant(), request.principal(),
                request.owner(), expectedPrevious, draft);
        String subject = request.attest().apply(intent);
        var authority = new CatalogTransferReservation.TransferAuthorization(intent, subject,
                policy.commitment(), acceptance, request.deadline());
        var transfer = new CatalogTransferReservation(provider, authority, request.workflow(), prepared.intent());
        var reserved = coordinator.mutate(intent, subject, new SourceCatalogIntentCodec.Reserve(),
                request.deadline(), request.workflow());
        if (!(reserved instanceof SourceCatalogAuthorityClient.Committed)) {
            throw new IOException("Catalog reservation was not confirmed");
        }
        CatalogConfigTransferObjects.submit(prepared, accessor, location, transfer, request.workflow());
        transfer.requireVerification();
        var cancellation = ManagedExecutorFactory.newSingleThreadScheduledExecutor("catalog-config-readback");
        try {
            CatalogConfigTransferObjects.verify(prepared, accessor, location, transfer, request.workflow(),
                    cancellation, size -> {
                        if (size != target.sizeBytes()) {
                            throw new IllegalStateException("Catalog read exceeded its original allocation");
                        }
                    });
        } finally {
            cancellation.shutdownNow();
        }
        var saved = coordinator.mutate(intent, subject, new SourceCatalogIntentCodec.Save(),
                request.deadline(), request.workflow());
        if (!(saved instanceof SourceCatalogAuthorityClient.Committed)) {
            throw new IOException("Catalog publication was not confirmed");
        }
    }

    private static CatalogProjection projection(CatalogDescriptor next,
            Optional<CatalogCellVerifier.NativeFormatOwner> owner) {
        var storage = Optional.ofNullable(next.storageContract()).map(contract ->
                new CatalogCellVerifier.CatalogStorageContract(contract.provider(), contract.revision(),
                        CatalogCellVerifier.CatalogRouting.valueOf(contract.routes().get(WarehouseRoute.S3).name()),
                        CatalogCellVerifier.CatalogRouting.valueOf(contract.routes().get(WarehouseRoute.OSS).name()),
                        CatalogCellVerifier.CatalogRouting.valueOf(
                                contract.routes().get(WarehouseRoute.OTHER).name())));
        return new CatalogProjection(next.name(), next.provider(), next.incarnationId(),
                CatalogCellVerifier.CatalogType.valueOf(next.type().name()),
                CatalogCellVerifier.CatalogState.valueOf(next.state().name()),
                CatalogCellVerifier.CatalogUse.valueOf(next.deploymentUse().name()), next.revision(),
                CatalogDescriptorMaterializer.tenants(next), storage, owner);
    }
}
