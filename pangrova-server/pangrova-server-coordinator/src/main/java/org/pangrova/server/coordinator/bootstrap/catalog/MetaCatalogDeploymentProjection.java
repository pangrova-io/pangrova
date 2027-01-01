package org.pangrova.server.coordinator.bootstrap.catalog;

import com.google.protobuf.ByteString;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.metadata.api.catalog.CatalogDeploymentIdentity;
import org.pangrova.metadata.api.catalog.CatalogMetadataAuthority.CatalogProjection;
import org.pangrova.metadata.api.catalog.CatalogMetadataAuthority.CatalogSnapshot;
import org.pangrova.metadata.api.enums.CatalogDeploymentUse;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.metadata.api.exception.CatalogBackendException;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metastore.client.CoordinatorMembershipSession.CatalogPublication;
import org.pangrova.persistence.catalog.api.catalog.CatalogDeploymentRepository;

import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

/**
 * Read-only local projection of the verified Coordinator catalog baseline and
 * its contiguous journal updates. It owns no persistence and never accepts
 * an independent catalog mutation.
 */
@Internal
public final class MetaCatalogDeploymentProjection implements CatalogDeploymentRepository, CatalogProjection {
    /** The exact Meta commitment also covers the configuration object and provider receipt. */
    record Entry(CatalogDescriptor descriptor, String commitment,
            Optional<org.pangrova.metastore.client.CatalogCellVerifier.NativeFormatOwner> nativeOwner) {
        Entry(CatalogDescriptor descriptor, String commitment) {
            this(descriptor, commitment, Optional.empty());
        }

        Entry {
            Objects.requireNonNull(descriptor, "descriptor");
            if (!Sha256Digests.isSha256Hex(commitment)) {
                throw new IllegalArgumentException("Invalid Meta catalog descriptor commitment");
            }
        }
    }

    /** A verified empty baseline is distinct from a node that has not yet published a baseline. */
    private record Roster(boolean installed, Map<String, Entry> entries, int servingCount) {
        Roster(boolean installed, Map<String, Entry> entries) {
            this(installed, entries, Math.toIntExact(entries.values().stream()
                    .map(Entry::descriptor).filter(MetaCatalogDeploymentProjection::supportsNameListing).count()));
        }
    }

    /** The readiness check uses only the published roster. */
    public int servingCount() {
        return current.get().servingCount();
    }

    Entry currentEntry(String name, String expectedCommitment) {
        var selected = current.get();
        var entry = selected.entries().get(name);
        if (!selected.installed() || entry == null || !entry.commitment().equals(expectedCommitment)) {
            throw new CatalogBackendException("Catalog no longer matches its approved revision");
        }
        return entry;
    }

    private final AtomicReference<Roster> current = new AtomicReference<>(new Roster(false, Map.of()));
    private final Map<CatalogDeploymentIdentity, Entry> history = new ConcurrentHashMap<>();
    private record Installation(Roster expected, Map<String, Entry> candidates) {}
    private final ThreadLocal<Installation> installation = new ThreadLocal<>();

    /** A complete roster replaces every current cell when the original MarkReady is confirmed. */
    CatalogPublication prepare(List<Entry> verifiedDescriptors, int maximumCatalogs) {
        return prepare(verifiedDescriptors, maximumCatalogs, ignored -> {});
    }

    CatalogPublication prepare(List<Entry> verifiedDescriptors, int maximumCatalogs,
            Consumer<List<CatalogDescriptor>> installHandles) {
        return prepare(verifiedDescriptors, maximumCatalogs, true, installHandles);
    }

    /** A contiguous interval only replaces its affected cells. */
    CatalogPublication prepareChanges(List<Entry> affected, int maximumCatalogs) {
        return prepareChanges(affected, maximumCatalogs, ignored -> {});
    }

    CatalogPublication prepareChanges(List<Entry> affected, int maximumCatalogs,
            Consumer<List<CatalogDescriptor>> installHandles) {
        return prepare(affected, maximumCatalogs, false, installHandles);
    }

    private CatalogPublication prepare(List<Entry> verifiedDescriptors, int maximumCatalogs,
            boolean complete, Consumer<List<CatalogDescriptor>> installHandles) {
        if (installation.get() != null) throw new IllegalStateException("Nested Meta catalog installation");
        var expected = current.get();
        if (!complete && !expected.installed()) {
            throw new IllegalStateException("A catalog interval requires an acknowledged baseline");
        }
        var prior = expected.entries();
        Objects.requireNonNull(verifiedDescriptors, "verifiedDescriptors");
        var descriptors = List.copyOf(verifiedDescriptors);
        if (maximumCatalogs <= 0 || descriptors.size() > maximumCatalogs) {
            throw new IllegalArgumentException("Verified catalog baseline exceeds its committed bound");
        }
        var selected = new TreeMap<String, Entry>();
        for (var entry : descriptors) {
            String name = entry.descriptor().name();
            if (selected.putIfAbsent(name, entry) != null) {
                throw new IllegalArgumentException("Duplicate verified catalog baseline name: " + name);
            }
        }
        if (!complete) {
            prior.forEach(selected::putIfAbsent);
            if (selected.size() > maximumCatalogs) {
                throw new IllegalArgumentException("Verified catalog interval exceeds the complete roster bound");
            }
        }
        for (var entry : descriptors) {
            var identity = entry.descriptor().identity();
            var previous = revision(prior, identity);
            if (previous != null && !previous.equals(entry)) {
                throw new IllegalStateException("Verified catalog revision changed its immutable descriptor: "
                        + identity);
            }
        }
        // Archive only previously acknowledged cells, before their replacement can become
        // visible. An abandoned candidate adds no new identity. Work is bounded by the
        // installed roster and never copies the history accumulated across earlier cuts.
        prior.forEach((name, entry) -> {
            if (!entry.equals(selected.get(name))) history.putIfAbsent(entry.descriptor().identity(), entry);
        });
        var roster = Collections.unmodifiableMap(selected);
        // The connector factory runs synchronously before MarkReady. Only this installation
        // may resolve its replacement, even when the previous incarnation still owns the name.
        installation.set(new Installation(expected, roster));
        try {
            installHandles.accept(descriptors.stream().map(Entry::descriptor).toList());
            if (current.get() != expected) throw new CatalogBackendException("Catalog installation superseded");
        } finally {
            installation.remove();
        }
        return CatalogPublication.replace(current, expected, new Roster(true, roster));
    }

    /** Connector construction only. Runtime requests must use the acknowledged projection. */
    public boolean permitsLocalHandle(CatalogDescriptor descriptor) {
        Objects.requireNonNull(descriptor, "descriptor");
        var pending = installation.get();
        var published = current.get();
        if (pending != null && pending.expected() != published) return false;
        var candidates = pending == null ? published.entries() : pending.candidates();
        var selected = candidates.get(descriptor.name());
        return selected != null && descriptor.equals(selected.descriptor());
    }

    /** Runtime access must match the exact published managed deployment, including incarnation. */
    public CatalogDescriptor requireManagedDeployment(SourceCatalogDeployment deployment) {
        var published = current.get();
        var entry = published.entries().get(deployment.catalog());
        if (!published.installed() || entry == null) {
            throw new CatalogBackendException("Meta source deployment is unavailable");
        }
        var descriptor = entry.descriptor();
        if (!deployment.incarnation().equals(descriptor.incarnationId())
                || deployment.revision() != descriptor.revision()
                || !supportsNameListing(descriptor) || descriptor.properties().containsKey("external_read_root")
                || current.get() != published) {
            throw new CatalogBackendException("Meta source deployment is not a current managed serving catalog");
        }
        return descriptor;
    }

    private Entry revision(Map<String, Entry> roster, CatalogDeploymentIdentity identity) {
        var active = roster.get(identity.catalogName());
        return active != null && identity.equals(active.descriptor().identity()) ? active : history.get(identity);
    }

    /** Retained descriptors are recovery evidence and cannot authorize publication. */
    public CatalogDescriptor requireLancePublication(SourceCatalogDeployment deployment, String tenant) {
        var selected = current.get();
        var entry = selected.entries().get(deployment.catalog());
        if (!selected.installed() || entry == null || tenant == null || tenant.isBlank()) {
            throw new CatalogBackendException("Lance publication deployment unavailable");
        }
        var descriptor = entry.descriptor();
        if (!descriptor.incarnationId().equals(deployment.incarnation())
                || descriptor.revision() != deployment.revision()
                || !"lance".equals(descriptor.provider()) || !supportsNameListing(descriptor)
                || !descriptor.allowedTenants().isEmpty() && !descriptor.allowedTenants().contains(tenant)
                || current.get() != selected) {
            throw new CatalogBackendException("Lance publication deployment unavailable");
        }
        return descriptor;
    }

    /** Accept only deployments whose authoritative names can be read in one Meta view. */
    public static boolean supportsNameListing(CatalogDescriptor descriptor) {
        if (managedIceberg(descriptor) || managedPaimon(descriptor)) return true;
        var storage = descriptor.storageContract();
        return "lance".equals(descriptor.provider()) && descriptor.type() == CatalogType.CONNECTOR
                && descriptor.state() == CatalogState.ACTIVE
                && descriptor.deploymentUse() == CatalogDeploymentUse.SERVING
                && descriptor.revision() > 0 && storage != null && "lance".equals(storage.provider());
    }

    /** Only an active internal Meta Iceberg deployment may use the managed authority. */
    public static boolean managedIceberg(CatalogDescriptor descriptor) {
        return managedConnector(descriptor, "iceberg");
    }

    /** Private retained deployments and externally managed Paimon catalogs cannot serve SQL. */
    public static boolean managedPaimon(CatalogDescriptor descriptor) {
        return managedConnector(descriptor, "paimon");
    }

    private static boolean managedConnector(CatalogDescriptor descriptor, String provider) {
        return provider.equals(descriptor.provider()) && descriptor.type() == CatalogType.CONNECTOR
                && descriptor.state() == CatalogState.ACTIVE
                && descriptor.deploymentUse() == CatalogDeploymentUse.SERVING
                && descriptor.revision() > 0
                && CatalogDescriptorMaterializer.selectsMetaCatalogType(provider, descriptor.properties());
    }

    /** Resolve only the acknowledged owner of this exact deployment, never an archived namespace. */
    public ByteString requirePaimonNamespace(CatalogDescriptor descriptor) {
        var installed = current.get();
        var entry = installed.entries().get(descriptor.name());
        if (!installed.installed() || entry == null || !entry.descriptor().equals(descriptor)
                || !managedPaimon(descriptor) || entry.nativeOwner().isEmpty()
                || !entry.nativeOwner().get().internalMetaManaged()) {
            throw new CatalogBackendException("Managed Paimon deployment unavailable");
        }
        var namespace = entry.nativeOwner().get().namespaceId();
        if (current.get() != installed) {
            throw new CatalogBackendException("Meta catalog baseline changed during Paimon resolution");
        }
        return namespace;
    }

    /** Private Dataset owner lookup only; neither this descriptor nor this namespace is a serving handle. */
    public ByteString requirePrivatePaimonNamespace(String tenant, CatalogDescriptor descriptor) {
        var installed = current.get();
        var entry = installed.entries().get(descriptor.name());
        var storage = descriptor.storageContract();
        if (tenant == null || tenant.isBlank() || !installed.installed() || entry == null || !entry.descriptor().equals(descriptor)
                || descriptor.deploymentUse() != CatalogDeploymentUse.PRIVATE_RETAINED_METADATA
                || descriptor.type() != CatalogType.CONNECTOR || descriptor.state() != CatalogState.ACTIVE
                || !"paimon".equals(descriptor.provider()) || descriptor.revision() <= 0 || storage == null
                || !"paimon".equals(storage.provider()) || !CatalogDescriptorMaterializer.selectsMetaCatalogType("paimon", descriptor.properties())
                || !descriptor.allowedTenants().isEmpty() && !descriptor.allowedTenants().contains(tenant)
                || entry.nativeOwner().isEmpty() || !entry.nativeOwner().orElseThrow().internalMetaManaged()
                || installed != current.get()) throw new CatalogBackendException("Private Paimon Dataset deployment unavailable");
        return entry.nativeOwner().orElseThrow().namespaceId();
    }

    /** Validate the entire authorized listing against a single acknowledged roster, never the archive. */
    @Override
    public void requireCurrent(String tenant, List<CatalogSnapshot> visible) {
        if (tenant == null || tenant.isBlank()) {
            throw new CatalogBackendException("Authenticated tenant is required for the Meta catalog projection");
        }
        var installed = current.get();
        if (!installed.installed()) {
            throw new CatalogBackendException("Meta catalog baseline is not installed");
        }
        for (var snapshot : visible) {
            var entry = installed.entries().get(snapshot.name());
            if (entry == null || !snapshot.matches(entry.descriptor())
                    || !Sha256Digests.equalSha256(snapshot.descriptorSha256(), entry.commitment())
                    || entry.descriptor().deploymentUse() != CatalogDeploymentUse.SERVING
                    || !entry.descriptor().allowedTenants().isEmpty()
                            && !entry.descriptor().allowedTenants().contains(tenant)) {
                throw new CatalogBackendException("Meta catalog listing differs from the installed baseline");
            }
        }
        if (current.get() != installed) {
            throw new CatalogBackendException("Meta catalog baseline changed during metadata read");
        }
    }

    @Override
    public void saveCatalogDescriptor(CatalogDescriptor descriptor) {
        throw readOnly();
    }

    @Override
    public Optional<CatalogDescriptor> getCatalogDescriptor(String name) {
        Objects.requireNonNull(name, "name");
        return Optional.ofNullable(current.get().entries().get(name)).map(Entry::descriptor);
    }

    @Override
    public Optional<CatalogDescriptor> findCatalogDescriptorRevision(
            String name, String incarnationId, long revision) {
        Objects.requireNonNull(name, "name");
        Objects.requireNonNull(incarnationId, "incarnationId");
        if (name.isBlank() || incarnationId.isBlank() || revision < 1) return Optional.empty();
        var identity = new CatalogDeploymentIdentity(name, incarnationId, revision);
        return Optional.ofNullable(revision(current.get().entries(), identity)).map(Entry::descriptor);
    }

    @Override
    public boolean deleteCatalogDescriptor(CatalogDeploymentIdentity expected) {
        throw readOnly();
    }

    @Override
    public List<CatalogDescriptor> listAllCatalogDescriptors() {
        return current.get().entries().values().stream().map(Entry::descriptor).toList();
    }

    private static UnsupportedOperationException readOnly() {
        return new UnsupportedOperationException(
                "Verified Meta catalog baseline projection is read-only; catalog mutations require the Meta owner");
    }
}
