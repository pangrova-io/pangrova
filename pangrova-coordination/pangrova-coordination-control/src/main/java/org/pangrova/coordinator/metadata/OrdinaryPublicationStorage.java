package org.pangrova.coordinator.metadata;

import com.google.protobuf.ByteString;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.SourceTableState;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ExactObjectRangeTransfer;
import org.pangrova.protocol.rest.task.OrdinaryPublicationWire;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.filesystem.api.object.ObjectStoreProviders;
import org.pangrova.filesystem.api.object.ReservedObjectTransfer;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.catalog.CatalogStorageRoutingContract;
import org.pangrova.protocol.catalog.LanceOrdinaryFinalObjects;
import org.pangrova.protocol.catalog.LanceBlobRetention;
import org.pangrova.protocol.catalog.LanceOrdinaryPublication;
import org.pangrova.security.api.secret.SecretResolver;
import org.pangrova.security.secret.resolution.SecretTemplates;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.HashMap;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.Supplier;
import java.util.function.Function;

/** The original Coordinator publication owner's bounded final ordinary metadata transfer. */
public final class OrdinaryPublicationStorage {
    private final SecretResolver secrets;
    private final Function<StorageType, ObjectStoreAccessorProvider> providers;

    public OrdinaryPublicationStorage(SecretResolver secrets) {
        this(secrets, provider -> ObjectStoreProviders.open(provider,
                OrdinaryPublicationStorage.class.getClassLoader()));
    }

    /** A deployment may supply its installed owner with its original trusted TLS configuration. */
    public OrdinaryPublicationStorage(SecretResolver secrets, Supplier<ObjectStoreAccessorProvider> providers) {
        this(secrets, provider -> Objects.requireNonNull(providers).get());
    }

    private OrdinaryPublicationStorage(SecretResolver secrets,
            Function<StorageType, ObjectStoreAccessorProvider> providers) {
        this.secrets = Objects.requireNonNull(secrets);
        this.providers = Objects.requireNonNull(providers);
    }

    /**
     * The event owner must durably start the exact slot in authorize, refusing a second start.
     * Neither a conflict nor a missing acknowledgement permits adopting a current object.
     */
    public ExactReceipt transferEvent(CatalogDescriptor catalog, SourceTableState declaration,
            String relativePath, ByteString data, Runnable authorize) {
        String tenant = declaration.key().tenant();
        String root = declaration.datasetUri();
        if (!"lance".equals(catalog.provider()) || catalog.type() != org.pangrova.metadata.api.enums.CatalogType.CONNECTOR
                || catalog.state() != org.pangrova.metadata.api.enums.CatalogState.ACTIVE
                || !catalog.allowedTenants().isEmpty() && !catalog.allowedTenants().contains(tenant)
                || !root.startsWith("s3://") || declaration.version() > 1 || data.isEmpty()
                || data.size() >= LanceOrdinaryPublication.MAX_METADATA_BYTES
                || !eventMetadataPath(relativePath, declaration.version())) {
            throw new SecurityException("Event publication requires its original Lance metadata slot");
        }
        var location = exactManagedLocation(catalog, catalog.sourceDeclaration().deployment(), tenant, root,
                declarationScope(catalog, root), secrets);
        var target = location.exactTarget(relativePath, data.size());
        String digest = Sha256Digests.sha256Hex(data.toByteArray());
        try (var provider = Objects.requireNonNull(providers.apply(StorageType.S3))) {
            if (provider.storageType() != target.provider()) {
                throw new SecurityException("Event metadata provider differs from its original declaration");
            }
            var accessor = provider.accessor(location.profile());
            if (accessor.storageType() != target.provider() || !accessor.supportsExactVersionReads()
                    || !accessor.supportsExactConditionalCreate(location)) {
                throw new UnsupportedOperationException("Event metadata requires qualified immutable conditional create");
            }
            try (var bytes = data.newInput()) {
                authorize.run();
                var ack = accessor.createIfAbsent(location, relativePath, bytes, data.size(), "application/octet-stream")
                        .orElseThrow(() -> new IllegalStateException("Original event metadata key is already occupied"));
                if (!relativePath.equals(ack.path()) || ack.size() != data.size() || ack.immutableVersionId() == null) {
                    throw new IOException("Event metadata lacks its exact immutable creation receipt");
                }
                var original = target.acknowledged(ack.immutableVersionId());
                ExactObjectRangeTransfer.readVerified(accessor, location, original, digest,
                        LanceOrdinaryPublication.MAX_METADATA_BYTES, () -> {});
                return new ExactReceipt(root + "/" + relativePath, original, digest);
            }
        } catch (IOException uncertain) {
            throw new UncheckedIOException("Original event metadata creation remains unconfirmed", uncertain);
        }
    }

    private static boolean eventMetadataPath(String path, long baseVersion) {
        return path != null && (path.matches("_pangrova/prepared/[0-9a-f]{64}\\.manifest")
                || path.matches("_transactions/" + baseVersion
                        + "-[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\\.txn"));
    }

    /** Transfer and independently verify the original bounded final owner metadata. */
    public List<ExactReceipt> transfer(CatalogDescriptor catalog, LanceOrdinaryFinalObjects.Session session,
            LanceOrdinaryFinalObjects.Candidate candidate) throws IOException {
        var publication = session.original().publication();
        var location = location(catalog, publication, session.deployment());
        session.requireCurrent();
        try (var provider = Objects.requireNonNull(providers.apply(location.profile().type()))) {
            if (provider.storageType() != location.profile().type()) {
                throw new IllegalStateException(
                        "Original ordinary final owner requires its installed original provider");
            }
            var accessor = provider.accessor(location.profile());
            if (!accessor.supportsExactVersionReads() || !accessor.supportsReservedPut(location)) {
                throw new IllegalStateException("Ordinary final metadata requires its exact writable provider");
            }
            // Validate both declared outputs before creating a durable physical slot.
            for (var output : candidate.outputs(publication)) {
                ReservedObjectTransfer.preflight(accessor, location, output.relativePath(), output.bytes(),
                        output.sha256());
            }
            for (var recorded : session.reserve()) {
                transferOne(session, publication, candidate, accessor, location, recorded);
            }
            return session.verified();
        }
    }

    /**
     * Reclaim only the complete elected ordinary write cohort of a confirmed
     * rejected statement. The caller must supply its joined, still-live terminal
     * owner; neither a list of objects nor a raw path grants this operation.
     */
    public void reclaimRejectedOrdinary(CatalogDescriptor catalog,
            LanceOrdinaryPublication original,org.pangrova.connector.api.metadata.SourceCatalogDeployment deployment,
            Runnable terminalOwner) throws IOException {
        var route=location(catalog,original,deployment);
        var receipts=new ArrayList<ExactReceipt>();
        var distinct=new java.util.HashSet<String>();
        var uri=original.reservation().base().datasetUri();
        for(var w:original.winners()){
            var files=new ArrayList<ExactReceipt>(w.data());
            files.add(w.transaction());
            for(var receipt:files){
                if(!receipt.uri().startsWith(uri+"/") || !distinct.add(receipt.uri())
                        || !route.revisionScopeSha256().equals(receipt.revision().scopeSha256()))
                    throw new SecurityException("Rejected ordinary writer differs from its elected immutable cohort");
                String relative=receipt.uri().substring(uri.length()+1);
                org.pangrova.connector.api.metadata.AcceptedSourceSnapshot.requireRelativePath(relative);
                if(!route.exactRevision(relative,receipt.revision().versionId(),receipt.revision().sizeBytes()).equals(receipt.revision()))
                    throw new SecurityException("Rejected ordinary file escaped the original provider");
                receipts.add(receipt);
            }
        }
        terminalOwner.run();
        try(var provider=Objects.requireNonNull(providers.apply(route.profile().type()))) {
            if(provider.storageType()!=route.profile().type())throw new SecurityException("Different rejected ordinary provider");
            var accessor=provider.accessor(route.profile());
            if(!accessor.supportsExactVersionReads())throw new SecurityException("Rejected ordinary retire requires exact immutable versions");
            for(var receipt:receipts){
                terminalOwner.run();
                var evidence=accessor.reclaimRevisionWithEvidence(route,receipt.revision(),receipt.sha256(),terminalOwner);
                if(!evidence.revision().equals(receipt.revision()) || !evidence.checksumSha256().equals(receipt.sha256()))
                    throw new SecurityException("Rejected ordinary file reclamation differs from original version");
            }
            terminalOwner.run();
        }
    }

    /** Freeze only original Worker-produced Arrow slots, before scheduling joined rejection cleanup. */
    public Runnable rejectedArrowInputs(CatalogDescriptor catalog, SourceTableState source,
            Map<org.pangrova.protocol.v2.TaskRequest, ByteString> winners, Runnable terminalOwner) {
        return new RejectedArrowInputs(catalog, source, winners, terminalOwner, providers,
                () -> credentials(catalog, source.key().tenant(), source.datasetUri(), secrets));
    }

    /** Reopen both existing immutable versions, never issue a new write. The original joined bytes are checked. */
    public org.pangrova.connector.api.metadata.PreparedSourcePublication recover(CatalogDescriptor catalog,
            LanceOrdinaryFinalObjects.RecoverySession session) throws IOException {
        var plan = session.plan();
        var publication = plan.original().publication();
        var location = location(catalog, publication, plan.deployment());
        var observations = new ArrayList<ExactReceipt>(2);
        var bytes = new ArrayList<byte[]>(2);
        session.requireCurrent();
        try (var provider = Objects.requireNonNull(providers.apply(location.profile().type()))) {
            if (provider.storageType() != location.profile().type()) {
                throw new IllegalStateException("Original ordinary recovery requires its installed original provider");
            }
            var accessor = provider.accessor(location.profile());
            for (var recorded : plan.objects()) {
                var slot = recorded.slot();
                var revision = recorded.revision().orElseThrow();
                session.requireCurrent();
                // Preserve original write encryption identity in the same exact version's stat.
                var stat = accessor.statReservedRevision(location, revision);
                session.requireCurrent();
                if (!stat.path().equals(slot.output().relativePath()) || stat.size() != revision.sizeBytes()
                        || !revision.versionId().equals(stat.immutableVersionId())) {
                    throw new IOException("Original ordinary recovery lacks its exact acknowledged version");
                }
                byte[] actual = ExactObjectRangeTransfer.readVerified(accessor, location, revision,
                        slot.output().sha256(), OrdinaryPublicationWire.MAX_CANDIDATE_BYTES, session::requireCurrent);
                bytes.add(actual);
                observations.add(new ExactReceipt(publication.reservation().base().datasetUri() + "/"
                        + slot.output().relativePath(), revision, slot.output().sha256()));
            }
        }
        var candidate = LanceOrdinaryFinalObjects.Candidate.from(OrdinaryPublicationWire.encodeCandidate(
                bytes.get(0), bytes.get(1), publication.rows(), plan.observedStageProjection(),
                plan.removedDataPaths()));
        plan.requireCandidate(candidate);
        session.requireCurrent();
        return session.finish(candidate, observations);
    }

    private static void transferOne(LanceOrdinaryFinalObjects.Session session, LanceOrdinaryPublication publication,
            LanceOrdinaryFinalObjects.Candidate candidate, ObjectStoreAccessor accessor, ObjectLocation location,
            LanceOrdinaryFinalObjects.Recorded recorded) throws IOException {
        var slot = recorded.slot();
        String path = slot.output().relativePath();
        var retained = new ReservedObjectTransfer.OriginalReservation() {
            @Override public ReservedObjectTransfer.Intent intent() {
                return new ReservedObjectTransfer.Intent(slot.target(), slot.output().sha256());
            }
            @Override public void requireCurrent() { session.requireCurrent(); }
            @Override public void start() { session.start(slot); }
            @Override public void acknowledge(ExactObjectRevision original) { session.acknowledge(slot, original); }
            @Override public ExactObjectRevision acknowledged() { return session.acknowledged(slot); }
            @Override public ReservedObjectTransfer.Verified confirm(ExactObjectRevision original, String digest) {
                var receipt = session.confirm(slot, original, digest);
                return new ReservedObjectTransfer.Verified(receipt.revision(), receipt.sha256());
            }
        };
        switch (recorded.state()) {
            case RESERVED -> {
                try (var input = candidate.open(publication, slot.output())) {
                    ReservedObjectTransfer.submit(accessor, location, path, retained, input,
                            "application/octet-stream");
                }
            }
            case ACKNOWLEDGED, VERIFIED -> ReservedObjectTransfer.recoverAcknowledged(accessor, location,
                    path, retained);
            case STARTED -> throw new IllegalStateException("Original final metadata submission remains unconfirmed");
            default -> throw new IllegalStateException("Unexpected ordinary final metadata state");
        }
    }

    /** The provider is fixed by the admitted deployment. A failed operation leaves the durable claim open. */
    LanceBlobRetention.Outcome expireBlobs(CatalogDescriptor catalog, LanceBlobRetention.Request request,
            LanceBlobRetention.Ledger ledger, Runnable requireAuthority) throws IOException {
        var snapshot = request.current().reference();
        var route = exactManagedLocation(catalog, snapshot.deployment(), snapshot.tenant(), snapshot.datasetUri(),
                snapshot.exactRevisionScopeSha256(), secrets);
        try (var provider = Objects.requireNonNull(providers.apply(StorageType.S3))) {
            if (provider.storageType() != StorageType.S3 || route.profile().type() != StorageType.S3) {
                throw new SecurityException("Blob expiration requires the original S3 provider");
            }
            var access = provider.accessor(route.profile());
            if (!access.supportsExactVersionReads()) {
                throw new UnsupportedOperationException("Blob expiration requires exact original version access");
            }
            requireAuthority.run();
            var selected = ledger.reserveBlobRetirement(request);
            if (selected.isEmpty()) return new LanceBlobRetention.Outcome(request.dryRun(), 0, 0);
            var claim = selected.orElseThrow();
            for (var member : claim.members()) {
                var revision = member.revision();
                if (!route.exactRevision(member.path(), revision.versionId(), revision.sizeBytes()).equals(revision)) {
                    throw new SecurityException("Blob retirement differs from the original route");
                }
            }
            int count = claim.members().size();
            if (request.dryRun()) return new LanceBlobRetention.Outcome(true, count, 0);
            Runnable fence = () -> {
                requireAuthority.run();
                ledger.requireBlobRetirement(request, claim);
            };
            var receipts = new ArrayList<org.pangrova.common.file.ExactObjectReclaimEvidence>(count);
            for (var member : claim.members()) {
                fence.run();
                var receipt = access.reclaimRevisionWithEvidence(route, member.revision(), member.sha256(), fence);
                member.requireEvidence(receipt);
                receipts.add(receipt);
            }
            requireAuthority.run();
            ledger.confirmBlobRetirement(request, claim, List.copyOf(receipts));
            return new LanceBlobRetention.Outcome(false, count, receipts.size());
        }
    }

    private ObjectLocation location(CatalogDescriptor catalog, LanceOrdinaryPublication publication,
            org.pangrova.connector.api.metadata.SourceCatalogDeployment deployment) {
        var reservation = publication.reservation();
        var base = reservation.base();
        return exactManagedLocation(catalog, deployment, base.key().tenant(), base.datasetUri(),
                reservation.exactRevisionScopeSha256(), secrets);
    }

    /** Read only the already selected protected SQL manifest. This does not accept arbitrary object names,
     * authorize an individual fragment or install a generic provider on the Worker. */
    public byte[] protectedSqlManifest(CatalogDescriptor catalog,
            org.pangrova.connector.api.metadata.SourceCatalogDeployment deployment, String tenant, String datasetUri,
            String scope, String membership, ExactReceipt manifest, Runnable current) throws IOException {
        if (!org.pangrova.common.crypto.Sha256Digests.isSha256Hex(membership)
                || !manifest.uri().equals(datasetUri + "/_pangrova/prepared/" + membership + ".manifest")
                || manifest.revision().sizeBytes() < 1 || manifest.revision().sizeBytes() > (8L << 20)
                || !scope.equals(manifest.revision().scopeSha256())) {
            throw new SecurityException("Protected request differs from the original immutable manifest");
        }
        current.run();
        var location = exactManagedLocation(catalog, deployment, tenant, datasetUri, scope, secrets);
        try (var provider = Objects.requireNonNull(providers.apply(location.profile().type()))) {
            if (provider.storageType() != manifest.revision().provider()
                    || provider.storageType() != location.profile().type()) {
                throw new SecurityException("Protected metadata provider differs from original catalog");
            }
            return ExactObjectRangeTransfer.readVerified(provider.accessor(location.profile()), location,
                    manifest.revision(), manifest.sha256(), 8L << 20, current);
        }
    }

    /** Resolve an already admitted original exact metadata route for the same provider authority. */
    static ObjectLocation exactManagedLocation(CatalogDescriptor catalog,
            org.pangrova.connector.api.metadata.SourceCatalogDeployment deployment, String tenant, String datasetUri,
            String exactScope, SecretResolver secrets) {
        var location = managedLocation(catalog, deployment, datasetUri,
                () -> credentials(catalog, tenant, datasetUri, secrets));
        if (!exactScope.equals(location.revisionScopeSha256())) {
            throw new IllegalArgumentException("Ordinary final metadata differs from its original exact provider");
        }
        return location;
    }

    private static Map<String, String> credentials(CatalogDescriptor catalog, String tenant,
            String datasetUri, SecretResolver secrets) {
        var properties = catalog.properties();
        var provider = StorageObjectScope.requireRemoteProvider(datasetUri);
        String prefix = "native.storage." + provider.name().toLowerCase(java.util.Locale.ROOT) + ".";
        var credentials = new HashMap<String, String>();
        credentials.put("access-key-id", secret(secrets, properties, prefix + "access-key", tenant));
        credentials.put("secret-access-key", secret(secrets, properties, prefix + "secret-key", tenant));
        String token = properties.getOrDefault(prefix + "security-token", "");
        if (!token.isEmpty()) credentials.put("session-token", SecretTemplates.resolve(secrets, token, tenant));
        return credentials;
    }

    /** Derive the exact deployment namespace without resolving or transmitting secrets. */
    public static String ordinaryScope(CatalogDescriptor catalog,
            org.pangrova.protocol.catalog.LanceOrdinaryFileAuthority.Issued original) {
        if (!original.matchesCatalog(catalog.sourceDeclaration())) {
            throw new IllegalArgumentException("Ordinary file differs from its original Catalog declaration");
        }
        return managedLocation(catalog, original.deployment(), original.source().datasetUri(), Map::of)
                .revisionScopeSha256();
    }

    /** Resolve a fresh definition under the same exclusive deployed warehouse as its later data files. */
    public static String declarationScope(CatalogDescriptor catalog, String datasetUri) {
        var deployment = new org.pangrova.connector.api.metadata.SourceCatalogDeployment(catalog.name(),
                catalog.incarnationId(), catalog.revision());
        return managedLocation(catalog, deployment, datasetUri, Map::of).revisionScopeSha256();
    }

    private static ObjectLocation managedLocation(CatalogDescriptor catalog,
            org.pangrova.connector.api.metadata.SourceCatalogDeployment deployment,
            String datasetUri, Supplier<Map<String, String>> credentials) {
        if (!catalog.name().equals(deployment.catalog()) || !catalog.incarnationId().equals(deployment.incarnation())
                || catalog.revision() != deployment.revision()) {
            throw new IllegalArgumentException("Ordinary final metadata differs from its original Catalog");
        }
        Map<String, String> properties = catalog.properties();
        var provider = StorageObjectScope.requireRemoteProvider(datasetUri);
        String scheme = provider.name().toLowerCase(java.util.Locale.ROOT);
        String prefix = "native.storage." + scheme + ".";
        Map<String, String> options;
        if (provider == StorageType.S3) {
            CatalogStorageRoutingContract.requireS3Routing(properties);
            options = Map.of("path-style-access", properties.get(prefix + "path-style-access"));
        } else {
            options = CatalogStorageRoutingContract.ordinaryOssWriteOptions(properties);
        }
        StorageObjectScope.object(scheme, properties.get("warehouse"), datasetUri);
        return ObjectLocation.forRoot(AcceptedSourceSnapshot.REVISION_PROFILE, provider,
                datasetUri, properties.get(prefix + "endpoint"), properties.get(prefix + "region"),
                credentials.get(), options);
    }

    private static String secret(SecretResolver secrets, Map<String, String> properties, String key, String tenant) {
        String value = SecretTemplates.resolve(secrets, properties.get(key), tenant);
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("Original ordinary write requires configured storage credentials");
        }
        return value;
    }
}
