package org.pangrova.persistence.catalog.postgresql.source;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.connector.api.metadata.ExternalIcebergReadSnapshot;
import org.pangrova.connector.api.metadata.ExternalSourceRegistration;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.filesystem.api.object.ObjectStoreProviders;
import org.pangrova.persistence.jdbc.api.query.ExecutionTransactionFence;
import org.pangrova.persistence.jdbc.operation.JdbcOperations;

import javax.sql.DataSource;
import java.io.IOException;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.Objects;

/** Original V161 OBSERVED registry owner for fixed format metadata, never managed membership. */
@Internal
public final class JdbcExternalTableMetadata {
    public static final String PROFILE = "external-table-metadata-observation-v1";
    private final DataSource data;
    private final SourceCatalogDeployment deployment;
    private final ExecutionTransactionFence fence;
    private final JdbcExternalSourceRegistrationAuthority registrations;

    JdbcExternalTableMetadata(DataSource data, SourceCatalogDeployment deployment, ExecutionTransactionFence fence) {
        this.data = Objects.requireNonNull(data);
        this.deployment = Objects.requireNonNull(deployment);
        this.fence = Objects.requireNonNull(fence);
        registrations = new JdbcExternalSourceRegistrationAuthority(deployment);
    }

    /** Ephemeral original server declaration; its credentials are not written into the observation. */
    public record Intent(SourceTableKey key, String registrationId, String formatProvider, String externalRoot,
            String metadataUri, long version, ObjectLocation location, long totalBytes, long deadlineEpochMs) {
        public Intent {
            Objects.requireNonNull(key);
            Objects.requireNonNull(location);
            var provider = StorageObjectScope.requireRemoteProvider(externalRoot);
            if (registrationId == null || registrationId.isBlank() || formatProvider == null || formatProvider.isBlank()
                    || !PROFILE.equals(location.profile().name()) || location.profile().type() != provider
                    || (provider == StorageType.OSS && (blank(location.profile().accessKeyId())
                            || blank(location.profile().secretAccessKey())))
                    || totalBytes < 2 || totalBytes > 2 * ExternalTableMetadataFormat.MAX_OBSERVATION_BYTES
                    || deadlineEpochMs <= 0) {
                throw new IllegalArgumentException("Invalid original external metadata observation");
            }
            new ExternalTableMetadataFormat.Selection(externalRoot, metadataUri, version,
                    location.revisionScopeSha256(), totalBytes / 2);
        }

        private static boolean blank(String value) { return value == null || value.isBlank(); }

        ExternalTableMetadataFormat.Selection selection() {
            return new ExternalTableMetadataFormat.Selection(externalRoot, metadataUri, version,
                    location.revisionScopeSha256(), totalBytes / 2);
        }

        void requireDeadline() {
            if (System.currentTimeMillis() >= deadlineEpochMs) {
                throw new IllegalStateException("Original external metadata observation deadline elapsed");
            }
        }
    }

    public record Owner(ExecutionAnchor anchor, Runnable requireCurrent, Runnable requireLocal) {
        public Owner {
            Objects.requireNonNull(anchor);
            Objects.requireNonNull(requireCurrent);
            Objects.requireNonNull(requireLocal);
        }
    }

    /**
     * Decode through the artifact-owned service using only host exact object receipts, independently read
     * the same original revisions back, then commit the existing generic OBSERVED registration under its owner.
     */
    public ExternalSourceRegistration observeAndRegister(Intent intent, ExternalTableMetadataFormat format, Owner owner)
            throws IOException {
        Objects.requireNonNull(format);
        Runnable current = () -> {
            intent.requireDeadline();
            owner.requireCurrent().run();
        };
        current.run();
        var active = transaction(c -> {
            requireRoute(c, intent);
            return registrations.load(c, intent.key());
        });
        var replay = active.isPresent() ? Optional.of(requireReplay(active.orElseThrow(), intent)) : Optional
                .<ExternalTableMetadataFormat.Observation>empty();
        var selection = intent.selection();
        ExternalTableMetadataFormat.Observation observation;
        var profile = intent.location().profile();
        try (var provider = profile.type() == StorageType.OSS ? ObjectStoreProviders.openExplicit(profile)
                : ObjectStoreProviders.open(StorageType.S3, JdbcExternalTableMetadata.class.getClassLoader())) {
            var accessor = provider.accessor(profile);
            var reads = new ExternalMetadataReads(selection, intent.location(), accessor, current, replay);
            observation = reads.requireObserved(format.observe(selection, reads));
            current.run();
            reads.verifyReadback();
        }
        current.run();
        var registration = encode(intent, observation);
        return commitObserved(intent, owner, registration);
    }

    /**
     * The same V161 registration owner accepts a bounded Iceberg read roster only after both an
     * independent, verified deployment document and the official SDK's exact closure agree.
     */
    public ExternalSourceRegistration observeAndRegisterReadClosure(Intent intent, ExternalTableMetadataFormat format,
            Owner owner, byte[] protectedDocument, String verifiedDocumentSha256) throws IOException {
        var inventory = ExternalIcebergReadClosure.authenticate(protectedDocument, verifiedDocumentSha256);
        inventory.requireIntent(intent, deployment);
        var body = inventory.body();
        var id = body.identity();
        var roster = body.members().stream().collect(Collectors.toUnmodifiableMap(
                ExternalTableMetadataFormat.MetadataReceipt::uri, Function.identity()));
        var primary = Objects.requireNonNull(roster.get(id.metadataUri()));
        var hex = HexFormat.of();
        var registration = new ExternalSourceRegistration(intent.key(), id.registrationId(), id.root(), id.snapshot(),
                hex.parseHex(id.schemaSha256()), hex.parseHex(primary.sha256()), inventory.encoded(),
                deployment.revision());
        Runnable current = () -> {
            intent.requireDeadline();
            owner.requireCurrent().run();
        };
        current.run();
        var active = transaction(c -> {
            requireRoute(c, intent);
            return registrations.load(c, intent.key());
        });
        if (active.isPresent() && !registration.sameRegistration(active.orElseThrow())) {
            throw new IllegalStateException("External metadata already has another immutable registration");
        }

        var profile = intent.location().profile();
        try (var provider = profile.type() == StorageType.OSS ? ObjectStoreProviders.openExplicit(profile)
                : ObjectStoreProviders.open(StorageType.S3, JdbcExternalTableMetadata.class.getClassLoader())) {
            var accessor = provider.accessor(profile);
            long remaining = ExternalIcebergClosureReadback.verify(body, intent.location(), accessor,
                    intent.totalBytes(), current);
            var reader = new FrozenMetadataReader(intent.location(), accessor, roster, current, remaining);
            var selection = intent.selection();
            var metadata = selection.requireObservation(format.observe(selection, reader));
            if (!metadata.tableRoot().equals(id.root()) || !metadata.schemaSha256().equals(id.schemaSha256())
                    || !metadata.tableIdentity().filter(id.tableUuid().toString()::equals).isPresent()
                    || !metadata.receipts().equals(List.of(primary))) {
                throw new IOException("External Iceberg SDK observation differs from its signed inventory");
            }
            format.verifyReadClosure(selection, metadata, id.sequence(), roster, reader);
        }
        current.run();
        return commitObserved(intent, owner, registration);
    }

    private static final class FrozenMetadataReader implements ExternalTableMetadataFormat.MetadataReader {
        private final ObjectLocation location;
        private final ObjectStoreAccessor accessor;
        private final Map<String, ExternalTableMetadataFormat.MetadataReceipt> roster;
        private final Runnable current;
        private long remaining;

        private FrozenMetadataReader(ObjectLocation location, ObjectStoreAccessor accessor,
                Map<String, ExternalTableMetadataFormat.MetadataReceipt> roster, Runnable current, long remaining) {
            this.location = location;
            this.accessor = accessor;
            this.roster = roster;
            this.current = current;
            this.remaining = remaining;
        }

        @Override
        public ExternalTableMetadataFormat.MetadataObject read(String uri, long limit) throws IOException {
            current.run();
            var member = roster.get(uri);
            if (member == null) throw new IOException("External Iceberg metadata is not in the verified inventory");
            var revision = member.revision();
            long length = revision.sizeBytes();
            if (length > remaining || length > limit || length > ExternalTableMetadataFormat.MAX_OBSERVATION_BYTES) {
                throw new IOException("External Iceberg SDK metadata exceeds its remaining observation budget");
            }
            remaining -= length;
            byte[] bytes = new byte[Math.toIntExact(length)];
            ExternalMetadataReads.readExactBody(location, accessor, revision, bytes, current);
            current.run();
            return new ExternalTableMetadataFormat.MetadataObject(member, bytes);
        }
    }

    private ExternalSourceRegistration commitObserved(Intent intent, Owner owner,
            ExternalSourceRegistration registration) {
        return transaction(c -> {
            requireOwner(c, intent, owner);
            requireRoute(c, intent);
            JdbcSourceNamespace.requireCurrentExternal(c, deployment, registration.datasetUri());
            // The format owns CREATE SCHEMA. Project its checked SQL namespace only when the
            // original verified registration commits, so a rejected registration leaves no parent.
            JdbcSourceNamespace.ensureSchema(c, deployment, intent.key().tenant(), intent.key().table().schema());
            registrations.registerObserved(c, registration);
            requireOwner(c, intent, owner);
            return registration;
        });
    }

    private ExternalSourceRegistration encode(Intent intent, ExternalTableMetadataFormat.Observation observation)
            throws IOException {
        // Generic V161 payload carries only exact metadata identities, not credentials or physical membership.
        var payload = JsonMapperFactory.shared().writeValueAsBytes(
                MetadataPayload.from(intent.formatProvider(), observation));
        return new ExternalSourceRegistration(intent.key(), intent.registrationId(), observation.tableRoot(),
                intent.version(), HexFormat.of().parseHex(observation.schemaSha256()),
                HexFormat.of().parseHex(observation.primaryMetadataSha256()), payload, deployment.revision());
    }

    /** Existing immutable registration replay is checked before any new provider observation. */
    private ExternalTableMetadataFormat.Observation requireReplay(ExternalSourceRegistration existing, Intent intent)
            throws IOException {
        var stored = JsonMapperFactory.shared().readValue(existing.payload(), MetadataPayload.class);
        var observation = intent.selection().requireObservation(stored.observation());
        var hex = HexFormat.of();
        if (!PROFILE.equals(stored.profile()) || !intent.formatProvider().equals(stored.formatProvider())
                || !intent.key().equals(existing.key()) || !intent.registrationId().equals(existing.registrationId())
                || !existing.datasetUri().equals(observation.tableRoot()) || existing.version() != intent.version()
                || existing.originRevision() != deployment.revision()
                || !Sha256Digests.equalSha256(hex.formatHex(existing.schemaSha256()), observation.schemaSha256())
                || !Sha256Digests.equalSha256(hex.formatHex(existing.manifestSha256()),
                        observation.primaryMetadataSha256())) {
            throw new IllegalStateException("External table already has another immutable metadata registration");
        }
        return observation;
    }

    /**
     * Resolve only the signed registration ID for this table. Unrelated keys may still use the
     * metadata-only path; a mismatched version or locator for the signed key is never downgraded.
     */
    public Optional<String> readClosureRegistrationId(SourceTableKey key, String metadataUri, long version,
            byte[] protectedDocument, String verifiedDocumentSha256) throws IOException {
        return readClosureRegistrationId(deployment, key, metadataUri, version,
                protectedDocument, verifiedDocumentSha256);
    }

    static Optional<String> readClosureRegistrationId(SourceCatalogDeployment deployment, SourceTableKey key,
            String metadataUri, long version, byte[] protectedDocument, String verifiedDocumentSha256)
            throws IOException {
        var id = ExternalIcebergReadClosure.authenticate(protectedDocument, verifiedDocumentSha256).body().identity();
        if (!deployment.equals(id.deployment()) || !key.tenant().equals(id.tenant())
                || !key.table().schema().equals(id.schema()) || !key.table().table().equals(id.table())) {
            return Optional.empty();
        }
        if (version != id.snapshot() || !metadataUri.equals(id.metadataUri())) {
            throw new IllegalArgumentException("External Iceberg closure must preserve its original snapshot");
        }
        return Optional.of(id.registrationId());
    }

    static boolean isReadClosureRetirement(ExternalSourceRegistration existing, String formatProvider,
            SourceCatalogDeployment deployment) throws IOException {
        if (!"iceberg".equals(formatProvider)
                || !JsonMapperFactory.shared().readTree(existing.payload()).has("body")) return false;
        // Revalidate the immutable V161 owner and canonical profile. This is metadata retirement only.
        ExternalIcebergReadClosure.decode(existing, deployment);
        return true;
    }

    /** Read only the exact external V161 identity. No managed snapshot or write authority is involved. */
    public Optional<ExternalIcebergReadSnapshot> selectReadClosure(SourceTableKey key, long snapshot)
            throws IOException {
        try {
            return selectReadClosure(key, Optional.of(snapshot));
        } catch (java.io.UncheckedIOException failure) {
            throw failure.getCause();
        }
    }

    /** Returns only the frozen external registry row; performs no object discovery or SDK access. */
    public Optional<ExternalIcebergReadSnapshot> selectReadClosure(SourceTableKey key) throws IOException {
        try {
            return selectReadClosure(key, Optional.empty());
        } catch (java.io.UncheckedIOException failure) {
            throw failure.getCause();
        }
    }

    private Optional<ExternalIcebergReadSnapshot> selectReadClosure(SourceTableKey key, Optional<Long> snapshot)
            throws IOException {
        return transaction(c -> {
            JdbcCatalogWriteGuard.requireCatalog(c, key.tenant(), deployment);
            var registration = registrations.load(c, key);
            if (registration.isEmpty()) return Optional.empty();
            try {
                var current = registration.orElseThrow();
                var declaration = JdbcCatalogWriteGuard.currentDeclaration(c, deployment);
                if (!"iceberg".equals(declaration.provider())) return Optional.empty();
                var selected = projectReadClosure(current, deployment, snapshot);
                if (selected.isPresent()) {
                    var identity = selected.orElseThrow();
                    String root = declaration.properties().get("external_read_root");
                    if (!Sha256Digests.equalSha256(identity.storageScopeSha256(),
                            JdbcSourceNamespace.externalMetadataRevisionScope(c, deployment, root,
                                    identity.metadataUri()))) {
                        throw new IllegalStateException("External Iceberg registration lost its original route");
                    }
                }
                return selected;
            } catch (IOException failure) {
                throw new java.io.UncheckedIOException(failure);
            }
        });
    }

    static Optional<ExternalIcebergReadSnapshot> projectReadClosure(ExternalSourceRegistration stored,
            SourceCatalogDeployment deployment, Optional<Long> snapshot) throws IOException {
        var tree = JsonMapperFactory.shared().readTree(stored.payload());
        if (!tree.has("body")) return Optional.empty();
        var body = ExternalIcebergReadClosure.decode(stored, deployment);
        var id = body.identity();
        if (snapshot.filter(version -> version != id.snapshot()).isPresent()) {
            throw new IllegalArgumentException("External Iceberg read requires its registered snapshot");
        }
        return Optional.of(new ExternalIcebergReadSnapshot(deployment, stored.key(), id.registrationId(),
                id.tableUuid(), id.root(), id.metadataUri(), id.snapshot(), id.sequence(), id.scopeSha256(),
                Sha256Digests.sha256Hex(stored.payload()), body.members()));
    }

    /** Retire only the original external registration, without provider I/O or deletion. */
    public void requireRetirement(ExternalSourceRegistration existing, String formatProvider) throws IOException {
        if (isReadClosureRetirement(existing, formatProvider, deployment)) return;
        var stored = JsonMapperFactory.shared().readValue(existing.payload(), MetadataPayload.class);
        var observation = stored.observation();
        var hex = HexFormat.of();
        if (!PROFILE.equals(stored.profile()) || !formatProvider.equals(stored.formatProvider())
                || !existing.datasetUri().equals(observation.tableRoot()) || existing.version() != observation.version()
                || !Sha256Digests.equalSha256(hex.formatHex(existing.schemaSha256()), observation.schemaSha256())
                || !Sha256Digests.equalSha256(hex.formatHex(existing.manifestSha256()),
                        observation.primaryMetadataSha256())) {
            throw new IllegalStateException("External metadata retirement differs from its original observation");
        }
    }

    private void requireRoute(Connection connection, Intent intent) throws SQLException {
        JdbcCatalogWriteGuard.requireCatalog(connection, intent.key().tenant(), deployment);
        var declaration = JdbcCatalogWriteGuard.currentDeclaration(connection, deployment);
        if (!intent.formatProvider().equals(declaration.provider())
                || !intent.externalRoot().equals(declaration.properties().get("external_read_root"))
                || !Sha256Digests.equalSha256(JdbcSourceNamespace.externalMetadataRevisionScope(connection,
                        deployment, intent.externalRoot(), intent.metadataUri()),
                        intent.location().revisionScopeSha256())) {
            throw new SecurityException(
                    "External metadata observation differs from the current original catalog route");
        }
    }

    private void requireOwner(Connection connection, Intent intent, Owner owner) throws SQLException {
        intent.requireDeadline();
        var anchor = owner.anchor();
        fence.requireCurrent(connection, anchor.executionId(), anchor.ownerId(),
                anchor.ownerIncarnation(), anchor.fencingToken());
        owner.requireLocal().run();
    }

    /** The generic payload stores only canonical identities; no SDK types or optional serializer are required. */
    record MetadataPayload(String profile, String formatProvider, String tableRoot, long version,
            String schemaSha256, String tableIdentity, String versionIdentity,
            List<ExternalTableMetadataFormat.MetadataReceipt> receipts) {
        static MetadataPayload from(String formatProvider, ExternalTableMetadataFormat.Observation source) {
            return new MetadataPayload(PROFILE, formatProvider, source.tableRoot(), source.version(),
                    source.schemaSha256(), source.tableIdentity().orElse(null), source.versionIdentity(),
                    source.receipts());
        }

        ExternalTableMetadataFormat.Observation observation() {
            return new ExternalTableMetadataFormat.Observation(tableRoot, version, schemaSha256,
                    Optional.ofNullable(tableIdentity), versionIdentity, receipts);
        }
    }

    private interface Work<T> {
        T run(Connection connection) throws SQLException;
    }

    private <T> T transaction(Work<T> work) {
        try (var c = data.getConnection()) {
            c.setAutoCommit(false);
            try {
                var result = work.run(c);
                c.commit();
                return result;
            } catch (SQLException | RuntimeException failure) {
                JdbcOperations.rollbackAfterFailure(c, failure);
                throw failure;
            }
        } catch (SQLException failure) {
            throw new IllegalStateException("External format metadata registration transaction failed", failure);
        }
    }
}
