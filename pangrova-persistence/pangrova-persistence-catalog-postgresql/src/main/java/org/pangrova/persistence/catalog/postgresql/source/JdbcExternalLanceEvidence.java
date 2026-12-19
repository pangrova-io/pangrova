package org.pangrova.persistence.catalog.postgresql.source;

import java.io.IOException;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.security.DigestInputStream;
import javax.sql.DataSource;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.ExternalSourceRegistration;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.protocol.catalog.CatalogObjectMembership.Receipt;
import org.pangrova.protocol.catalog.LanceExternalManifestCodec;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreProviders;
import org.pangrova.persistence.jdbc.operation.JdbcOperations;
import org.pangrova.persistence.jdbc.api.query.ExecutionTransactionFence;
import org.pangrova.execution.api.ownership.ExecutionAnchor;

/** Retains original observations for an external registration. These receipts confer no external object ownership. */
@Internal
public final class JdbcExternalLanceEvidence {
    private static final int MAX_ENCODED = 8 * 1024 * 1024;
    private final DataSource data;
    private final SourceCatalogDeployment deployment;
    private final JdbcExternalSourceRegistrationAuthority external;
    private final ExecutionTransactionFence executionFence;

    JdbcExternalLanceEvidence(DataSource data, SourceCatalogDeployment deployment,
            ExecutionTransactionFence executionFence) {
        this.data = Objects.requireNonNull(data);
        this.deployment = Objects.requireNonNull(deployment);
        this.external = new JdbcExternalSourceRegistrationAuthority(deployment);
        this.executionFence = Objects.requireNonNull(executionFence);
    }

    /** Exact registration and immutable encoded observation, independent of a name being reused. */
    public record Reference(SourceCatalogDeployment deployment, String tenant, String registrationId, String sha256) {
        public Reference {
            Objects.requireNonNull(deployment);
            if (tenant.isBlank() || registrationId.isBlank() || !Sha256Digests.isSha256Hex(sha256)) {
                throw new IllegalArgumentException("Invalid external Lance observation identity");
            }
        }
    }

    /**
     * Enroll an observed external registration and its immutable original evidence together.
     * Storage I/O verifies the supplied versions before the catalog transaction; an observation is
     * not a complete SDK traversal, retention guarantee, write authority, or public read admission.
     */
    public Reference registerObserved(ExternalLanceObservation observation, ObjectLocation location, long byteBudget)
            throws IOException {
        return enroll(observation, location, byteBudget, true);
    }

    /** The host supplies its current original authorization and explicit total observation budget. */
    public record ObservationIntent(SourceTableKey key, String registrationId, String datasetUri, long version,
            ObjectLocation location, long byteBudget, long deadlineEpochMs) {
        public ObservationIntent {
            Objects.requireNonNull(key);
            Objects.requireNonNull(location);
            var provider = StorageObjectScope.requireRemoteProvider(datasetUri);
            if (registrationId == null || registrationId.isBlank() || version <= 0 || byteBudget <= 0
                    || deadlineEpochMs <= 0 || location.profile().type() != provider) {
                throw new IllegalArgumentException("External observation requires its exact original provider version");
            }
        }
    }

    @FunctionalInterface
    public interface ManifestObserver {
        LanceExternalManifestCodec.Observation observe(String path, byte[] bytes, long version, long deadlineEpochMs);
    }

    /**
     * Observe official SDK dependencies from the exact manifest selected by the requested positive version.
     * Read only those external provider versions, stream their independently computed hashes, and reuse
     * the existing atomic evidence registration. No managed membership or public read is implied.
     */
    public ExternalSourceRegistration observeAndRegister(ObservationIntent intent, ManifestObserver observer)
            throws IOException {
        return observeAndRegister(intent, observer, () -> {});
    }

    /** The admitted original host keeps its exact query and release current through both reads and final CAS. */
    public ExternalSourceRegistration observeAndRegister(ObservationIntent intent, ManifestObserver observer,
            Runnable requireOwner) throws IOException {
        return observeAndRegister(intent, observer, requireOwner, Optional.empty());
    }

    /** Formal DDL uses the original durable execution owner on the same catalog transaction. */
    public ExternalSourceRegistration observeAndRegister(ObservationIntent intent, ManifestObserver observer,
            Runnable requireOwner, OriginalRegistrationOwner owner) throws IOException {
        return observeAndRegister(intent, observer, requireOwner, Optional.of(owner));
    }

    public record OriginalRegistrationOwner(ExecutionAnchor anchor, Runnable requireLocal) {
        public OriginalRegistrationOwner {
            Objects.requireNonNull(anchor);
            Objects.requireNonNull(requireLocal);
        }
    }

    private ExternalSourceRegistration observeAndRegister(ObservationIntent intent, ManifestObserver observer,
            Runnable requireOwner, Optional<OriginalRegistrationOwner> owner) throws IOException {
        Objects.requireNonNull(observer);
        Objects.requireNonNull(requireOwner);
        var profile = intent.location().profile();
        if (profile.type() == StorageType.OSS && owner.isEmpty()) {
            throw new IllegalArgumentException("External OSS observation requires its original durable DDL owner");
        }
        Runnable requireCurrent = () -> {
            requireDeadline(intent);
            requireOwner.run();
        };
        requireCurrent.run();
        // Both independent complete body observations consume the same explicit total I/O grant.
        long observationLimit = intent.byteBudget() / 2;
        if (observationLimit == 0) throw new IllegalArgumentException("External observation exceeds its total budget");
        var replay = requireOriginalRoute(intent, owner.isPresent());
        var loader = JdbcExternalLanceEvidence.class.getClassLoader();
        ExternalLanceObservation observation;
        try (var provider = profile.type() == StorageType.OSS ? ObjectStoreProviders.openExplicit(profile)
                : ObjectStoreProviders.open(StorageType.S3, loader)) {
            var source = provider.accessor(profile);
            if (!source.supportsExactVersionReads()) {
                throw new IllegalStateException("External observation requires exact provider version reads");
            }
            observation = observe(intent, source, observer, observationLimit, requireCurrent, replay);
        }
        requireCurrent.run();
        // Independent exact provider readback and original current deployment/registration CAS.
        long consumed = observation.objects().stream().mapToLong(Receipt::bytes).reduce(0L, Math::addExact);
        long remaining = Math.subtractExact(intent.byteBudget(), consumed);
        if (replay.isPresent()) {
            return replayRegistration(intent, observation, replay.orElseThrow(), remaining, requireCurrent, owner);
        }
        enroll(observation, intent.location(), remaining, true, requireCurrent, owner);
        return observation.registration();
    }

    private ExternalLanceObservation observe(ObservationIntent intent, ObjectStoreAccessor source,
            ManifestObserver observer, long observationLimit, Runnable requireCurrent, Optional<OriginalReplay> replay)
            throws IOException {
        var location = intent.location();
        var selected = replay.map(original -> original.manifest(intent))
                .orElseGet(() -> selectNewManifest(intent, source, requireCurrent));
        String manifestPath = selected.path();
        var manifest = selected.revision();
        if (manifest.sizeBytes() <= 0 || manifest.sizeBytes() > LanceExternalManifestCodec.MAX_MANIFEST_BYTES
                || manifest.sizeBytes() > observationLimit) {
            throw new IllegalArgumentException("External selected manifest exceeds its original budget");
        }
        requireCurrent.run();
        if (replay.isPresent()) source.statRevision(location, manifest);
        byte[] bytes = new byte[Math.toIntExact(manifest.sizeBytes())];
        try (var input = source.openRevisionRange(location, manifest, 0, manifest.sizeBytes())) {
            int offset = 0;
            while (offset < bytes.length) {
                requireCurrent.run();
                int count = input.read(bytes, offset, Math.min(64 * 1024, bytes.length - offset));
                if (count <= 0) throw new IOException("External selected manifest ended before its observed length");
                offset += count;
            }
            requireCurrent.run();
            if (input.read() != -1) throw new IOException("External selected manifest exceeded its observed length");
        }
        requireCurrent.run();
        var observed = observer.observe(manifestPath, bytes, intent.version(), intent.deadlineEpochMs());
        observed.requireOriginal(deployment, intent.key().tenant(), intent.version(), intent.deadlineEpochMs(),
                manifestPath, bytes);
        requireCurrent.run();

        var receipts = new ArrayList<Receipt>(observed.requiredPaths().size());
        long remaining = observationLimit - manifest.sizeBytes();
        for (String path : observed.requiredPaths()) {
            requireCurrent.run();
            if (path.equals(manifestPath)) {
                receipts.add(receipt(intent, path, manifest, Sha256Digests.sha256Hex(bytes)));
                continue;
            }
            var revision = replay.map(original -> original.revision(intent, path))
                    .orElseGet(() -> source.headExactVersion(location, path));
            if (revision.sizeBytes() > remaining) {
                throw new IllegalArgumentException("External dependency inventory exceeds its original budget");
            }
            remaining -= revision.sizeBytes();
            receipts.add(receipt(intent, path, revision, hashExact(intent, source, revision, requireCurrent)));
        }
        var registration = new ExternalSourceRegistration(intent.key(), intent.registrationId(), intent.datasetUri(),
                intent.version(), observed.schemaSha256(),
                observed.manifestSha256(), observed.encoded(), deployment.revision());
        return new ExternalLanceObservation(deployment, registration, intent.datasetUri() + "/" + manifestPath,
                receipts);
    }

    private record SelectedManifest(String path, ExactObjectRevision revision) {}

    private static SelectedManifest selectNewManifest(ObservationIntent intent, ObjectStoreAccessor source,
            Runnable requireCurrent) {
        var location = intent.location();
        String modern = LanceExternalManifestCodec.manifestPath(intent.version(), true);
        String legacy = LanceExternalManifestCodec.manifestPath(intent.version(), false);
        requireCurrent.run();
        var modernReceipt = observeIfPresent(source, location, modern);
        requireCurrent.run();
        var legacyReceipt = observeIfPresent(source, location, legacy);
        if (modernReceipt.isPresent() == legacyReceipt.isPresent()) {
            throw new IllegalStateException("External selected manifest is absent or has ambiguous version paths");
        }
        return new SelectedManifest(modernReceipt.isPresent() ? modern : legacy,
                modernReceipt.or(() -> legacyReceipt).orElseThrow());
    }

    private record OriginalReplay(Reference reference, ExternalLanceObservation observation,
            Map<String, Receipt> members) {
        static OriginalReplay from(Reference reference, ExternalLanceObservation observation) {
            var members = new HashMap<String, Receipt>();
            observation.objects().forEach(member -> members.put(member.uri(), member));
            return new OriginalReplay(reference, observation, Map.copyOf(members));
        }

        SelectedManifest manifest(ObservationIntent intent) {
            var path = observation.manifestUri().substring(intent.datasetUri().length() + 1);
            return new SelectedManifest(path, revision(intent, path));
        }

        ExactObjectRevision revision(ObservationIntent intent, String path) {
            var member = members.get(intent.datasetUri() + "/" + path);
            if (member == null || !Sha256Digests.equalSha256(member.namespaceId(),
                    intent.location().revisionScopeSha256())) {
                throw new IllegalStateException("External Lance replay differs from its original immutable members");
            }
            return intent.location().exactRevision(path, member.version(), member.bytes());
        }

        void requireSame(ExternalLanceObservation actual) {
            if (!observation.registration().sameRegistration(actual.registration())
                    || !observation.manifestUri().equals(actual.manifestUri())
                    || !observation.objects().equals(actual.objects())) {
                throw new IllegalStateException("External Lance replay differs from the original observed evidence");
            }
        }
    }

    private ExternalSourceRegistration replayRegistration(ObservationIntent intent, ExternalLanceObservation observed,
            OriginalReplay original, long remaining, Runnable requireCurrent, Optional<OriginalRegistrationOwner> owner)
            throws IOException {
        original.requireSame(observed);
        verifyObjects(observed, intent.location(), remaining, requireCurrent);
        requireCurrent.run();
        return transaction(c -> {
            requireFinalOwner(c, owner, requireCurrent);
            requireActive(c, original.observation());
            original.requireSame(requireStored(c, original.reference()));
            requireFinalOwner(c, owner, requireCurrent);
            return original.observation().registration();
        });
    }

    private Optional<OriginalReplay> requireOriginalRoute(ObservationIntent intent, boolean fencedReplay) {
        return transaction(c -> {
            JdbcCatalogWriteGuard.requireCatalog(c, intent.key().tenant(), deployment);
            if (!"lance".equals(JdbcCatalogWriteGuard.currentDeclaration(c, deployment).provider())
                    || !Sha256Digests.equalSha256(
                            JdbcSourceNamespace.externalRevisionScope(c, deployment, intent.datasetUri()),
                            intent.location().revisionScopeSha256())) {
                throw new SecurityException("External observation differs from its original current catalog route");
            }
            if (!fencedReplay) return Optional.empty();
            var active = external.load(c, intent.key());
            if (active.isEmpty()) return Optional.empty();
            return Optional.of(requireReplay(c, intent, active.orElseThrow()));
        });
    }

    private OriginalReplay requireReplay(Connection connection, ObservationIntent intent,
            ExternalSourceRegistration registration) throws SQLException {
        if (!registration.registrationId().equals(intent.registrationId())
                || !registration.datasetUri().equals(intent.datasetUri()) || registration.version() != intent.version()
                || registration.originRevision() != deployment.revision()) {
            throw new IllegalStateException("External Lance replay requires its original active registration");
        }
        // Same lock order as V161 retirement; a previously unobserved registration is not promoted on replay.
        external.requireActiveRegistration(connection, registration);
        var reference = originalReference(connection, registration);
        var evidence = requireStored(connection, reference);
        if (!registration.sameRegistration(evidence.registration())
                || !Sha256Digests.equalSha256(evidence.objects().get(0).namespaceId(),
                        intent.location().revisionScopeSha256())) {
            throw new IllegalStateException("External Lance replay differs from the active registration evidence");
        }
        return OriginalReplay.from(reference, evidence);
    }

    private Reference originalReference(Connection connection, ExternalSourceRegistration registration)
            throws SQLException {
        try (var query = connection.prepareStatement("SELECT evidence_sha256 FROM external_lance_registration_evidence "
                + "WHERE catalog_name=? AND catalog_incarnation=? AND tenant_id=? AND registration_id=? FOR SHARE")) {
            query.setString(1, deployment.catalog());
            query.setString(2, deployment.incarnation());
            query.setString(3, registration.key().tenant());
            query.setString(4, registration.registrationId());
            try (var result = query.executeQuery()) {
                if (!result.next()) {
                    throw new IllegalStateException("Original external Lance observation is unavailable");
                }
                return new Reference(deployment, registration.key().tenant(), registration.registrationId(),
                        result.getString(1));
            }
        }
    }

    private static Optional<ExactObjectRevision> observeIfPresent(ObjectStoreAccessor source, ObjectLocation location,
            String path) {
        try {
            return Optional.of(source.headExactVersion(location, path));
        } catch (PangrovaException missing) {
            if (missing.getErrorCode() != PangrovaErrorCode.FILE_OBJECT_NOT_FOUND) throw missing;
            return Optional.empty();
        }
    }

    private static Receipt receipt(ObservationIntent intent, String path, ExactObjectRevision revision, String sha) {
        if (!path.equals(intent.location().requireRevisionPath(intent.location().profile().type(), revision))) {
            throw new IllegalStateException("External receipt differs from its observed path");
        }
        return new Receipt(revision.scopeSha256(), intent.datasetUri() + "/" + path, revision.versionId(),
                revision.sizeBytes(), sha);
    }

    private static String hashExact(ObservationIntent intent, ObjectStoreAccessor source, ExactObjectRevision revision,
            Runnable requireCurrent) throws IOException {
        requireCurrent.run();
        var digest = Sha256Digests.sha256();
        var location = intent.location();
        source.statRevision(location, revision);
        if (revision.sizeBytes() > 0) {
            try (var input = source.openRevisionRange(location, revision, 0, revision.sizeBytes());
                 var hashing = new DigestInputStream(input, digest)) {
                byte[] page = new byte[64 * 1024];
                long remaining = revision.sizeBytes();
                while (remaining > 0) {
                    requireCurrent.run();
                    int count = hashing.read(page, 0, (int) Math.min(remaining, page.length));
                    if (count <= 0) throw new IOException("External provider object ended before its observed length");
                    remaining -= count;
                }
                if (hashing.read() != -1) {
                    throw new IOException("External provider object exceeded its observed length");
                }
            }
        }
        requireCurrent.run();
        return HexFormat.of().formatHex(digest.digest());
    }

    private static void requireDeadline(ObservationIntent intent) {
        if (System.currentTimeMillis() >= intent.deadlineEpochMs()) {
            throw new IllegalStateException("External observation exceeded its original deadline");
        }
    }

    /** Validate original provider receipts and reconfirm an already active registration before recording them. */
    public Reference record(ExternalLanceObservation observation, ObjectLocation location, long byteBudget)
            throws IOException {
        return enroll(observation, location, byteBudget, false);
    }

    private Reference enroll(ExternalLanceObservation observation, ObjectLocation location, long byteBudget,
            boolean register) throws IOException {
        return enroll(observation, location, byteBudget, register, () -> {}, Optional.empty());
    }

    private Reference enroll(ExternalLanceObservation observation, ObjectLocation location, long byteBudget,
            boolean register, Runnable requireCurrent, Optional<OriginalRegistrationOwner> owner) throws IOException {
        requireCurrent.run();
        var registration = observation.registration();
        var bytes = JsonMapperFactory.shared().writeValueAsBytes(observation);
        if (bytes.length > MAX_ENCODED) {
            throw new IllegalArgumentException("External observation metadata exceeds bound");
        }
        var ref = new Reference(observation.deployment(), registration.key().tenant(), registration.registrationId(),
                Sha256Digests.sha256Hex(bytes));
        requireReference(ref);
        transaction(c -> {
            if (register) requireCatalog(c, observation);
            else requireActive(c, observation);
            return null;
        });
        verifyObjects(observation, location, byteBudget, requireCurrent);
        requireCurrent.run();
        return transaction(c -> {
            requireFinalOwner(c, owner, requireCurrent);
            if (register) {
                requireCatalog(c, observation);
                external.registerObserved(c, registration);
            }
            requireActive(c, observation);
            try (var sql = c.prepareStatement("""
                    INSERT INTO external_lance_registration_evidence
                        (catalog_name,catalog_incarnation,tenant_id,registration_id,evidence_sha256,evidence)
                    VALUES (?,?,?,?,?,?) ON CONFLICT DO NOTHING
                    """)) {
                bind(sql, ref);
                sql.setBytes(6, bytes);
                sql.executeUpdate();
            }
            requireStored(c, ref);
            requireFinalOwner(c, owner, requireCurrent);
            return ref;
        });
    }

    private void requireFinalOwner(Connection connection, Optional<OriginalRegistrationOwner> owner,
            Runnable requireCurrent) throws SQLException {
        if (owner.isEmpty()) {
            requireCurrent.run();
            return;
        }
        var original = owner.orElseThrow();
        var anchor = original.anchor();
        executionFence.requireCurrent(connection, anchor.executionId(), anchor.ownerId(),
                anchor.ownerIncarnation(), anchor.fencingToken());
        // Only the already admitted local lifetime is checked here; no second JDBC checkout.
        original.requireLocal().run();
    }

    /** A fresh evidence owner requires an active registration containing the original observation. */
    public void pin(Reference ref, SnapshotPinOwner owner) {
        requireReference(ref);
        String id = owner.requireTrainingDataset().id();
        transaction(c -> {
            requireActive(c, requireStored(c, ref));
            insertOwner(c, ref, id, false);
            requireOwner(c, ref, id, false);
            return null;
        });
    }

    /** Reattach the original external observation after unregister or same-name replacement under current scope. */
    public ExternalLanceObservation restore(Reference ref, SnapshotPinOwner owner) {
        requireReference(ref);
        String id = owner.requireTrainingDataset().id();
        return transaction(c -> {
            var observation = requireStored(c, ref);
            requireCatalog(c, observation);
            requireOwner(c, ref, id, false);
            return observation;
        });
    }

    /** Checks current availability of the recorded versions without granting a read lease on external storage. */
    public ExternalLanceObservation verifyAvailable(Reference ref, SnapshotPinOwner owner, ObjectLocation location,
            long byteBudget) throws IOException {
        var observation = restore(ref, owner);
        verifyObjects(observation, location, byteBudget);
        return restore(ref, owner);
    }

    private static void verifyObjects(ExternalLanceObservation observation, ObjectLocation location, long byteBudget)
            throws IOException {
        verifyObjects(observation, location, byteBudget, () -> {});
    }

    private static void verifyObjects(ExternalLanceObservation observation, ObjectLocation location, long byteBudget,
            Runnable requireCurrent) throws IOException {
        requireCurrent.run();
        StorageType storageType = observation.storageType();
        if (storageType != location.profile().type()
                || !observation.objects().get(0).namespaceId().equals(location.revisionScopeSha256())) {
            throw new SecurityException("External Lance verification location differs from its catalog");
        }
        if (storageType == StorageType.OSS && location.profile().credentials().isEmpty()) {
            throw new SecurityException("External OSS observation requires a scoped credential profile");
        }
        var loader = JdbcExternalLanceEvidence.class.getClassLoader();
        try (var provider = ObjectStoreProviders.open(storageType, loader)) {
            observation.verify(location, provider.accessor(location.profile()), byteBudget, requireCurrent);
        }
    }

    /** Terminal evidence-owner release, including an uncertain pin. No external storage is touched. */
    public void revoke(Reference ref, SnapshotPinOwner owner) {
        requireReference(ref);
        String id = owner.requireTrainingDataset().id();
        transaction(c -> {
            requireStored(c, ref);
            insertOwner(c, ref, id, true);
            if (!requireOwner(c, ref, id, true)) {
                try (var sql = c.prepareStatement("UPDATE external_lance_evidence_owners SET revoked_at=now() "
                        + "WHERE tenant_id=? AND owner_id=? AND evidence_sha256=? AND revoked_at IS NULL")) {
                    sql.setString(1, ref.tenant());
                    sql.setString(2, id);
                    sql.setString(3, ref.sha256());
                    if (sql.executeUpdate() != 1) throw new IllegalStateException("External evidence owner changed");
                }
            }
            return null;
        });
    }

    private void requireReference(Reference ref) {
        if (!deployment.equals(ref.deployment())) throw new SecurityException("External Lance deployment changed");
    }

    private void requireActive(Connection c, ExternalLanceObservation observation) throws SQLException {
        requireCatalog(c, observation);
        external.requireActiveRegistration(c, observation.registration());
    }

    private void requireCatalog(Connection c, ExternalLanceObservation observation) throws SQLException {
        var registration = observation.registration();
        JdbcCatalogWriteGuard.requireCatalog(c, registration.key().tenant(), deployment);
        if (!"lance".equals(JdbcCatalogWriteGuard.currentDeclaration(c, deployment).provider())
                || !JdbcSourceNamespace.externalRevisionScope(c, deployment, registration.datasetUri())
                        .equals(observation.objects().get(0).namespaceId())) {
            throw new SecurityException("External Lance observation is outside the current storage authority");
        }
    }

    private static ExternalLanceObservation requireStored(Connection c, Reference ref) throws SQLException {
        try (var sql = c.prepareStatement("SELECT evidence FROM external_lance_registration_evidence "
                + "WHERE catalog_name=? AND catalog_incarnation=? AND tenant_id=? AND registration_id=? "
                + "AND evidence_sha256=? FOR SHARE")) {
            bind(sql, ref);
            try (var rows = sql.executeQuery()) {
                if (!rows.next()) throw new IllegalStateException("Original external Lance observation is unavailable");
                byte[] bytes = rows.getBytes(1);
                if (!Sha256Digests.matchesSha256(bytes, ref.sha256())) {
                    throw new IllegalStateException("External Lance evidence bytes differ from the reference");
                }
                try {
                    var observed = JsonMapperFactory.shared().readValue(bytes, ExternalLanceObservation.class);
                    if (!java.util.Arrays.equals(bytes, JsonMapperFactory.shared().writeValueAsBytes(observed))
                            || !ref.deployment().equals(observed.deployment())
                            || !ref.tenant().equals(observed.registration().key().tenant())
                            || !ref.registrationId().equals(observed.registration().registrationId())) {
                        throw new IllegalStateException("External Lance evidence belongs to another registration");
                    }
                    return observed;
                } catch (IOException invalid) {
                    throw new IllegalStateException("Invalid stored external Lance observation", invalid);
                }
            }
        }
    }

    private static void bind(java.sql.PreparedStatement sql, Reference ref) throws SQLException {
        sql.setString(1, ref.deployment().catalog());
        sql.setString(2, ref.deployment().incarnation());
        sql.setString(3, ref.tenant());
        sql.setString(4, ref.registrationId());
        sql.setString(5, ref.sha256());
    }

    private static void insertOwner(Connection c, Reference ref, String owner, boolean revoke) throws SQLException {
        try (var sql = c.prepareStatement("INSERT INTO external_lance_evidence_owners "
                + "(tenant_id,owner_id,evidence_sha256,revoked_at) VALUES (?,?,?,CASE WHEN ? THEN now() END) "
                + "ON CONFLICT DO NOTHING")) {
            sql.setString(1, ref.tenant());
            sql.setString(2, owner);
            sql.setString(3, ref.sha256());
            sql.setBoolean(4, revoke);
            sql.executeUpdate();
        }
    }

    private static boolean requireOwner(Connection c, Reference ref, String id, boolean allowRevoked)
            throws SQLException {
        try (var sql = c.prepareStatement("""
                SELECT evidence_sha256,revoked_at IS NOT NULL FROM external_lance_evidence_owners
                WHERE tenant_id=? AND owner_id=? FOR UPDATE
                """)) {
            sql.setString(1, ref.tenant());
            sql.setString(2, id);
            try (var rows = sql.executeQuery()) {
                if (!rows.next() || !ref.sha256().equals(rows.getString(1)) || (!allowRevoked && rows.getBoolean(2))) {
                    throw new IllegalStateException("External Lance evidence owner is unavailable");
                }
                return rows.getBoolean(2);
            }
        }
    }

    @FunctionalInterface
    private interface Work<T> {
        T run(Connection c) throws SQLException;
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
        } catch (SQLException failed) {
            throw new IllegalStateException("External Lance evidence transaction failed", failed);
        }
    }
}
