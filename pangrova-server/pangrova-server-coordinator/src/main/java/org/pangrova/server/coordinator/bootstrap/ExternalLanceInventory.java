package org.pangrova.server.coordinator.bootstrap;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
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
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreProviders;

import org.pangrova.filesystem.api.object.ExactObjectRangeTransfer;
import org.pangrova.filesystem.api.object.ExactObjectRangeWindow;
import java.io.OutputStream;

/** Bounded native observation followed by independent exact-version verification. */
record ExternalLanceInventory(SourceCatalogDeployment deployment) {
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

    ExternalLanceObservation observe(ObservationIntent intent, ManifestObserver observer,
            Runnable requireOwner, Optional<ExternalLanceObservation> previous) throws IOException {
        var profile = intent.location().profile();
        var replay = previous.map(OriginalReplay::from);
        Runnable requireCurrent = () -> {
            requireDeadline(intent);
            requireOwner.run();
        };
        requireCurrent.run();
        // Both independent complete body observations consume the same explicit total I/O grant.
        long observationLimit = intent.byteBudget() / 2;
        if (observationLimit == 0) throw new IllegalArgumentException("External observation exceeds its total budget");
        var loader = ExternalLanceInventory.class.getClassLoader();
        ExternalLanceObservation observation;
        try (var provider = profile.type() == StorageType.OSS ? ObjectStoreProviders.openExplicit(profile)
                : ObjectStoreProviders.open(StorageType.S3, loader)) {
            var source = provider.accessor(profile);
            ExternalLanceObservation.requireExactReads(source);
            observation = observe(intent, source, observer, observationLimit, requireCurrent, replay);
        }
        requireCurrent.run();
        // Independent exact provider readback and original current deployment/registration CAS.
        long consumed = observation.objects().stream().mapToLong(Receipt::bytes).reduce(0L, Math::addExact);
        long remaining = Math.subtractExact(intent.byteBudget(), consumed);
        replay.ifPresent(original -> original.requireSame(observation));
        verifyObjects(observation, intent.location(), remaining, requireCurrent);
        requireCurrent.run();
        return observation;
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
        if (replay.isPresent()) {
            verifyRevision(location, source, manifest, requireCurrent);
        }
        byte[] bytes = new byte[Math.toIntExact(manifest.sizeBytes())];
        readExactBody(location, source, manifest, bytes, requireCurrent);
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
            String digest = hashExact(location, source, revision, requireCurrent);
            receipts.add(receipt(intent, path, revision, digest));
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

    private record OriginalReplay(ExternalLanceObservation observation,
            Map<String, Receipt> members) {
        static OriginalReplay from(ExternalLanceObservation observation) {
            var members = new HashMap<String, Receipt>();
            observation.objects().forEach(member -> members.put(member.uri(), member));
            return new OriginalReplay(observation, Map.copyOf(members));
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

    private static void requireDeadline(ObservationIntent intent) {
        if (System.currentTimeMillis() >= intent.deadlineEpochMs()) {
            throw new IllegalStateException("External observation exceeded its original deadline");
        }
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
        var loader = ExternalLanceInventory.class.getClassLoader();
        try (var provider = ObjectStoreProviders.open(storageType, loader)) {
            observation.verify(location, provider.accessor(location.profile()), byteBudget, requireCurrent);
        }
    }

    static void verifyRevision(ObjectLocation location, ObjectStoreAccessor source, ExactObjectRevision revision,
            Runnable requireCurrent) throws IOException {
        String path = location.requireRevisionPath(source.storageType(), revision);
        requireCurrent.run();
        var stat = source.statRevision(location, revision);
        requireCurrent.run();
        if (!path.equals(stat.path()) || stat.size() != revision.sizeBytes()
                || !revision.versionId().equals(stat.immutableVersionId())) {
            throw new IOException("External object differs from its admitted revision");
        }
    }

    /** Callers reserve the entire object before opening the first bounded response. */
    static String hashExact(ObjectLocation location, ObjectStoreAccessor source, ExactObjectRevision revision,
            Runnable requireCurrent) throws IOException {
        verifyRevision(location, source, revision, requireCurrent);
        return ExactObjectRangeTransfer.streamRevisionTo(source, location, revision,
                ExactObjectRangeTransfer.MAX_RANGE_BYTES, OutputStream.nullOutputStream(),
                ignored -> {}, ignored -> {}, requireCurrent::run);
    }

    static void readExactBody(ObjectLocation location, ObjectStoreAccessor accessor,
            ExactObjectRevision revision, byte[] bytes, Runnable requireCurrent)
            throws IOException {
        if (bytes.length != revision.sizeBytes() || bytes.length == 0) {
            throw new IOException("External metadata requires the entire nonempty revision");
        }
        int offset = 0;
        while (offset < bytes.length) {
            requireCurrent.run();
            int length = Math.min(bytes.length - offset, ExactObjectRangeTransfer.MAX_RANGE_BYTES);
            try (var window = ExactObjectRangeWindow.open(accessor, location, revision, offset, length)) {
                window.readFully(bytes, offset, length, requireCurrent);
            }
            offset += length;
        }
        requireCurrent.run();
    }

}
