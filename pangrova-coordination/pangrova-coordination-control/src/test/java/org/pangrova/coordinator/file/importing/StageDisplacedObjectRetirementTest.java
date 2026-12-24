package org.pangrova.coordinator.file.importing;

import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.ExactObjectAbsenceReason;
import org.pangrova.common.enums.ExactObjectReclaimObservation;
import org.pangrova.common.enums.StagePublicationMode;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectReclaimEvidence;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.file.api.importing.StageExactPublication;
import org.pangrova.file.api.importing.StageImportManifest;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.persistence.file.api.importing.StageImportStore;
import org.pangrova.security.api.identity.UserIdentity;

import java.io.IOException;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Proxy;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class StageDisplacedObjectRetirementTest {
    private final ObjectLocation location = ObjectLocation.forRoot("managed", StorageType.S3,
            "s3://bucket/managed", "", "us-east-1", Map.of(), Map.of());
    private final ExecutionAnchor owner = new ExecutionAnchor("job", "node", "instance", 9,
            Instant.EPOCH, Instant.parse("2099-01-01T00:00:00Z"));
    private final UserIdentity actor = new UserIdentity("actor", Set.of(), Map.of(), Instant.EPOCH);
    private final StageImportManifest manifest = new StageImportManifest(UUID.randomUUID(), "tenant", "actor",
            owner.executionId(), UUID.randomUUID(), Instant.EPOCH, "stage", UUID.randomUUID(), 1, "table",
            location.revisionScopeSha256(), StagePublicationMode.EXACT_VERSIONED, Instant.EPOCH,
            List.of(new StageImportManifest.Source("input.csv", "source-version", "", 1)));
    private final UUID candidate = UUID.randomUUID();
    private final StageImportStore.DisplacedVersion original = new StageImportStore.DisplacedVersion(
            candidate, UUID.randomUUID(), location.exactRevision(StageExactPublication.publicationPath(
                    candidate, Sha256Digests.sha256Hex(manifest.tenantId())), "original", 1),
            Sha256Digests.sha256Hex("x"));
    private final AtomicBoolean held = new AtomicBoolean(true);
    private final AtomicBoolean mayReserve = new AtomicBoolean(true);

    @Test
    void noCandidateOrWrongPhysicalTargetCannotReachProvider() throws Exception {
        var provider = provider(check -> { throw new AssertionError("unexpected I/O"); });
        held.set(false);
        assertThat(retirement(original).reclaim(manifest, candidate, actor, owner, location, provider)).isEmpty();
        held.set(true);
        var foreign = new StageImportStore.DisplacedVersion(candidate, original.retainedWinner(),
                location.exactRevision("different/path", "original", 1), original.contentSha256());
        assertThatThrownBy(() -> retirement(foreign).reclaim(manifest, candidate, actor, owner, location, provider))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("destination");
    }

    @Test
    void foreignExactVersionCustodyPreventsAnyProviderOperation() {
        mayReserve.set(false);
        var provider = provider(check -> { throw new AssertionError("unexpected I/O"); });
        assertThatThrownBy(() -> retirement(original).reclaim(manifest, candidate, actor, owner, location, provider))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("held by another owner");
    }

    @Test
    void losingOriginalOwnerDuringOperationOrBeforeReceiptCannotReportSuccess() {
        for (boolean checkDuringCall : List.of(true, false)) {
            held.set(true);
            var provider = provider(check -> {
                check.run();
                held.set(false);
                if (checkDuringCall) check.run();
                return absence(ExactObjectReclaimObservation.AFTER_DELETE_REQUEST);
            });
            assertThatThrownBy(() -> retirement(original).reclaim(
                    manifest, candidate, actor, owner, location, provider))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("lost");
        }
    }

    @Test
    void exactAbsenceAndIoFailuresPreserveOriginalProviderOutcome() throws Exception {
        for (var state : ExactObjectReclaimObservation.values()) {
            var receipt = absence(state);
            var provider = provider(check -> {
                check.run();
                return receipt;
            });
            assertThat(retirement(original).reclaim(manifest, candidate, actor, owner, location, provider))
                    .containsSame(receipt);
        }
        var mismatched = provider(check -> new ExactObjectReclaimEvidence(original.revision(),
                Sha256Digests.sha256Hex("unrelated"), ExactObjectReclaimObservation.ALREADY_ABSENT,
                ExactObjectAbsenceReason.NO_SUCH_VERSION));
        assertThatThrownBy(() -> retirement(original).reclaim(manifest, candidate, actor, owner, location, mismatched))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("response differs");
        var failure = new IOException("unconfirmed");
        var unavailable = provider(check -> { throw failure; });
        assertThatThrownBy(() -> retirement(original).reclaim(manifest, candidate, actor, owner, location, unavailable))
                .isSameAs(failure);
    }

    private ExactObjectReclaimEvidence absence(ExactObjectReclaimObservation state) {
        return new ExactObjectReclaimEvidence(original.revision(), original.contentSha256(), state,
                ExactObjectAbsenceReason.NO_SUCH_VERSION);
    }

    private StageDisplacedObjectRetirement retirement(StageImportStore.DisplacedVersion evidence) {
        var store = port(StageImportStore.class, (proxy, method, args) -> {
            if (method.getName().equals("reserveDisplacedVersion")) {
                assertThat(args).containsExactly(manifest.importId(), manifest.sha256(), evidence, actor, owner);
                return held.get() && mayReserve.get();
            }
            assertThat(method.getName()).isEqualTo("inspectDisplacedVersion");
            assertThat(args).containsExactly(manifest.importId(), manifest.sha256(), candidate, actor, owner);
            return held.get() ? Optional.of(evidence) : Optional.empty();
        });
        return new StageDisplacedObjectRetirement(store, destination -> assertThat(destination).isSameAs(location));
    }

    @FunctionalInterface
    private interface Reclaim {
        ExactObjectReclaimEvidence apply(Runnable check) throws IOException;
    }

    private ObjectStoreAccessor provider(Reclaim operation) {
        return port(ObjectStoreAccessor.class, (proxy, method, args) -> switch (method.getName()) {
            case "storageType" -> StorageType.S3;
            case "reclaimRevisionWithEvidence" -> {
                assertThat(args).hasSize(4).startsWith(location, original.revision(), original.contentSha256());
                yield operation.apply((Runnable) args[3]);
            }
            default -> throw new AssertionError(method.getName());
        });
    }

    private static <T> T port(Class<T> type, InvocationHandler handler) {
        return type.cast(Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[]{type}, handler));
    }
}
