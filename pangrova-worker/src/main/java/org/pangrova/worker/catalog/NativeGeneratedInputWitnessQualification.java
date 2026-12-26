package org.pangrova.worker.catalog;

import com.google.protobuf.ByteString;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.substrait.GeneratedInputWitnessReadContract;
import org.pangrova.protocol.task.admission.GeneratedInputWitnessVersionedRole;
import org.pangrova.protocol.task.admission.GeneratedInputWitnessAdmission;
import org.pangrova.protocol.v2.ObjectStoreExecutionBinding;
import org.pangrova.protocol.http.GeneratedInputWitnessProof;
import org.pangrova.protocol.rest.task.GeneratedInputWitnessProofWire;
import org.pangrova.protocol.v2.ArtifactObject;
import org.pangrova.protocol.v2.GeneratedInputWitnessReadDetail;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.protocol.v2.WorkerLocalGeneratedInputWitnessRead;
import org.pangrova.worker.task.admission.WorkerAdmissionFences.CurrentOwner;

import java.io.IOException;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.util.HexFormat;
import java.util.Objects;

/** Exact private generated witness read owner, never a source/index or ordinary overlay grant. */
@Internal
public final class NativeGeneratedInputWitnessQualification {
    @FunctionalInterface
    public interface HeldReadOwner {
        GeneratedInputWitnessProof requireHeldRead(TaskRequest original, GeneratedInputWitnessReadDetail detail);
    }

    private final CurrentOwner current;
    private final HeldReadOwner held;
    private final Path generatedRoot;
    private final String tenant;
    private final GeneratedInputWitnessVersionedRole remoteRole;
    private final java.util.function.Supplier<ObjectStoreExecutionBinding> remoteStorage;

    /** Only an independently enrolled startup owner may supply its configured original artifact root. */
    public NativeGeneratedInputWitnessQualification(CurrentOwner current, HeldReadOwner held, String tenant,
            Path generatedRoot) {
        this.current = Objects.requireNonNull(current);
        this.held = Objects.requireNonNull(held);
        if (tenant == null || tenant.isBlank()) throw new IllegalArgumentException("Generated witness requires tenant");
        this.tenant = tenant;
        this.remoteRole = null;
        this.remoteStorage = null;
        try {
            this.generatedRoot = realDirectory(generatedRoot);
        } catch (IOException failure) {
            throw new IllegalArgumentException("Generated witness deployment root is unavailable", failure);
        }
    }

    /** Only the independently signed remote private role may supply an exact versioned read-only route. */
    public NativeGeneratedInputWitnessQualification(CurrentOwner current, HeldReadOwner held,
            GeneratedInputWitnessVersionedRole role,
            java.util.function.Supplier<ObjectStoreExecutionBinding> remoteStorage) {
        this.current = Objects.requireNonNull(current);
        this.held = Objects.requireNonNull(held);
        this.remoteRole = Objects.requireNonNull(role);
        this.remoteStorage = Objects.requireNonNull(remoteStorage);
        this.tenant = role.tenant();
        this.generatedRoot = null;
    }

    /** Revalidate the entered task, exact immutable root, and owner around blocking confirmation. */
    public TaskRequest prepare(TaskRequest original) {
        if (!tenant.equals(original.getSecurity().getTenantId())) {
            throw new IllegalArgumentException("Generated witness read differs from its enrolled tenant");
        }
        var detail = GeneratedInputWitnessReadContract.directLeaf(original.getSubstraitPlan()).orElseThrow();
        requireCurrent(original);
        var expected = GeneratedInputWitnessProofWire.facts(detail);
        if (!expected.equals(held.requireHeldRead(original, detail))) {
            throw new IllegalStateException("Original generated witness read is unconfirmed");
        }
        var task = GeneratedInputWitnessAdmission.requireOriginal(original,
                original.getSecurity().getTenantId(), original.getSecurity().getPrincipal(),
                current.workerExecutionIdentity(), detail.getArtifact());
        boolean remote = task.getArtifact().hasOriginalGeneratedValuesStorage();
        if (remote != (remoteRole != null)) {
            throw new IllegalArgumentException("Generated witness cannot borrow a different original storage role");
        }
        String root;
        ObjectStoreExecutionBinding storage = null;
        if (remote) {
            remoteRole.requireArtifact(task.getArtifact());
            var authority = task.getArtifact().getOriginalGeneratedValuesStorage();
            root = authority.getRootUri();
            requireCurrent(original);
            storage = Objects.requireNonNull(remoteStorage.get());
            WorkerStorageRevisionScope.requireVersionedArtifactOutput(tenant, authority, storage);
        } else {
            root = requireOriginalRoot(original, task).toString();
        }
        requireCurrent(original);
        if (!expected.equals(held.requireHeldRead(original, detail))) {
            throw new IllegalStateException("Original generated witness changed during qualification");
        }
        requireCurrent(original);
        var marker = WorkerLocalGeneratedInputWitnessRead.newBuilder()
                .setTaskSha256(ByteString.copyFrom(CanonicalTaskAdmissionSeals.digest(original)))
                .setDetailSha256(expected.getDetailSha256()).setOriginalGenerationRoot(root)
                .setRowCount(task.getRowCount()).setObjectReadBytes(task.getObjectReadBytes());
        var prepared = original.toBuilder();
        if (remote) {
            marker.setOriginalRemoteScopeSha256(
                    task.getArtifact().getOriginalGeneratedValuesStorage().getExactRevisionScopeSha256());
            prepared.addWorkerLocalStorageBindings(storage);
        }
        return prepared.setWorkerLocalGeneratedInputWitnessRead(marker).build();
    }

    private Path requireOriginalRoot(TaskRequest task, GeneratedInputWitnessReadDetail detail) {
        var artifact = detail.getArtifact();
        if (!artifact.getArtifactId().matches("generated-values-[0-9a-f]{64}")
                || !artifact.getGeneration().matches("[0-9a-f]{64}")) {
            throw new IllegalArgumentException("Generated witness must use the original generated artifact identity");
        }
        var tenantHash = Sha256Digests.sha256Hex(task.getSecurity().getTenantId()).substring(0, 32);
        var expected = generatedRoot.resolve("v2").resolve("tenants").resolve(tenantHash).resolve("artifacts")
                .resolve(artifact.getArtifactId()).resolve("generation-" + artifact.getGeneration());
        try {
            Path root = realDirectory(expected);
            for (var object : artifact.getSplitObjectsList()) {
                requireLocalObject(root, object);
            }
            return root;
        } catch (IOException failure) {
            throw new IllegalArgumentException("Original generated witness artifact root or object is unavailable",
                    failure);
        }
    }

    private static Path realDirectory(Path directory) throws IOException {
        if (directory == null || !directory.isAbsolute() || !directory.normalize().equals(directory)
                || !directory.toRealPath().equals(directory)
                || !Files.isDirectory(directory, LinkOption.NOFOLLOW_LINKS)) {
            throw new IllegalArgumentException("Generated witness requires a canonical original local directory");
        }
        return directory;
    }

    private static void requireLocalObject(Path root, ArtifactObject object) throws IOException {
        String location = object.getOpaqueUri();
        Path actual = location.startsWith("file:") ? Path.of(URI.create(location)) : Path.of(location);
        String sha = HexFormat.of().formatHex(object.getChecksum().getDigest().toByteArray());
        Path expected = root.resolve(object.getObjectRole() + "-" + sha + ".bin");
        if (!expected.equals(actual) || !actual.toRealPath().equals(expected)
                || !Files.isRegularFile(actual, LinkOption.NOFOLLOW_LINKS)
                || Files.size(actual) != object.getSizeBytes()) {
            throw new IllegalArgumentException("Generated witness object differs from original local layout or size");
        }
        // The original Native immutable artifact cache independently verifies SHA-256 before exposing it.
    }

    private void requireCurrent(TaskRequest request) {
        current.verifyCurrentOwner(request.getAttempt());
        if (!current.workerExecutionIdentity().toProto().equals(request.getAttempt().getWorkerExecutionIdentity())
                || request.getDeadlineEpochMs() <= System.currentTimeMillis()) {
            throw new IllegalStateException("Original generated witness belongs to a foreign or expired Worker");
        }
    }
}
