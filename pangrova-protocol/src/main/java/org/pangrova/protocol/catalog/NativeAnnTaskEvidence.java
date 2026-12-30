package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.protocol.capability.BuiltInCapabilityCatalog;
import org.pangrova.protocol.generation.PublishedGenerationBindingChecksum;
import org.pangrova.protocol.source.ExactSourceReadContract;
import org.pangrova.protocol.storage.ArtifactStorageAuthorityContract;
import org.pangrova.protocol.v2.ArtifactObject;
import org.pangrova.protocol.v2.ArtifactObjectScope;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskRequest;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.UUID;

/**
 * Task-local evidence for the first physical, non-generated, unfiltered ANN read. This is not a
 * grant. The original SQL owner and original Native completion are checked independently by Meta
 * before the separately enrolled Worker opens storage.
 */
public final class NativeAnnTaskEvidence {
    private NativeAnnTaskEvidence() {}

    public record Selected(
            UUID index,
            int generation,
            ByteString plan,
            ByteString split,
            ByteString sourceObject,
            ByteString outputs,
            ByteString manifest,
            ByteString query) {}

    public static boolean candidate(TaskRequest task) {
        return task.getOperatorBindingsList().stream()
                .filter(
                        b ->
                                List.of(
                                                BuiltInCapabilityCatalog.diskAnnRetrievalPlanRef(),
                                                BuiltInCapabilityCatalog.hnswRetrievalPlanRef(),
                                                BuiltInCapabilityCatalog.ivfPqRetrievalPlanRef())
                                        .contains(b.getCapability()))
                .flatMap(b -> b.getArtifactsList().stream())
                .anyMatch(
                        a ->
                                a.hasOriginalIndexStorage()
                                        && a.getArtifactType().equals("VECTOR_INDEX")
                                        && a.getDependenciesList().stream()
                                                .noneMatch(
                                                        d ->
                                                                d.getKind()
                                                                        .startsWith(
                                                                                "GENERATED_VECTOR_")));
    }

    public static Selected inspect(TaskRequest task) {
        CanonicalTaskRequests.validateForAdmission(task);
        if (task.getTaskKind() != TaskKind.TASK_KIND_READ
                || task.getExecutionOptions().hasWrite()
                || task.getSplitsCount() != 1
                || task.getOperatorBindingsCount() != 1
                || task.getExchangeInputsCount() != 0
                || task.hasWorkerLocalCopyInput()
                || task.getWorkerLocalStorageBindingsCount() != 0
                || task.getSubstraitPlan().isEmpty()) throw denied();
        var source = task.getSplits(0);
        if (!source.hasIcebergExactTableRoot()
                || source.getStartOffset() != 0
                || ExactSourceReadContract.require(source).sizeBytes() != source.getLength()
                || source.getDataObjectId().isBlank()
                || source.getFileDetail().getIndexEvalHintsCount() != 0) throw denied();
        var op = task.getOperatorBindings(0);
        if (op.getArtifactsCount() != 1
                || op.hasModel()
                || op.hasOutputArtifact()
                || op.getResources().getObjectStoreWriteBytes() != 0
                || op.getResources().getObjectStoreReadBytes() <= 0
                || !List.of(
                                BuiltInCapabilityCatalog.diskAnnRetrievalPlanRef(),
                                BuiltInCapabilityCatalog.hnswRetrievalPlanRef(),
                                BuiltInCapabilityCatalog.ivfPqRetrievalPlanRef())
                        .contains(op.getCapability())) throw denied();
        var a = op.getArtifacts(0);
        var storage = a.getOriginalIndexStorage();
        if (!a.getArtifactType().equals("VECTOR_INDEX")
                || !a.hasOriginalIndexStorage()
                || a.hasOriginalGeneratedValuesStorage()
                || !source.getSourceId().equals(a.getSourceId())
                || !source.getSourceSnapshot().equals(a.getSourceSnapshot())
                || a.getManifestChecksum().getAlgorithm() != Checksum.Algorithm.ALGORITHM_SHA256
                || a.getManifestChecksum().getDigest().size() != 32
                || ArtifactStorageAuthorityContract.qualifiedVersionProvider(storage).isEmpty()
                || source.getCatalog().equals(storage.getCatalog())
                || !a.getGeneration().matches("0|[1-9][0-9]{0,9}")) throw denied();
        PublishedGenerationBindingChecksum.verify(a);
        var uuid = UUID.fromString(a.getArtifactId());
        int generation = Integer.parseInt(a.getGeneration());
        if (!uuid.toString().equals(a.getArtifactId())
                || uuid.equals(new UUID(0, 0))
                || generation < 0) throw denied();
        for (var object : a.getSplitObjectsList()) {
            if (ArtifactStorageAuthorityContract.requireQualifiedTypedRevision(storage, object)
                    .isEmpty()) throw denied();
        }
        return new Selected(
                uuid,
                generation,
                digest(task.getSubstraitPlan()),
                digest(source.toByteString()),
                digest(ByteString.copyFromUtf8(source.getDataObjectId())),
                originalOutputs(source.getDataObjectId(), a.getSplitObjectsList()),
                a.getManifestChecksum().getDigest(),
                NativeAnnTaskPlan.query(task, op));
    }

    private static ByteString projected(Selected v) {
        var b = ByteBuffer.allocate(4 + 16 + 4 + 6 * 32);
        b.put(new byte[] {(byte) 0xff, 'I', 'A', 'N'})
                .putLong(v.index().getMostSignificantBits())
                .putLong(v.index().getLeastSignificantBits())
                .putInt(v.generation());
        for (var x :
                List.of(
                        v.plan(),
                        v.split(),
                        v.sourceObject(),
                        v.outputs(),
                        v.manifest(),
                        v.query())) b.put(x.toByteArray());
        return ByteString.copyFrom(b.array());
    }

    public static ByteString select(TaskRequest task, ByteString originalHolding, int rank) {
        if (originalHolding.isEmpty() || rank < 0 || rank >= 4096) throw denied();
        return projected(inspect(task))
                .concat(digest(originalHolding))
                .concat(ByteString.copyFrom(ByteBuffer.allocate(2).putShort((short) rank).array()));
    }

    /**
     * Worker checks the exact same sealed plan, issued split, algorithm, typed storage and complete
     * original per-source outputs before requesting Meta's separate current read proof. Never parse
     * this as a plain Iceberg split.
     */
    public static org.pangrova.protocol.v2.TaskAdmissionSealRequest require(
            TaskRequest task, ByteString approval) {
        var actual = projected(inspect(task));
        int n = actual.size();
        if (approval == null
                || approval.size() <= n + 34
                || !approval.startsWith(actual)
                || approval.substring(n, n + 32).equals(ByteString.copyFrom(new byte[32]))
                || Short.toUnsignedInt(
                                approval.substring(n + 32, n + 34)
                                        .asReadOnlyByteBuffer()
                                        .getShort())
                        >= 4096) throw denied();
        return CanonicalTaskAdmissionSeals.create(task);
    }

    /**
     * Compare complete per-source protobuf objects from the original Native report, not a pointer,
     * manifest text, HEAD check or semantic projection.
     */
    public static ByteString originalOutputs(String source, List<ArtifactObject> objects) {
        if (source.isBlank() || objects.size() < 2 || objects.size() > 32) throw denied();
        var md = Sha256Digests.sha256();
        md.update("PANGROVA-ANN-SOURCE-OUTPUTS-V1\0".getBytes(StandardCharsets.US_ASCII));
        md.update(ByteBuffer.allocate(4).putInt(objects.size()).array());
        var roles = new HashSet<String>();
        var ids = new HashSet<String>();
        var uris = new HashSet<String>();
        int last = -1;
        for (var o :
                objects.stream()
                        .sorted(Comparator.comparingInt(ArtifactObject::getOrdinal))
                        .toList()) {
            if (o.getScope() != ArtifactObjectScope.ARTIFACT_OBJECT_SCOPE_SOURCE_OBJECT
                    || !o.getSourceObjectId().equals(source)
                    || !roles.add(o.getObjectRole())
                    || o.getObjectRole().isBlank()
                    || !ids.add(o.getObjectId())
                    || o.getObjectId().isBlank()
                    || !uris.add(o.getOpaqueUri())
                    || o.getSizeBytes() <= 0
                    || !o.hasExactRevision()
                    || o.getOrdinal() <= last
                    || !o.getUnknownFields().asMap().isEmpty()
                    || o.getChecksum().getAlgorithm() != Checksum.Algorithm.ALGORITHM_SHA256
                    || o.getChecksum().getDigest().size() != 32) throw denied();
            last = o.getOrdinal();
            byte[] b = o.toByteArray();
            md.update(ByteBuffer.allocate(4).putInt(b.length).array());
            md.update(b);
        }
        if (!roles.contains("ROW_LOCATORS")) throw denied();
        return ByteString.copyFrom(md.digest());
    }

    private static ByteString digest(ByteString b) {
        return ByteString.copyFrom(Sha256Digests.sha256().digest(b.toByteArray()));
    }

    private static IllegalArgumentException denied() {
        return new IllegalArgumentException(
                "Missing exact physical ANN task, split or Native output evidence");
    }
}
