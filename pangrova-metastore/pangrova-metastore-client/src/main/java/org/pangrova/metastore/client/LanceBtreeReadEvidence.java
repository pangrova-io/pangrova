package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.pangrova.common.enums.StorageType;
import org.pangrova.metastore.api.ImmutableRootRef.ObjectRef;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.catalog.LanceScalarIndexProposal;
import org.pangrova.protocol.catalog.NativeScalarIndexReadCodec;
import org.pangrova.protocol.catalog.enums.NativeScalarIndexReadProfile;
import org.pangrova.protocol.source.SourceSnapshotCodec;
import org.pangrova.protocol.v2.TaskRequest;

import java.io.DataInputStream;
import java.io.IOException;
import java.net.URI;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.TreeMap;

/** Compare the SDK selection to the original Meta query read on both sides of dispatch. */
final class LanceBtreeReadEvidence {
    private LanceBtreeReadEvidence() {}

    static void require(LanceScalarRead.Btree index, TaskRequest task) {
        var head = index.members().head();
        var source = task.getSplits(0).getFileDetail().getLanceScalarIndex().getAcceptedSnapshot();
        if (!source.getPhysicalSchemaSha256().getDigest().equals(head.schema())
                || !source.getTableId().equals(head.physicalId()) || source.getVersion() != head.version()
                || source.getTableGeneration() != head.generation() || !source.getDatasetUri().equals(head.uri())
                || !source.getMembershipId().equals(head.parent().orElseThrow().fingerprint())) throw invalid();
        require(task, index.fieldId(), head.rows(), head.parent().orElseThrow().manifest(),
                index.members().data(), index.members().indexes());
    }

    static void require(TaskRequest task, DataInputStream in) throws IOException {
        long rows = in.readLong();
        var manifest = ImmutableRootRefCodec.readObject(in);
        int count = in.readUnsignedShort();
        if (count < 2 || count > 264) throw invalid();
        var source = task.getSplits(0).getOpaqueLocation();
        var receipts = new ArrayList<ExactReceipt>(count);
        for (int i = 0; i < count; i++) receipts.add(receipt(source, ImmutableRootRefCodec.readObject(in)));
        int field = in.readInt(), data = in.readInt(), indexes = in.readInt();
        if (in.read() != -1 || data < 1 || data > 256 || indexes < 1 || indexes > 8
                || count != data + indexes) throw invalid();
        require(task, field, rows, receipt(source, manifest), receipts.subList(0, data), receipts.subList(data, count));
    }

    private static ExactReceipt receipt(String root, ObjectRef ref) {
        ref.requireLimit(8L << 20);
        String prefix = URI.create(root).getRawPath().substring(1) + "/";
        String key = ref.revision().objectKey();
        if (ref.revision().provider() != StorageType.OSS || !key.startsWith(prefix)) throw invalid();
        return new ExactReceipt(root + "/" + key.substring(prefix.length()), ref.revision(), ref.contentSha256());
    }

    private static void require(TaskRequest task, int field, long rows, ExactReceipt manifest,
            List<ExactReceipt> data, List<ExactReceipt> indexes) {
        var split = task.getSplits(0);
        var selected = split.getFileDetail().getLanceScalarIndex();
        var actual = NativeScalarIndexReadCodec.requireSelection(selected, split.getCatalog(),
                NativeScalarIndexReadProfile.OSS_SINGLE);
        var source = SourceSnapshotCodec.decode(selected.getAcceptedSnapshot(), split.getCatalog());
        var segment = LanceScalarIndexProposal.originalIndexId(source.membershipId());
        var uuid = ByteBuffer.allocate(16).putLong(segment.getMostSignificantBits()).putLong(segment.getLeastSignificantBits());
        if (!selected.getSegmentUuid().equals(ByteString.copyFrom(uuid.array()))
                || field != selected.getFieldId() || rows != selected.getPhysicalRows()
                || !actual.manifest().equals(manifest) || !selected.getFieldName().equals("id")
                || !source.tenant().equals(task.getSecurity().getTenantId())
                || !manifest.sha256().equals(HexFormat.of().formatHex(source.manifestSha256()))) throw invalid();
        var root = source.datasetUri() + "/";
        var objects = new TreeMap<String, ExactReceipt>();
        for (var file : data) {
            if (!file.uri().startsWith(root + "data/") || !file.uri().endsWith(".lance")
                    || objects.putIfAbsent(file.uri(), file) != null) throw invalid();
        }
        for (var file : indexes) {
            if (!file.uri().startsWith(root + "_indices/" + segment + "/")
                    || objects.putIfAbsent(file.uri(), file) != null) throw invalid();
        }
        var scope = new CatalogObjectMembership.Scope(source.exactRevisionScopeSha256(), source.datasetUri());
        var seal = CatalogObjectMembership.retained(scope, objects.values().stream()
                .map(file -> file.toMembershipReceipt(scope)).iterator());
        if (actual.completeDataObjects() != seal.objectCount(scope)
                || !actual.completeMembershipSha256().equals(seal.digest(scope))
                || actual.objects().stream().noneMatch(indexes::contains)
                || actual.objects().stream().anyMatch(file -> !file.equals(objects.get(file.uri())))) throw invalid();
    }

    private static SecurityException invalid() {
        return new SecurityException("OSS B-tree read differs from its exact authorized snapshot");
    }
}
