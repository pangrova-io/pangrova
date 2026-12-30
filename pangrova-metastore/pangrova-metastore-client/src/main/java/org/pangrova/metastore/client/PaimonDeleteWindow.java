package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.pangrova.protocol.catalog.PaimonMutationTaskContract;
import org.pangrova.protocol.v2.TaskRequest;

import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.UUID;

import static org.pangrova.metastore.client.SourceCatalogIntentCodec.digestBytes;
import static org.pangrova.metastore.client.WorkerRegistryIntentCodec.require;
import static org.pangrova.metastore.client.WorkerRegistryIntentCodec.sha256;

/** A matched DELETE cannot borrow another table, actor, original snapshot or SDK bucket group. */
final class PaimonDeleteWindow {
    static final ByteString PREFIX = ByteString.copyFromUtf8(PaimonMutationTaskContract.WINDOW);

    private static final ByteString MERGE=ByteString.copyFromUtf8(PaimonMutationTaskContract.MERGE_WINDOW);

    private PaimonDeleteWindow() {}

    private static ByteString prefix(ByteString id){return id.startsWith(MERGE)?MERGE:PREFIX;}

    static ByteString identity(PaimonCatalogClient.Schema row, String acceptance, TaskRequest task,org.pangrova.protocol.catalog.PaimonMutationActions actions) {
        boolean oss=PaimonMutationTaskContract.signedOss(PaimonMutationTaskContract.prefix(task,actions));
        boolean merge=actions.modeTag()==2;
        var head = row.published().orElseThrow();
        String source = String.join(".", row.catalog(), row.schema(), row.table());
        int groups = task.getSplitsCount();
        require(groups > 0 && groups <= 16 && head.snapshot() > 0
                && task.getSplitsList().stream().allMatch(s -> s.getSourceId().equals(source)
                && s.getSourceSnapshot().equals(Long.toString(head.snapshot()))), "Unbound original Paimon DELETE input");
        var target = SourceCatalogIntentCodec.encode(out -> {
            out.writeBytes(merge?"PANGROVA-META-PAIMON-ORDERED-MERGE-WINDOW-V1\0":"PANGROVA-META-PAIMON-CURRENT-DELETE-WINDOW-V1\0");
            if(oss)out.writeBytes("OSS\0");
            if(merge)out.writeByte(actions.mask());
            for (String value : java.util.List.of(row.tenant(), row.actor(), row.catalog(), row.incarnation(), row.schema(), row.table())) {
                text(out, value);
            }
            out.writeLong(row.authorizationRevision()); out.writeLong(row.catalogRevision());
            uuid(out, row.uuid()); out.writeLong(row.schemaId()); uuid(out, row.currentReference());
            out.write(digestBytes(row.declarationSha256())); out.write(digestBytes(row.schemaSha256()));
            out.writeLong(head.applied()); out.writeLong(head.snapshot()); out.write(digestBytes(head.requestDigest()));
            out.write(digestBytes(acceptance));
        });
        return (merge?MERGE:PREFIX).concat(sha256(ByteString.copyFrom(target))).concat(source(source, Long.toString(head.snapshot()),merge,oss))
                .concat(ByteString.copyFrom(digestBytes(row.schemaSha256()))).concat(ByteString.copyFrom(merge?new byte[] {(byte)actions.mask(),(byte)(groups|(oss?0x80:0))}:new byte[] {(byte)(groups|(oss?0x80:0))}));
    }

    static boolean matches(ByteString id) {
        var prefix=prefix(id);
        if (!id.startsWith(prefix)) return false;
        boolean merge=prefix.equals(MERGE);
        require(id.size() == prefix.size()+(merge?98:97) && groups(id)>0 && groups(id)<=16
                && (!merge || org.pangrova.protocol.catalog.PaimonMutationActions.decode(2, Byte.toUnsignedInt(id.byteAt(id.size()-2))).modeTag()==2)
                && !id.substring(prefix.size(), prefix.size()+32).equals(ByteString.copyFrom(new byte[32]))
                && !id.substring(prefix(id).size()+32,prefix(id).size()+64).equals(ByteString.copyFrom(new byte[32])),
                "Malformed original Paimon DELETE window");
        return true;
    }

    static void requireCoverage(ByteString id, org.pangrova.protocol.v2.CoverageReport coverage) {
        require(coverage.getSourceSnapshotsCount()==1,"Missing original DELETE source");
        var original = coverage.getSourceSnapshots(0);
        require(matches(id) && coverage.getSourceSnapshotsCount()==1 && coverage.getExpectedWorkUnits()==groups(id)
                && coverage.getCompletedWorkUnits()==groups(id) && original.getExpectedWorkUnits()==groups(id)
                && original.getCompletedWorkUnits()==groups(id) && id.substring(prefix(id).size()+32,prefix(id).size()+64)
                        .equals(source(original.getSourceId(),original.getSnapshotId(),id.startsWith(MERGE),oss(id))), "Foreign original DELETE coverage");
    }

    static final int MAX_PROOF=6144;

    static ByteString encode(ByteString window,org.pangrova.protocol.v2.TaskAdmissionSealRequest seal,
            org.pangrova.protocol.v2.TaskReport report,byte[] fragment){
        require(fragment!=null && fragment.length>0 && report.getSerializedSize()>0
                && (long)fragment.length+report.getSerializedSize()+4<=MAX_PROOF,"Original Paimon DELETE evidence exceeds bound");
        var fixed=org.pangrova.protocol.catalog.PaimonFixedWorkerWriteReceipt.decode(fragment);
        require(fixed.seal().equals(seal) && report.getAttempt().equals(seal.getAttempt())
                && fixed.mode()==(window.startsWith(MERGE)?org.pangrova.protocol.catalog.enums.PaimonFixedWriteMode.PRIMARY_KEY_MERGE
                        :org.pangrova.protocol.catalog.enums.PaimonFixedWriteMode.PRIMARY_KEY_DELETE)
                && matches(window) && window.substring(prefix(window).size()+64,prefix(window).size()+96).equals(ByteString.copyFrom(digestBytes(fixed.seedSha256())))
                && fixed.results().stream().flatMap(b->b.outputs().stream()).allMatch(o->o.object().revision().provider()==(oss(window)
                        ?org.pangrova.common.enums.StorageType.OSS:org.pangrova.common.enums.StorageType.S3))
                && report.getOutputManifestChecksum().getDigest().equals(sha256(ByteString.copyFrom(fragment))),
                "Mismatched original Paimon DELETE SDK seal, seed, mode or Native report");
        return ByteString.copyFrom(SourceCatalogIntentCodec.encode(out->{
            SourceCatalogIntentCodec.frame(out,report.toByteArray()); SourceCatalogIntentCodec.frame(out,fragment);
        }));
    }

    record Original(ByteString report,org.pangrova.protocol.v2.TaskAdmissionSealRequest seal) {}
    static Original decode(ByteString window,ByteString raw) throws IOException {
        if(raw.size()<5 || raw.size()>MAX_PROOF)throw new IOException("Invalid original Paimon DELETE evidence size");
        var buffer=raw.asReadOnlyByteBuffer();
        int size=Short.toUnsignedInt(buffer.getShort()); if(size==0 || size>buffer.remaining()-2)throw new IOException("Malformed DELETE report frame");
        ByteString first=raw.substring(2,2+size);buffer.position(2+size);
        int remaining=Short.toUnsignedInt(buffer.getShort());
        if(remaining==0 || remaining!=buffer.remaining())throw new IOException("Malformed DELETE result frame");
        byte[] fragment=new byte[remaining];buffer.get(fragment);
        var report=org.pangrova.protocol.v2.TaskReport.parseFrom(first);
        var fixed=org.pangrova.protocol.catalog.PaimonFixedWorkerWriteReceipt.decode(fragment);
        require(raw.equals(encode(window,fixed.seal(),report,fragment)),"Noncanonical Paimon DELETE evidence");
        return new Original(first,fixed.seal());
    }
    private static int groups(ByteString id) { return Byte.toUnsignedInt(id.byteAt(id.size()-1))&0x7f; }
    private static boolean oss(ByteString id) {return id.byteAt(id.size()-1)<0;}
    private static ByteString source(String id, String snapshot, boolean merge,boolean oss) {
        return sha256(ByteString.copyFrom(SourceCatalogIntentCodec.encode(out -> {
            out.writeBytes(merge?"PANGROVA-META-PAIMON-MERGE-COVERAGE-V1\0":"PANGROVA-META-PAIMON-DELETE-COVERAGE-V1\0"); if(oss)out.writeBytes("OSS\0"); text(out,id); text(out,snapshot);
        })));
    }
    private static void text(DataOutputStream out, String value) throws IOException {
        SourceCatalogIntentCodec.frame(out,value.getBytes(StandardCharsets.UTF_8));
    }
    private static void uuid(DataOutputStream out, UUID uuid) throws IOException {
        out.writeLong(uuid.getMostSignificantBits()); out.writeLong(uuid.getLeastSignificantBits());
    }
}
