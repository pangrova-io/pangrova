package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.protocol.source.DataSplitProtoCodec;
import org.pangrova.protocol.source.SourceSnapshotCodec;
import org.pangrova.protocol.catalog.enums.NativeScalarIndexReadProfile;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.FileFormat;
import org.pangrova.protocol.v2.FileSplitDetail;
import org.pangrova.protocol.v2.ScanPartitionDetail;
import org.pangrova.protocol.v2.TaskRequest;
import java.nio.ByteBuffer;
import java.util.HexFormat;

/** A query-scoped planning split, never a Native file partition and never a raw data grant. */
@Internal
public final class OrdinaryLanceScalarTaskContract {
    public static final ByteString MARKER=ByteString.copyFrom(new byte[]{(byte)0xff,'L','S','R'});
    private OrdinaryLanceScalarTaskContract() {}
    public static DataSplit split(CatalogExecutionBinding catalog,String source,String physicalId,String uri,ScanPartitionDetail fragment) {
        var pin=OrdinaryLanceScalarPin.decode(fragment.getOrdinaryLanceScalarPin());
        if (pin.ossBtree() || !catalog.getConnectorProvider().equals("lance") || catalog.getCatalogRevision()<=0 || catalog.getCatalogIncarnationId().isEmpty()
                || !source.startsWith(catalog.getCatalogName()+".") || source.split("\\.",-1).length!=3
                || !java.util.UUID.fromString(physicalId).toString().equals(physicalId)
                || !uri.startsWith("s3://") || !uri.endsWith("/"+physicalId+".lance")
                || !fragment.getProtectedLanceSqlPin().isEmpty() || fragment.hasProtectedLanceScalarRead() || fragment.hasOrdinaryLanceScalarRead() || fragment.hasLanceQualityRead() || !fragment.getLanceQualityPin().isEmpty() || fragment.hasAcceptedSnapshot() || fragment.hasExactReadReceipts() || fragment.hasExternalLance()
                || !fragment.getUnknownFields().asMap().isEmpty() || fragment.getPartitionId()<0 || fragment.getPartitionId()>=0xffff_ffffL
                || fragment.getPhysicalRows()<0 || fragment.hasVisibleRows() && (fragment.getVisibleRows()<0 || fragment.getVisibleRows()>fragment.getPhysicalRows())
                || fragment.getManifestSha256().getAlgorithm()!=org.pangrova.protocol.v2.Checksum.Algorithm.ALGORITHM_SHA256
                || !java.util.HexFormat.of().formatHex(fragment.getManifestSha256().getDigest().toByteArray()).equals(pin.manifest())
                || fragment.getPhysicalSchemaSha256().getAlgorithm()!=org.pangrova.protocol.v2.Checksum.Algorithm.ALGORITHM_SHA256
                || fragment.getPhysicalSchemaSha256().getDigest().size()!=32)throw invalid();
        var split=DataSplit.newBuilder().setConnectorId("lance").setSourceId(source).setDataObjectId(physicalId)
                .setCatalog(catalog).setOpaqueLocation(uri).setSourceSnapshot(Long.toString(pin.version()))
                .setFileDetail(FileSplitDetail.newBuilder().setFileFormat(FileFormat.FILE_FORMAT_LANCE).setScanPartition(fragment));
        var digest=Sha256Digests.sha256();
        digest.update("pangrova.lance.ordinary-scalar-fragment.v1\0".getBytes(java.nio.charset.StandardCharsets.US_ASCII));
        return split.setSplitId(HexFormat.of().formatHex(digest.digest(split.build().toByteArray()))).build();
    }
    public static String requireSplitId(DataSplit s) {
        var expected=split(s.getCatalog(),s.getSourceId(),s.getDataObjectId(),s.getOpaqueLocation(),s.getFileDetail().getScanPartition());
        if(!expected.equals(s))throw invalid();return s.getSplitId();
    }
    public static boolean ossBtree(TaskRequest task) {
        return task.getSplitsCount() == 1 && task.getSplits(0).getFileDetail().hasLanceScalarIndex()
                && task.getSplits(0).getOpaqueLocation().startsWith("oss://");
    }

    public static boolean candidate(TaskRequest task){
        return ossBtree(task) || task.getSplitsList().stream().anyMatch(s->!s.getFileDetail().getScanPartition().getOrdinaryLanceScalarPin().isEmpty());
    }
    public static java.util.List<DataSplit> requireRoster(TaskRequest task){
        var all=ManagedReadPlan.requireEnvelope(task,256);var first=all.get(0);var initial=first.getFileDetail().getScanPartition();
        if (ossBtree(task)) {
            var selection = first.getFileDetail().getLanceScalarIndex();
            var plan = ManagedReadPlan.parse(task.getSubstraitPlan());
            var canonical = NativeScalarIndexReadCodec.split(first.getSourceId(), selection, plan,
                    NativeScalarIndexReadProfile.OSS_SINGLE);
            if (!first.equals(canonical) || !"id".equals(selection.getFieldName())) throw invalid();
            requirePlan(task.getSubstraitPlan(), first.getSourceId());
            return all;
        }
        long previous=-1;
        for(var s:all){
            requireSplitId(s);var f=s.getFileDetail().getScanPartition();
            if(!first.getCatalog().equals(s.getCatalog()) || !first.getSourceId().equals(s.getSourceId()) || !first.getDataObjectId().equals(s.getDataObjectId())
                    || !first.getOpaqueLocation().equals(s.getOpaqueLocation()) || !initial.getOrdinaryLanceScalarPin().equals(f.getOrdinaryLanceScalarPin())
                    || !initial.getPhysicalSchemaSha256().equals(f.getPhysicalSchemaSha256()) || f.getPartitionId()<=previous)throw invalid();
            previous=f.getPartitionId();
        }
        requirePlan(task.getSubstraitPlan(),first.getSourceId());
        return all;
    }
    public static String rosterDigest(TaskRequest task){
        var digest=Sha256Digests.sha256();digest.update("pangrova.lance.ordinary-scalar-roster.v1\0".getBytes(java.nio.charset.StandardCharsets.US_ASCII));
        for(var split:requireRoster(task)){
            var bytes=split.toByteArray();digest.update(ByteBuffer.allocate(4).putInt(bytes.length).array());digest.update(bytes);
        }
        return HexFormat.of().formatHex(digest.digest());
    }
    public static DataSplit requireShape(TaskRequest task){return requireRoster(task).get(0);}
    /** Rebind all private LST1 fields, including the exact original retained plan and split. */
    public static ByteString require(TaskRequest task,ByteString approval){
        var split=requireShape(task);
        if(!approval.startsWith(MARKER) || approval.size()<6 || approval.size()>3072)throw invalid();
        var all=approval.asReadOnlyByteBuffer();all.position(4);int n=Short.toUnsignedInt(all.getShort());
        if(n<1 || n>1800 || n>all.remaining())throw invalid();
        var raw=approval.substring(6,6+n);var b=raw.asReadOnlyByteBuffer();
        if (ossBtree(task)) {
            requireBtree(task, split, b);
            return raw;
        }
        var p = OrdinaryLanceScalarPin.decode(split.getFileDetail().getScanPartition().getOrdinaryLanceScalarPin());
        if(p.ossBtree() || b.remaining()<5 || b.getInt()!=0x4c535431)throw invalid();
        String tenant=text(b),catalog=text(b),schema=text(b),table=text(b),id=text(b),uri=text(b),inc=text(b);
        if(!tenant.equals(task.getSecurity().getTenantId()) || !(catalog+"."+schema+"."+table).equals(split.getSourceId())
                || !id.equals(split.getDataObjectId()) || !uri.equals(split.getOpaqueLocation()) || !inc.equals(split.getCatalog().getCatalogIncarnationId())
                || b.remaining()!=5*Long.BYTES+6*32 || b.getLong()<=0 || b.getLong()!=split.getCatalog().getCatalogRevision()
                || sha(b).equals("0".repeat(64)) || b.getLong()!=p.revision() || b.getLong()!=p.version() || b.getLong()!=p.headRevision()
                || !sha(b).equals(p.ownerSource()) || !sha(b).equals(p.fingerprint()) || !sha(b).equals(p.manifest())
                || !sha(b).equals(Sha256Digests.sha256Hex(task.getSubstraitPlan().toByteArray()))
                || !sha(b).equals(rosterDigest(task)) || b.hasRemaining())throw invalid();
        return raw;
    }
    private static void requireBtree(TaskRequest task, DataSplit split, ByteBuffer b) {
        if (b.remaining() < 5 || b.getInt() != 0x4c425431) throw invalid();
        var wire = split.getFileDetail().getLanceScalarIndex().getAcceptedSnapshot();
        var source = SourceSnapshotCodec.decode(wire, split.getCatalog());
        String tenant = text(b), catalog = text(b), schema = text(b), table = text(b);
        if (!tenant.equals(source.tenant()) || !tenant.equals(task.getSecurity().getTenantId())
                || !catalog.equals(source.deployment().catalog())
                || !(catalog + "." + schema + "." + table).equals(split.getSourceId())
                || !text(b).equals(source.tableId()) || !text(b).equals(source.datasetUri())
                || !text(b).equals(source.deployment().incarnation())
                || b.remaining() != 5 * Long.BYTES + 6 * 32
                || b.getLong() != source.generation() || b.getLong() != source.deployment().revision()
                || !sha(b).equals(source.exactRevisionScopeSha256()) || b.getLong() <= 0
                || b.getLong() != source.version() || b.getLong() != Math.addExact(source.version(), 1)
                || sha(b).equals("0".repeat(64)) || !sha(b).equals(source.membershipId())
                || !sha(b).equals(HexFormat.of().formatHex(source.manifestSha256()))
                || !sha(b).equals(Sha256Digests.sha256Hex(task.getSubstraitPlan().toByteArray()))
                || !sha(b).equals(rosterDigest(task)) || b.hasRemaining()) throw invalid();
    }

    /** Single admitted SQL relation; never a table function, file URI, extension relation, nested source or writer. */
    public static java.util.List<String> requirePlan(ByteString bytes,String source){
        var plan=ManagedReadPlan.parse(bytes);
        if(plan.getRelationsCount()!=1 || !plan.getRelations(0).hasRoot() || plan.hasAdvancedExtensions())throw invalid();
        var r=plan.getRelations(0).getRoot().getInput();
        for(int depth=0;depth<48;depth++){
            if(!r.getUnknownFields().asMap().isEmpty())throw invalid();
            switch(r.getRelTypeCase()){
                case PROJECT -> r=r.getProject().getInput();
                case FILTER -> r=r.getFilter().getInput();
                case SORT -> r=r.getSort().getInput();
                case FETCH -> r=r.getFetch().getInput();
                case AGGREGATE -> r=r.getAggregate().getInput();
                case READ -> {
                    var read=r.getRead();
                    if(!read.hasNamedTable() || read.getNamedTable().getNamesCount()!=3 || read.getNamedTable().hasAdvancedExtension()
                            || read.hasAdvancedExtension() || !String.join(".",read.getNamedTable().getNamesList()).equals(source))throw invalid();
                    // Inspect expressions too: a subquery must not smuggle in another scan.
                    int[] count={0,0};inspect(plan.getRelations(0),0,count);
                    if(count[1]!=1)throw invalid();
                    var names=java.util.List.copyOf(read.getBaseSchema().getNamesList());
                    if(names.isEmpty() || names.size()>256 || names.stream().anyMatch(String::isBlank)
                            || names.size()!=new java.util.HashSet<>(names).size())throw invalid();
                    return names;
                }
                default -> throw invalid();
            }
        }
        throw invalid();
    }
    private static void inspect(com.google.protobuf.Message m,int depth,int[] count){
        if(depth>64 || ++count[0]>16384 || !m.getUnknownFields().asMap().isEmpty())throw invalid();
        if(m instanceof io.substrait.proto.ReadRel)count[1]++;
        for(var entry:m.getAllFields().entrySet()){
            var field=entry.getKey();
            if(field.getJavaType()!=com.google.protobuf.Descriptors.FieldDescriptor.JavaType.MESSAGE)continue;
            var name=field.getName();
            if(name.equals("subquery") || name.equals("advanced_extension") || name.equals("advanced_extensions"))throw invalid();
            if(field.isRepeated())for(var v:(java.util.List<?>)entry.getValue())inspect((com.google.protobuf.Message)v,depth+1,count);
            else inspect((com.google.protobuf.Message)entry.getValue(),depth+1,count);
        }
    }
    private static String text(ByteBuffer b){
        if(b.remaining()<2)throw invalid();int n=Short.toUnsignedInt(b.getShort());if(n==0 || n>b.remaining())throw invalid();
        var v=new byte[n];b.get(v);var s=ByteString.copyFrom(v);if(!s.isValidUtf8())throw invalid();return s.toStringUtf8();
    }
    private static String sha(ByteBuffer b){if(b.remaining()<32)throw invalid();var h=new byte[32];b.get(h);return HexFormat.of().formatHex(h);}
    private static IllegalArgumentException invalid(){return new IllegalArgumentException("Different original ordinary Lance scalar SQL task");}
}
