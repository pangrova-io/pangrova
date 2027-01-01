package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.protocol.source.DataSplitProtoCodec;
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
public final class LanceQualityTaskContract {
    public static final ByteString MARKER=ByteString.copyFrom(new byte[]{(byte)0xff,'L','Q','R'});
    private LanceQualityTaskContract() {}
    public static DataSplit split(CatalogExecutionBinding catalog,String source,String physicalId,String uri,ScanPartitionDetail fragment) {
        var pin=LanceQualityPin.decode(fragment.getLanceQualityPin());
        if (!catalog.getConnectorProvider().equals("lance") || catalog.getCatalogRevision()<=0 || catalog.getCatalogIncarnationId().isEmpty()
                || !source.startsWith(catalog.getCatalogName()+".") || source.split("\\.",-1).length!=3
                || !java.util.UUID.fromString(physicalId).toString().equals(physicalId)
                || !uri.startsWith("s3://") || !uri.endsWith("/"+physicalId+".lance")
                || !fragment.getProtectedLanceSqlPin().isEmpty() || !fragment.getOrdinaryLanceScalarPin().isEmpty() || fragment.hasProtectedLanceScalarRead() || fragment.hasOrdinaryLanceScalarRead() || fragment.hasLanceQualityRead() || fragment.hasAcceptedSnapshot() || fragment.hasExactReadReceipts() || fragment.hasExternalLance()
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
        digest.update("pangrova.lance.quality-fragment.v1\0".getBytes(java.nio.charset.StandardCharsets.US_ASCII));
        return split.setSplitId(HexFormat.of().formatHex(digest.digest(split.build().toByteArray()))).build();
    }
    public static String requireSplitId(DataSplit s) {
        var expected=split(s.getCatalog(),s.getSourceId(),s.getDataObjectId(),s.getOpaqueLocation(),s.getFileDetail().getScanPartition());
        if(!expected.equals(s))throw invalid();return s.getSplitId();
    }
    public static boolean candidate(TaskRequest task){
        return task.getSplitsList().stream().anyMatch(s->!s.getFileDetail().getScanPartition().getLanceQualityPin().isEmpty());
    }
    static void requirePartitionBudget(LanceQualityPin pin, int count) {
        if (count < 1 || count > (pin.blob() ? 128 : 256)) throw invalid();
    }
    public static java.util.List<DataSplit> requireRoster(TaskRequest task,int purpose,String expression){
        var all=ManagedReadPlan.requireEnvelope(task,256);var first=all.get(0);var initial=first.getFileDetail().getScanPartition();
        requirePartitionBudget(LanceQualityPin.decode(initial.getLanceQualityPin()), all.size());
        long previous=-1;
        for(var s:all){
            requireSplitId(s);var f=s.getFileDetail().getScanPartition();
            if(!first.getCatalog().equals(s.getCatalog()) || !first.getSourceId().equals(s.getSourceId()) || !first.getDataObjectId().equals(s.getDataObjectId())
                    || !first.getOpaqueLocation().equals(s.getOpaqueLocation()) || !initial.getLanceQualityPin().equals(f.getLanceQualityPin())
                    || !initial.getPhysicalSchemaSha256().equals(f.getPhysicalSchemaSha256()) || f.getPartitionId()<=previous)throw invalid();
            previous=f.getPartitionId();
        }
        if(purpose!=1 && purpose!=2)throw invalid();
        IcebergQualityPlan.require(ManagedReadPlan.parse(task.getSubstraitPlan()),first.getSourceId(),purpose,expression);
        return all;
    }
    public static String rosterDigest(TaskRequest task,int purpose,String expression){
        var digest=Sha256Digests.sha256();digest.update("pangrova.lance.quality-roster.v1\0".getBytes(java.nio.charset.StandardCharsets.US_ASCII));
        for(var split:requireRoster(task,purpose,expression)){
            var bytes=split.toByteArray();digest.update(ByteBuffer.allocate(4).putInt(bytes.length).array());digest.update(bytes);
        }
        return HexFormat.of().formatHex(digest.digest());
    }
    public static ByteString prefix(TaskRequest task,int purpose,String expression,ByteString intent,long revision,String pinSha){
        var splits=requireRoster(task,purpose,expression);var pin=LanceQualityPin.decode(splits.get(0).getFileDetail().getScanPartition().getLanceQualityPin());
        if (intent.isEmpty() || intent.size()>2048 || revision<=0 || !pin.originalPin().equals(pinSha)
                || !Sha256Digests.isSha256Hex(expression))throw invalid();
        var raw=ByteBuffer.allocate(4+1+32+2+intent.size()+8+32+32+32)
                .put(MARKER.toByteArray()).put((byte)purpose).put(HexFormat.of().parseHex(expression))
                .putShort((short)intent.size()).put(intent.toByteArray()).putLong(revision).put(HexFormat.of().parseHex(pinSha))
                .put(Sha256Digests.sha256().digest(task.getSubstraitPlan().toByteArray())).put(HexFormat.of().parseHex(rosterDigest(task,purpose,expression)));
        return ByteString.copyFrom(raw.array());
    }
    public static ByteString require(TaskRequest task,ByteString signed){
        if(!signed.startsWith(MARKER) || signed.size()>4096)throw invalid();
        var b=signed.asReadOnlyByteBuffer();
        if(b.remaining()<143)throw invalid();b.position(4);int purpose=Byte.toUnsignedInt(b.get());
        byte[] exp=new byte[32];b.get(exp);int n=Short.toUnsignedInt(b.getShort());
        if(n<1||n>2048||b.remaining()<=n+8+32+32+32)throw invalid();
        byte[] body=new byte[n];b.get(body);long revision=b.getLong();byte[] digest=new byte[32];b.get(digest);
        var expected=prefix(task,purpose,HexFormat.of().formatHex(exp),ByteString.copyFrom(body),revision,HexFormat.of().formatHex(digest));
        if(!signed.startsWith(expected)||signed.size()==expected.size())throw invalid();return expected;
    }
    private static IllegalArgumentException invalid(){return new IllegalArgumentException("Different original Lance quality child and task");}
}
