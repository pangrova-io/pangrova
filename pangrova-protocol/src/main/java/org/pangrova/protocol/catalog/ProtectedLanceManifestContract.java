package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.storage.ObjectRevisionCodec;
import org.pangrova.protocol.v2.*;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

/** Only an authenticated SQL planner / Worker may use the original manifest document.
 * This contract exposes fragment metadata, never raw DATA or Blob sidecars. */
public final class ProtectedLanceManifestContract {
    private ProtectedLanceManifestContract() {}
    public static final int MAX_BYTES = 8 << 20;
    public static ProtectedLanceTaskContract.Pin require(DatasetScanPartitionsRequest q,boolean signed) {
        var p=q.getProtectedManifestInput();var pin=ProtectedLanceTaskContract.Pin.decode(p.getOriginalPolicyPin());
        var r=q.getRetainedManifest();var v=ObjectRevisionCodec.decode(r.getRevision());
        String path="_pangrova/prepared/"+pin.fingerprint()+".manifest";
        var uri=java.net.URI.create(q.getDatasetUri());
        String scheme=v.provider().name().toLowerCase(java.util.Locale.ROOT);
        if (!q.hasProtectedManifestInput() || q.hasAcceptedSnapshot() || q.hasOriginalOssSelectedOwner()
                || q.hasOriginalOssBlobOwner() || q.hasOriginalOssBlobLocation() || q.hasDeleteSelection()
                || q.getIncludeOriginalFields() || !q.getOriginalSchemaAuthorizationScope().isEmpty()
                || !q.getUnknownFields().asMap().isEmpty() || !p.getUnknownFields().asMap().isEmpty()
                || !q.hasRetainedManifest() || q.getVersion()!=pin.version() || q.getPageSize()<1 || q.getPageSize()>256
                || !q.getHasCursor() && q.getAfterPartitionId()!=0 || q.getHasCursor() && q.getAfterPartitionId()<0
                || q.getDeadlineEpochMs()<=System.currentTimeMillis() || q.getCatalog().getCatalogName().isEmpty()
                || q.getCatalog().getCatalogRevision()<=0 || q.getCatalog().getCatalogIncarnationId().isEmpty()
                || !q.getCatalog().getConnectorProvider().equals("lance") || q.getSecurity().getTenantId().isEmpty()
                || q.getSecurity().getPrincipal().isEmpty() || p.getOriginalQueryId().isBlank() || p.getOriginalQueryId().length()>128
                || p.getOriginalAcceptanceSha256().size()!=32 || p.getOriginalAcceptanceSha256().equals(ByteString.copyFrom(new byte[32]))
                || signed && (p.getCoordinatorApproval().size()<65 || p.getCoordinatorApproval().size()>3072)
                || !signed && !p.getCoordinatorApproval().isEmpty()
                || !scheme.equals(uri.getScheme()) || pin.mode()==1 && !scheme.equals("s3") || uri.getHost()==null
                || uri.getPort()!=-1 || uri.getUserInfo()!=null || uri.getQuery()!=null || uri.getFragment()!=null
                || !uri.normalize().equals(uri) || uri.getRawPath()==null || !uri.getRawPath().endsWith(".lance")
                || !r.getRelativePath().equals(path) || !v.objectKey().equals(uri.getRawPath().substring(1)+"/"+path)
                || v.sizeBytes()<1 || v.sizeBytes()>MAX_BYTES || q.getMetadataBudgetBytes()!=v.sizeBytes()
                || p.getManifestDocument().size()!=v.sizeBytes()
                || !r.getContentSha256().equals(ProtocolChecksums.sha256(p.getManifestDocument()))
                || !pin.manifest().equals(java.util.HexFormat.of().formatHex(r.getContentSha256().getDigest().toByteArray()))
                || !isSha(q.getPhysicalSchemaSha256()))throw denied();
        return pin;
    }
    public static ByteString commandDigest(DatasetScanPartitionsRequest q) {
        var original=q.toBuilder().setProtectedManifestInput(q.getProtectedManifestInput().toBuilder().clearCoordinatorApproval()).build();
        require(original,false);return ProtocolChecksums.sha256(original.toByteString()).getDigest();
    }
    public static List<ScanPartitionDetail> page(DatasetScanPartitionsRequest q,DatasetScanPartitionsResult page,Map<String,Integer> sourceFields) {
        require(q,true);
        if(!page.getUnknownFields().asMap().isEmpty() || page.getVersion()!=q.getVersion()
                || !page.getManifestSha256().equals(q.getRetainedManifest().getContentSha256())
                || !page.getPhysicalSchemaSha256().equals(q.getPhysicalSchemaSha256())
                || page.hasAcceptedSnapshot() || page.hasRetainedManifest() || page.hasRetainedMetadataReadBytes()
                || page.hasSelectedRows() || page.hasOriginalOssBlobLocation() || page.hasNextFieldId()
                || page.getTotalPartitions()<0 || page.getTotalPartitions()>65536 || page.getPartitionsCount()>q.getPageSize()
                || page.getPartitionsCount()>page.getTotalPartitions() || page.getHasMore() && page.getPartitionsCount()!=q.getPageSize()
                || !page.getHasMore() && page.getNextPartitionId()!=0 || page.getOriginalFieldsCount()<1 || page.getOriginalFieldsCount()>256)throw denied();
        var ids=new HashSet<Integer>();
        var names=page.getOriginalFieldsList().stream().collect(Collectors.toUnmodifiableMap(v-> {
            if(!v.hasFieldId() || v.getFieldId()<0 || !ids.add(v.getFieldId()) || !v.getUnknownFields().asMap().isEmpty())throw denied();
            return v.getName();},LanceOriginalSourceField::getFieldId));
        if(!names.equals(sourceFields))throw denied();
        long prev=q.getHasCursor()?q.getAfterPartitionId():-1;
        for(var part:page.getPartitionsList()){
            if(part.getPartitionId()<=prev || part.getPartitionId()>=0xffff_ffffL || part.getPhysicalRows()<0
                    || part.hasVisibleRows() && (part.getVisibleRows()<0 || part.getVisibleRows()>part.getPhysicalRows())
                    || !part.getUnknownFields().asMap().isEmpty() || part.hasProtectedLanceScalarRead() || part.hasAcceptedSnapshot() || part.hasExactReadReceipts()
                    || part.hasExternalLance() || !part.getManifestSha256().equals(page.getManifestSha256())
                    || !part.getPhysicalSchemaSha256().equals(page.getPhysicalSchemaSha256())
                    || !part.getProtectedLanceSqlPin().equals(q.getProtectedManifestInput().getOriginalPolicyPin()))throw denied();
            prev=part.getPartitionId();
        }
        if(page.getHasMore() && page.getNextPartitionId()!=prev)throw denied();
        return page.getPartitionsList();
    }
    private static boolean isSha(Checksum value){return value.getAlgorithm()==Checksum.Algorithm.ALGORITHM_SHA256 && value.getDigest().size()==32;}
    private static SecurityException denied(){return new SecurityException("Different original protected Lance manifest");}
}
