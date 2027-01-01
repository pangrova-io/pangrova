package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.storage.ObjectRevisionCodec;
import org.pangrova.protocol.v2.*;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

/** Only the common shape of an already authenticated single-object metadata parser, never a task or object grant. */
final class LancePrivateManifestPage {
    private LancePrivateManifestPage(){}
    static void request(DatasetScanPartitionsRequest q,boolean signed,boolean s3Only,long version,String fingerprint,String manifest,
            com.google.protobuf.UnknownFieldSet unknown,String query,ByteString accepted,ByteString signature,ByteString document) {
        var r=q.getRetainedManifest();var v=ObjectRevisionCodec.decode(r.getRevision());
        String path="_pangrova/prepared/"+fingerprint+".manifest";
        var uri=java.net.URI.create(q.getDatasetUri());
        String scheme=v.provider().name().toLowerCase(java.util.Locale.ROOT);
        if ((q.hasProtectedManifestInput()?1:0)+(q.hasOrdinaryScalarManifest()?1:0)+(q.hasQualityManifest()?1:0)!=1 || q.hasAcceptedSnapshot() || q.hasOriginalOssSelectedOwner()
                || q.hasOriginalOssBlobOwner() || q.hasOriginalOssBlobLocation() || q.hasDeleteSelection()
                || q.getIncludeOriginalFields() || !q.getOriginalSchemaAuthorizationScope().isEmpty()
                || !q.getUnknownFields().asMap().isEmpty() || !unknown.asMap().isEmpty()
                || !q.hasRetainedManifest() || q.getVersion()!=version || q.getPageSize()<1 || q.getPageSize()>256
                || !q.getHasCursor() && q.getAfterPartitionId()!=0 || q.getHasCursor() && q.getAfterPartitionId()<0
                || q.getDeadlineEpochMs()<=System.currentTimeMillis() || q.getCatalog().getCatalogName().isEmpty()
                || q.getCatalog().getCatalogRevision()<=0 || q.getCatalog().getCatalogIncarnationId().isEmpty()
                || !q.getCatalog().getConnectorProvider().equals("lance") || q.getSecurity().getTenantId().isEmpty()
                || q.getSecurity().getPrincipal().isEmpty() || query.isBlank() || query.length()>128
                || accepted.size()!=32 || accepted.equals(ByteString.copyFrom(new byte[32]))
                || signed && (signature.size()<65 || signature.size()>3072)
                || !signed && !signature.isEmpty()
                || !scheme.equals(uri.getScheme()) || s3Only && !scheme.equals("s3") || uri.getHost()==null
                || uri.getPort()!=-1 || uri.getUserInfo()!=null || uri.getQuery()!=null || uri.getFragment()!=null
                || !uri.normalize().equals(uri) || uri.getRawPath()==null || !uri.getRawPath().endsWith(".lance")
                || !r.getRelativePath().equals(path) || !v.objectKey().equals(uri.getRawPath().substring(1)+"/"+path)
                || v.sizeBytes()<1 || v.sizeBytes()>ProtectedLanceManifestContract.MAX_BYTES || q.getMetadataBudgetBytes()!=v.sizeBytes()
                || document.size()!=v.sizeBytes()
                || !r.getContentSha256().equals(ProtocolChecksums.sha256(document))
                || !manifest.equals(java.util.HexFormat.of().formatHex(r.getContentSha256().getDigest().toByteArray()))
                || !isSha(q.getPhysicalSchemaSha256()))throw denied();
    }
    static Map<String,Integer> check(DatasetScanPartitionsRequest q,DatasetScanPartitionsResult page,boolean ordinary,Map<String,Integer> expected){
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
        if(expected!=null && !names.equals(expected))throw denied();
        long prev=q.getHasCursor()?q.getAfterPartitionId():-1;
        for(var part:page.getPartitionsList()){
            if(part.getPartitionId()<=prev || part.getPartitionId()>=0xffff_ffffL || part.getPhysicalRows()<0
                    || part.hasVisibleRows() && (part.getVisibleRows()<0 || part.getVisibleRows()>part.getPhysicalRows())
                    || !part.getUnknownFields().asMap().isEmpty() || part.hasProtectedLanceScalarRead() || part.hasOrdinaryLanceScalarRead() || part.hasLanceQualityRead() || part.hasAcceptedSnapshot() || part.hasExactReadReceipts()
                    || part.hasExternalLance() || !part.getManifestSha256().equals(page.getManifestSha256())
                    || !part.getPhysicalSchemaSha256().equals(page.getPhysicalSchemaSha256())
                    || !(q.hasQualityManifest() ? part.getProtectedLanceSqlPin().isEmpty() && part.getOrdinaryLanceScalarPin().isEmpty()
                            && part.getLanceQualityPin().equals(q.getQualityManifest().getOriginalQualityPin())
                        : part.getLanceQualityPin().isEmpty() && (ordinary ? part.getProtectedLanceSqlPin().isEmpty()
                            && part.getOrdinaryLanceScalarPin().equals(q.getOrdinaryScalarManifest().getOriginalScalarPin())
                        : part.getOrdinaryLanceScalarPin().isEmpty() && part.getProtectedLanceSqlPin().equals(q.getProtectedManifestInput().getOriginalPolicyPin()))))throw denied();
            prev=part.getPartitionId();
        }
        if(page.getHasMore() && page.getNextPartitionId()!=prev)throw denied();
        return names;
    }
    private static boolean isSha(Checksum value){return value.getAlgorithm()==Checksum.Algorithm.ALGORITHM_SHA256 && value.getDigest().size()==32;}
    private static IllegalArgumentException denied(){return new IllegalArgumentException("Foreign private SQL manifest page");}
}
