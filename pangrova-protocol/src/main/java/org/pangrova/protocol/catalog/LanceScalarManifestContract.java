package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;
import java.util.Map;
import org.pangrova.protocol.v2.DatasetScanPartitionsRequest;
import org.pangrova.protocol.v2.DatasetScanPartitionsResult;
import org.pangrova.protocol.checksum.ProtocolChecksums;

/** Ordinary scalar metadata-only inspection. Never accepts the protected SQL field or exposes file receipts. */
public final class LanceScalarManifestContract {
    private LanceScalarManifestContract(){}
    public static OrdinaryLanceScalarPin require(DatasetScanPartitionsRequest q,boolean signed){
        if(q.hasProtectedManifestInput() || !q.hasOrdinaryScalarManifest())throw new IllegalArgumentException("Missing exact ordinary SQL manifestation");
        var s=q.getOrdinaryScalarManifest();var pin=OrdinaryLanceScalarPin.decode(s.getOriginalScalarPin());
        if (pin.ossBtree() && !q.getDatasetUri().startsWith("oss://")) {
            throw new IllegalArgumentException("B-tree preplanning requires the original OSS provider");
        }
        LancePrivateManifestPage.request(q,signed,!pin.ossBtree(),pin.version(),pin.fingerprint(),pin.manifest(),s.getUnknownFields(),
                s.getOriginalQueryId(),s.getOriginalAcceptanceSha256(),s.getCoordinatorApproval(),s.getManifestDocument());
        return pin;
    }
    public static ByteString commandDigest(DatasetScanPartitionsRequest q){
        var original=q.toBuilder().setOrdinaryScalarManifest(q.getOrdinaryScalarManifest().toBuilder().clearCoordinatorApproval()).build();
        require(original,false);return ProtocolChecksums.sha256(original.toByteString()).getDigest();
    }
    public static Map<String,Integer> fields(DatasetScanPartitionsRequest q,DatasetScanPartitionsResult p){
        require(q,true);return LancePrivateManifestPage.check(q,p,true,null);
    }
}
