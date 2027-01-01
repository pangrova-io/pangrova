package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;
import java.util.Map;
import org.pangrova.protocol.v2.DatasetScanPartitionsRequest;
import org.pangrova.protocol.v2.DatasetScanPartitionsResult;
import org.pangrova.protocol.checksum.ProtocolChecksums;

/** Original quality metadata-only inspection. Never accepts the protected SQL field or exposes file receipts. */
public final class LanceQualityManifestContract {
    private LanceQualityManifestContract(){}
    public static LanceQualityPin require(DatasetScanPartitionsRequest q,boolean signed){
        if(q.hasProtectedManifestInput() || q.hasOrdinaryScalarManifest() || !q.hasQualityManifest())throw new IllegalArgumentException("Missing exact borrowed quality manifestation");
        var s=q.getQualityManifest();var pin=LanceQualityPin.decode(s.getOriginalQualityPin());
        LanceQualityTaskContract.requirePartitionBudget(pin, q.getPageSize());
        LancePrivateManifestPage.request(q,signed,true,pin.version(),pin.fingerprint(),pin.manifest(),s.getUnknownFields(),
                s.getOriginalChildId(),s.getOriginalParentAcceptanceSha256(),s.getCoordinatorApproval(),s.getManifestDocument());
        return pin;
    }
    public static ByteString commandDigest(DatasetScanPartitionsRequest q){
        var original=q.toBuilder().setQualityManifest(q.getQualityManifest().toBuilder().clearCoordinatorApproval()).build();
        require(original,false);return ProtocolChecksums.sha256(original.toByteString()).getDigest();
    }
    public static Map<String,Integer> fields(DatasetScanPartitionsRequest q,DatasetScanPartitionsResult p){
        require(q,true);return LancePrivateManifestPage.check(q,p,true,null);
    }
}
