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
        if(!q.hasProtectedManifestInput() || q.hasOrdinaryScalarManifest())throw denied();
        LancePrivateManifestPage.request(q,signed,pin.mode()==1,pin.version(),pin.fingerprint(),pin.manifest(),
                p.getUnknownFields(),p.getOriginalQueryId(),p.getOriginalAcceptanceSha256(),p.getCoordinatorApproval(),p.getManifestDocument());
        return pin;
    }
    public static ByteString commandDigest(DatasetScanPartitionsRequest q) {
        var original=q.toBuilder().setProtectedManifestInput(q.getProtectedManifestInput().toBuilder().clearCoordinatorApproval()).build();
        require(original,false);return ProtocolChecksums.sha256(original.toByteString()).getDigest();
    }
    public static List<ScanPartitionDetail> page(DatasetScanPartitionsRequest q,DatasetScanPartitionsResult page,Map<String,Integer> sourceFields) {
        require(q,true);
        LancePrivateManifestPage.check(q,page,false,sourceFields);
        return page.getPartitionsList();
    }
    private static boolean isSha(Checksum value){return value.getAlgorithm()==Checksum.Algorithm.ALGORITHM_SHA256 && value.getDigest().size()==32;}
    private static SecurityException denied(){return new SecurityException("Different original protected Lance manifest");}
}
