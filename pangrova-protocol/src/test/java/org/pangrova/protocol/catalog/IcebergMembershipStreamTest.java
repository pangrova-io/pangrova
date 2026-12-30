package org.pangrova.protocol.catalog;

import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class IcebergMembershipStreamTest {
    @Test
    void releasesAnEarlyMatchOnlyAfterTheWholeOriginalVersionAndSealVerify() throws IOException {
        for (var provider : List.of(StorageType.S3,StorageType.OSS)) {
            String route=provider.name().toLowerCase(Locale.ROOT)+"://lake/table";
            var scope=new CatalogObjectMembership.Scope("11".repeat(32),route);
            var a=new CatalogObjectMembership.Receipt(scope.namespaceId(),route+"/data/one.parquet","winner-v1",19,"22".repeat(32));
            var b=new CatalogObjectMembership.Receipt(scope.namespaceId(),route+"/metadata/one.metadata.json","metadata-v1",21,"33".repeat(32));
            String fp="44".repeat(32),stable="55".repeat(32);
            var uuid=UUID.fromString("00000000-0000-0000-0000-000000000001");
            var plan=new CatalogWriteObjectReservation.Plan("q",fp,new SourceCatalogDeployment("lake","inc",2),"tenant","sales","orders",uuid,uuid,-1,provider,scope);
            var retained=new IcebergCatalogPublication.Retained(plan,b.uri(),43,1,
                    CatalogObjectMembership.retained(scope,List.of(a,b).iterator()).digest(scope),Map.of(a.uri(),a,b.uri(),b));
            var bytes=new ByteArrayOutputStream();
            var h=IcebergMembershipStream.write(retained,stable,bytes);
            String key="proof/native-membership/"+stable+"/"+fp+".bin";
            var rev=new ExactObjectRevision(provider,"66".repeat(32),key,"archive-v1",bytes.size());
            String policySha = "88".repeat(32);
            String proofUri = provider.name().toLowerCase(Locale.ROOT) + "://vault/proof";
            var policy = new ExactObjectRevision(provider,rev.scopeSha256(),"proof/native-policy/"+policySha+".bin","policy-v1",152);
            var ns = new IcebergMembershipStream.Namespace(proofUri,rev.scopeSha256(),"77".repeat(32),
                    policySha,policy,"99".repeat(32));
            String bodySha = Sha256Digests.sha256Hex(bytes.toByteArray());
            var expected=new IcebergMembershipStream.Original(h,ns,rev,bodySha);
            var pinned = new IcebergMembershipStream.SnapshotArchive(scope, stable, fp, h.snapshot(),
                    h.membershipSha256(), h.count(), ns, rev, bodySha);
            assertThat(IcebergMembershipStream.find(pinned, rev, a.uri(),
                    new ByteArrayInputStream(bytes.toByteArray()), () -> {})).contains(a);
            assertThat(IcebergMembershipStream.original(pinned,rev,h.sequence(),new ByteArrayInputStream(bytes.toByteArray()),()->{}))
                    .containsExactlyInAnyOrderEntriesOf(Map.of(a.uri(),a,b.uri(),b));
            assertThatThrownBy(()->IcebergMembershipStream.original(pinned,rev,h.sequence()+1,new ByteArrayInputStream(bytes.toByteArray()),()->{}))
                    .isInstanceOf(SecurityException.class);
            byte[] damaged=bytes.toByteArray();damaged[damaged.length-1]^=1;
            assertThatThrownBy(()->IcebergMembershipStream.original(pinned,rev,h.sequence(),new ByteArrayInputStream(damaged),()->{}))
                    .isInstanceOf(IOException.class);
            var another = new IcebergMembershipStream.SnapshotArchive(scope, stable, fp, h.snapshot() + 1,
                    h.membershipSha256(), h.count(), ns, rev, bodySha);
            assertThatThrownBy(() -> IcebergMembershipStream.find(another, rev, a.uri(),
                    new ByteArrayInputStream(bytes.toByteArray()), () -> {})).isInstanceOf(SecurityException.class);
            byte[] truncated = java.util.Arrays.copyOf(bytes.toByteArray(), bytes.size() - 1);
            assertThatThrownBy(() -> IcebergMembershipStream.find(pinned, rev, a.uri(),
                    new ByteArrayInputStream(truncated), () -> {})).isInstanceOf(IOException.class);
            var wrongPrefix = new ExactObjectRevision(provider,rev.scopeSha256(),"other/"+key,"archive-v1",bytes.size());
            assertThatThrownBy(()->new IcebergMembershipStream.Original(h,ns,wrongPrefix,bodySha))
                    .isInstanceOf(IllegalArgumentException.class);
            var wrongScope = new ExactObjectRevision(provider,"aa".repeat(32),key,"archive-v1",bytes.size());
            assertThatThrownBy(()->new IcebergMembershipStream.Original(h,ns,wrongScope,bodySha))
                    .isInstanceOf(IllegalArgumentException.class);
            var nestedPolicy = new ExactObjectRevision(provider,rev.scopeSha256(),"table/proof/native-policy/"+policySha+".bin","policy-v1",152);
            var nested = new IcebergMembershipStream.Namespace(route+"/proof",rev.scopeSha256(),"77".repeat(32),
                    policySha,nestedPolicy,"99".repeat(32));
            assertThatThrownBy(()->new IcebergMembershipStream.Original(h,nested,rev,bodySha))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThat(IcebergMembershipStream.find(expected,rev,a.uri(),new ByteArrayInputStream(bytes.toByteArray()),()->{})).contains(a);
            assertThat(IcebergMembershipStream.find(expected,rev,route+"/data/absent.parquet",new ByteArrayInputStream(bytes.toByteArray()),()->{})).isEmpty();
            byte[] altered=bytes.toByteArray();altered[altered.length-1]^=1;
            assertThatThrownBy(()->IcebergMembershipStream.find(expected,rev,a.uri(),new ByteArrayInputStream(altered),()->{})).isInstanceOf(IOException.class);
            var sibling=new ExactObjectRevision(provider,rev.scopeSha256(),key,"archive-v2",bytes.size());
            assertThatThrownBy(()->IcebergMembershipStream.find(expected,sibling,a.uri(),new ByteArrayInputStream(bytes.toByteArray()),()->{})).isInstanceOf(SecurityException.class);
        }
    }
}
