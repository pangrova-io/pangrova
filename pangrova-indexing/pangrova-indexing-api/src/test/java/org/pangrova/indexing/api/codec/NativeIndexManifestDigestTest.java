package org.pangrova.indexing.api.codec;

import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;

import java.util.List;
import java.util.Locale;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;

/** Golden vectors from the established publisher's canonical metadata transcript, not provider I/O. */
class NativeIndexManifestDigestTest {
    private static final String SHA = "ab".repeat(32).toUpperCase(Locale.ROOT);
    private static final String SCOPE = "cd".repeat(32);
    private static final NativeIndexManifestDigest.Identity IDENTITY = new NativeIndexManifestDigest.Identity(
            "tenant", "idx", "VECTOR_INDEX", "7", "cat.db.items", "42", "BUILD",
            "ea960d205a9f2a888e7706362f9fe70df93df26d844782adf44ec54a05811e39", "FORBID",
            "fixture-native-format", 1, 2, SHA, "fixture-writer");

    @Test
    void issuedVectorRosterMatchesTheIndependentMetaPublicationCheck() {
        String artifact="10000000-0000-4000-8000-000000000001";
        String job="index-build:tenant-"+org.pangrova.common.crypto.Sha256Digests.sha256Hex("tenant").substring(0,32)
                +":"+artifact+":generation:1:attempt:"+"0b".repeat(32);
        var identity=new NativeIndexManifestDigest.Identity("tenant",artifact,"VECTOR_INDEX","1","lake.db.t","42","BUILD","01".repeat(32),
                "FORBID","pangrova.hnsw.segment",1,2,"02".repeat(32),"fixed-worker");
        var members=new java.util.ArrayList<NativeIndexManifestDigest.Member>();
        var roles=List.of("HNSW_GRAPH","RAW_VECTORS","ROW_LOCATORS");
        for(int i=0;i<roles.size();i++){
            String key="output/attempt-"+org.pangrova.common.crypto.Sha256Digests.sha256Hex(job+":map:0:13")+"/object-"+i;
            members.add(new NativeIndexManifestDigest.Member("id-"+i,"s3://test-bucket/"+key,roles.get(i),"split-A",i,"SOURCE_OBJECT",
                    8,3,"03".repeat(32),"","v"+i,Optional.of(new ExactObjectRevision(StorageType.S3,"04".repeat(32),key,"v"+i,8))));
        }
        assertThat(NativeIndexManifestDigest.compute(identity,members)).isEqualTo("8b54595fd49cec28d0446eca66c54626bc7c4aeb5fcbb59aa9bddea5a7503808");
    }

    @Test
    void unversionedAndEmptyPublicationDigestsKeepTheirExistingBytesAndOrder() {
        assertThat(digest(List.of()))
                .isEqualTo("968b942fa47b5716b543b21553f51796873115deabbaf0f5cd36e49dc46e3797");
        String expected = "8d61fabc66ec52be33ae8aefc9d77de82f41fb5b919b71d7b6930262f3a6d5d9";
        assertThat(digest(List.of(plain(), other()))).isEqualTo(expected);
        assertThat(digest(List.of(other(), plain()))).isEqualTo(expected);
    }

    @Test
    void existingS3AndTypedReceiptDomainsPreserveExactCanonicalBytes() {
        var legacyS3 = s3(Optional.empty());
        var exactS3 = s3(Optional.of(new ExactObjectRevision(
                StorageType.S3, SCOPE, "root/vector.bin", "version-1", 64)));
        var exactOss = member("id-c", "source-c", "ROW_LOCATORS", "oss://fixture/root/row.bin", 1, 128, 5, "",
                Optional.of(new ExactObjectRevision(StorageType.OSS, SCOPE, "root/row.bin", "version-oss", 128)));
        assertThat(digest(List.of(legacyS3, plain(), other())))
                .isEqualTo("a930f14e127bf7cdce67981b918db0a94747317c8be198ae3991ea9a3a2e5cf0");
        assertThat(digest(List.of(exactS3, plain(), other())))
                .isEqualTo("b85e3b9e348104cc40f946e31536213a9153e0c616901fe19528f6a3166745be");
        assertThat(digest(List.of(exactOss, plain(), other())))
                .isEqualTo("8ccd8b38a648a6a7d249a86540c8997403279538b6a8cde40ef33d0e8b0bcb78");
        String mixed = "c8f94220ab990bb2d7676c082022c93bad274a292d3857641f8927d99184825f";
        assertThat(digest(List.of(exactOss, plain(), exactS3, other()))).isEqualTo(mixed);
        assertThat(digest(List.of(other(), exactS3, plain(), exactOss))).isEqualTo(mixed);
    }

    private static String digest(List<NativeIndexManifestDigest.Member> members) {
        return NativeIndexManifestDigest.compute(IDENTITY, members);
    }

    private static NativeIndexManifestDigest.Member plain() {
        return member("id-b", "source-\uE000", "ROW_LOCATORS", "file:/fixture/rows.bin", 0, 32, 2, "",
                Optional.empty());
    }

    private static NativeIndexManifestDigest.Member other() {
        return member("id-\uD83D\uDE80", "source-\uD83D\uDE80", "HNSW_GRAPH", "file:/fixture/graph.bin", 0, 99, 2, "",
                Optional.empty());
    }

    private static NativeIndexManifestDigest.Member s3(Optional<ExactObjectRevision> revision) {
        return member("id-a", "source-a", "RAW_VECTORS", "s3://fixture/root/vector.bin", 0, 64, 2, "version-1",
                revision);
    }

    private static NativeIndexManifestDigest.Member member(String id, String source, String role, String uri,
            int ordinal, long size, long rows, String version, Optional<ExactObjectRevision> revision) {
        return new NativeIndexManifestDigest.Member(id, uri, role, source, ordinal, "SOURCE_OBJECT",
                size, rows, SHA, "", version, revision);
    }
}
