package org.pangrova.protocol.catalog;

import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Locale;

import static org.assertj.core.api.Assertions.assertThat;

class PaimonStageOutputCommitmentTest {
    @Test
    void boundedSealCommitsTheSameLargeInventoryForBothProviders() throws Exception {
        for (var type : new StorageType[] {StorageType.S3, StorageType.OSS}) {
            String provider = type.name().toLowerCase(Locale.ROOT);
            String namespace = Sha256Digests.sha256Hex(provider);
            var scope = new CatalogObjectMembership.Scope(namespace, provider + "://bucket/db/t");
            var retained = new ArrayList<CatalogObjectMembership.Receipt>();
            var selected = new ArrayList<CatalogObjectMembership.ExactReceipt>();
            for (int i = 0; i < 4_096; i++) {
                String key = String.format(Locale.ROOT, "db/t/%04d/%s", i, "data".repeat(95));
                String uri = provider + "://bucket/" + key;
                var revision = new ExactObjectRevision(type, namespace, key, "v-" + i, 1);
                var exact = new CatalogObjectMembership.ExactReceipt(uri, revision, Sha256Digests.sha256Hex(key));
                retained.add(exact.toMembershipReceipt(scope));
                selected.add(exact);
            }
            Collections.reverse(selected);
            var commitment = PaimonStageOutputCommitment.selected(scope, selected);
            assertThat(commitment).isEqualTo(PaimonStageOutputCommitment.retained(scope, retained.iterator()));
            assertThat(commitment.objectCount()).isEqualTo(4_096);
            assertThat(commitment.bytes()).isEqualTo(4_096);
            assertThat(commitment.identityBytes()).isGreaterThan(CompactionStageFrames.MAX_COMMAND_BYTES);
            assertThat(commitment.membershipSha256()).isEqualTo(
                    CatalogObjectMembership.retained(scope, retained.iterator()).digest(scope));
            var seal = new PaimonStageExchange.Seal(new byte[] {1, 2, 3}, commitment);
            byte[] encoded = CompactionStageFrames.write(seal, CompactionStageFrames.MAX_COMMAND_BYTES);
            assertThat(encoded.length).isLessThan(512);
            var decoded = CompactionStageFrames.read(new java.io.ByteArrayInputStream(encoded),
                    CompactionStageFrames.MAX_COMMAND_BYTES, PaimonStageExchange.Seal.class);
            assertThat(decoded.receipt()).containsExactly((byte) 1, (byte) 2, (byte) 3);
            assertThat(decoded.outputs()).isEqualTo(commitment);
        }
    }
}
