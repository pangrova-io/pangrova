package org.pangrova.file.api.importing;

import org.pangrova.common.enums.StagePublicationMode;

import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.filesystem.api.blob.BlobObjectId;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class StageImportManifestTest {
    private static final UUID ID = UUID.randomUUID();
    private static final UUID STAGE = UUID.randomUUID();
    private static final UUID PROFILE = UUID.randomUUID();
    private static final String BACKEND = "b".repeat(64);

    @Test
    void canonicalManifestBindsEveryExactVersionIndependentlyFromEtag() {
        var a = new StageImportManifest.Source("a.png", "v1", "multipart-etag-2", 5);
        var b = new StageImportManifest.Source("b.png", "v2", "multipart-etag-2", 7);
        assertThat(manifest(List.of(a, b)).sha256()).isEqualTo(manifest(List.of(b, a)).sha256());
        assertThat(manifest(List.of(a, b)).sha256()).isNotEqualTo(manifest(List.of(a,
                new StageImportManifest.Source("b.png", "v3", "multipart-etag-2", 7))).sha256());
        assertThatThrownBy(() -> manifest(List.of(a, a))).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new StageImportManifest.Source("a.png", "null", "etag", 5))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new StageImportManifest.Source("../a.png", "v1", "", 5))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void publicationModeIsAnIndependentImmutablePartOfTheManifestDigest() {
        var source = new StageImportManifest.Source("asset", "v1", "", 10);
        var governed = manifest(List.of(source));
        var exact = manifest(StagePublicationMode.EXACT_VERSIONED, List.of(source));
        assertThat(exact.sources()).isEqualTo(governed.sources());
        assertThat(exact.backendSha256()).isEqualTo(governed.backendSha256());
        assertThat(exact.sha256()).isNotEqualTo(governed.sha256());
    }

    @Test
    void manifestFreezesAndBoundsTheSourceSequence() {
        var source = new StageImportManifest.Source("asset", "v1", "", 10);
        var input = new ArrayList<>(List.of(source));
        var manifest = manifest(input);
        input.clear();
        assertThat(manifest.sources()).containsExactly(source);
        assertThatThrownBy(() -> manifest.sources().clear()).isInstanceOf(UnsupportedOperationException.class);
        assertThat(manifest.requireSource(source.sha256())).isEqualTo(source);
        assertThatThrownBy(() -> manifest.requireSource("invalid")).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> manifest(List.of())).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> manifest(Collections.nCopies(StageImportManifest.MAX_SOURCES + 1, source)))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void receiptCannotSubstituteTenantBackendOrLength() {
        var source = new StageImportManifest.Source("a.png", "v1", "etag", 5);
        var manifest = manifest(List.of(source));
        var object = new BlobObjectId(Sha256Digests.sha256Hex("tenant"), "c".repeat(64), 5);
        var receipt = new StageImportManifest.CopyReceipt(source.sha256(), object, BACKEND, "image/png");
        manifest.requireReceipt(receipt);
        assertThatThrownBy(() -> manifest.requireReceipt(new StageImportManifest.CopyReceipt(
                source.sha256(), new BlobObjectId(object.tenantScope(), object.checksum(), 6), BACKEND, "image/png")))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> manifest.requireReceipt(new StageImportManifest.CopyReceipt(
                source.sha256(), object, "d".repeat(64), "image/png"))).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void indexedReceiptUsesTheSameExactSourceTenantBackendAndLengthContract() {
        var source = new StageImportManifest.Source("asset.png", "v1", "etag", 5);
        var manifest = manifest(List.of(source));
        var index = manifest.indexSources();
        var object = new BlobObjectId(Sha256Digests.sha256Hex("tenant"), "c".repeat(64), 5);
        var valid = new StageImportManifest.CopyReceipt(source.sha256(), object, BACKEND, "image/png");
        index.requireReceipt(valid);

        var outside = new StageImportManifest.Source("asset.png", "v2", "etag", 5);
        var mismatches = List.of(
                new StageImportManifest.CopyReceipt(outside.sha256(), object, BACKEND, "image/png"),
                new StageImportManifest.CopyReceipt(source.sha256(), object, "d".repeat(64), "image/png"),
                new StageImportManifest.CopyReceipt(source.sha256(),
                        new BlobObjectId(Sha256Digests.sha256Hex("other"), object.checksum(), 5), BACKEND, "image/png"),
                new StageImportManifest.CopyReceipt(source.sha256(),
                        new BlobObjectId(object.tenantScope(), object.checksum(), 6), BACKEND, "image/png"));
        for (var mismatch : mismatches) {
            assertThatThrownBy(() -> manifest.requireReceipt(mismatch)).isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> index.requireReceipt(mismatch)).isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Test
    void streamedEncodingKeepsTheOriginalCanonicalUtf8AndLargeLengthDigest() {
        var candidate = new StageImportManifest(UUID.fromString("00000000-0000-0000-0000-000000000001"),
                "tenant", "alice", "execution", UUID.fromString("00000000-0000-0000-0000-000000000002"),
                Instant.EPOCH, "profile", UUID.fromString("00000000-0000-0000-0000-000000000003"), 1, "table",
                BACKEND, StagePublicationMode.EXACT_VERSIONED, Instant.EPOCH,
                List.of(new StageImportManifest.Source("α/frame.bin", "version-α", "", 17),
                        new StageImportManifest.Source("z/audio.wav", "opaque-v2", "multipart-opaque", 4_294_967_297L)));
        assertThat(candidate.sha256()).isEqualTo("da35bbf78281921eb464e7ba90cbcffb168efffb9e784345e3acc3660097d688");
    }

    private static StageImportManifest manifest(List<StageImportManifest.Source> sources) {
        return manifest(StagePublicationMode.GOVERNED_CONTENT, sources);
    }

    private static StageImportManifest manifest(StagePublicationMode mode, List<StageImportManifest.Source> sources) {
        return new StageImportManifest(ID, "tenant", "alice", "execution", STAGE, Instant.EPOCH, "profile",
                PROFILE, 1, "table", BACKEND, mode, Instant.EPOCH, sources);
    }
}
