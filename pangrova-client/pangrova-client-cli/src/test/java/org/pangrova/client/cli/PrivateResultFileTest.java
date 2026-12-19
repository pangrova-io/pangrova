package org.pangrova.client.cli;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.client.query.QueryOwnerEndpoint;
import org.pangrova.common.client.query.SubmitQueryResponse;
import org.pangrova.common.enums.ResultDisposition;
import org.pangrova.common.json.JsonMapperFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class PrivateResultFileTest {
    @Test
    void forcedOutputDigestAndNoReplacePublicationAreExact(@TempDir Path directory) throws Exception {
        Path output = directory.resolve("result.arrow");
        byte[] bytes = "ordinary result output".getBytes(StandardCharsets.UTF_8);
        Path draft;
        try (var writer = new PrivateResultFile(output)) {
            draft = writer.draftPath();
            ByteBuffer source = ByteBuffer.wrap(bytes);
            while (source.hasRemaining()) writer.write(source);
            var integrity = writer.seal();
            assertThat(integrity.bytes()).isEqualTo(bytes.length);
            assertThat(integrity.sha256()).isEqualTo(Sha256Digests.sha256Hex(bytes));
            assertThat(Files.exists(output)).isFalse();
            writer.publish();
            assertThat(Files.readAllBytes(output)).containsExactly(bytes);
            assertThat(Files.getPosixFilePermissions(output)).isEqualTo(PosixFilePermissions.fromString("rw-------"));
        }
        assertThat(Files.exists(draft)).isFalse();
    }

    @Test
    void aNewLocalNameAppearingBeforePublicationIsNeverReplaced(@TempDir Path directory) throws Exception {
        Path output = directory.resolve("result.arrow");
        Path draft;
        try (var writer = new PrivateResultFile(output)) {
            draft = writer.draftPath();
            var source = ByteBuffer.wrap("prepared output".getBytes(StandardCharsets.UTF_8));
            while (source.hasRemaining()) writer.write(source);
            writer.seal();
            Files.writeString(output, "other ordinary local output");
            assertThatThrownBy(writer::publish).isInstanceOf(IOException.class);
            assertThat(Files.readString(output)).isEqualTo("other ordinary local output");
        }
        assertThat(Files.exists(draft)).isFalse();
    }

    @Test
    void canonicalConsumptionReceiptHasOneCurrentShapeAndStrictStateTransitions(@TempDir Path directory)
            throws Exception {
        var submission = new SubmitQueryResponse("00000000-0000-0000-0000-000000000001", "QUEUED",
                ResultDisposition.PENDING, null, List.of(), new QueryOwnerEndpoint("owner", "incarnation",
                        "localhost", 8080));
        String sqlDigest = Sha256Digests.sha256Hex("SELECT 1");
        String accepted = QueryJobReceipt.accepted("fixture-key", sqlDigest, submission);
        var evidence = QueryJobReceipt.readEvidence(accepted);
        var output = directory.resolve("result.arrow").toAbsolutePath();
        var draft = directory.resolve("draft.partial").toAbsolutePath();
        var claimed = evidence.claim(output, draft);
        assertThat(QueryJobReceipt.readEvidence(claimed.encode())).isEqualTo(claimed);
        String outputDigest = Sha256Digests.sha256Hex("fixture output");
        var finished = claimed.complete(0, 8, outputDigest);
        assertThat(QueryJobReceipt.readEvidence(finished.encode())).isEqualTo(finished);
        assertThatThrownBy(() -> claimed.complete(0, 0, outputDigest)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> finished.claim(output, draft)).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> evidence.noResult().claim(output, draft)).isInstanceOf(IllegalStateException.class);
        var previousShape = (ObjectNode) JsonMapperFactory.reader().readTree(accepted);
        previousShape.remove("result_consumption");
        assertThatThrownBy(() -> QueryJobReceipt.readEvidence(previousShape.toString()))
                .isInstanceOf(IllegalArgumentException.class);
        var inconsistent = (ObjectNode) JsonMapperFactory.reader().readTree(finished.encode());
        ((ObjectNode) inconsistent.get("result_consumption")).putNull("sha256");
        assertThatThrownBy(() -> QueryJobReceipt.readEvidence(inconsistent.toString()))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
