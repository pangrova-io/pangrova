package org.pangrova.generation.codec.format;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.generation.api.dependency.GenerationDependencySet.GeneratedVectorPublication;
import org.pangrova.protocol.v2.ArtifactObject;
import org.pangrova.protocol.v2.ArtifactWorkReport;
import org.pangrova.protocol.v2.GeneratedAnnConsumptionProof;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

class GeneratedAnnReportEvidenceTest {
    private static final String SOURCE = "original-object";
    private static final String MANIFEST = "a".repeat(64);
    private static final GeneratedVectorPublication PUBLICATION = new GeneratedVectorPublication(
            "generated", "b".repeat(64), MANIFEST, "embedding", "c".repeat(64), "d".repeat(64), "e".repeat(64),
            "f".repeat(64));

    @Test
    void originalManifestSourceAndAllThreeOutputCountsMustMatch() {
        var actual = work();
        GeneratedAnnReportEvidence.require(actual.build(), PUBLICATION, SOURCE);
        assertThatThrownBy(() -> GeneratedAnnReportEvidence.require(actual.build(), PUBLICATION, "other-object"))
                .hasMessageContaining("exact complete");
        var first = actual.getOutputs(0).toBuilder().setRowCount(1);
        assertThatThrownBy(() -> GeneratedAnnReportEvidence.require(
                actual.setOutputs(0, first).build(), PUBLICATION, SOURCE)).hasMessageContaining("exact complete");
    }

    @Test
    void missingForgedOrTruncatedProofIsRejected() {
        var actual = work();
        assertThatThrownBy(() -> GeneratedAnnReportEvidence.require(
                actual.clone().clearGeneratedAnnConsumption().build(), PUBLICATION, SOURCE))
                .hasMessageContaining("exact complete");
        var proof = actual.getGeneratedAnnConsumption().toBuilder();
        assertThatThrownBy(() -> GeneratedAnnReportEvidence.require(actual.clone().setGeneratedAnnConsumption(
                proof.setInputManifestSha256("0".repeat(64))).build(), PUBLICATION, SOURCE))
                .hasMessageContaining("exact complete");
        assertThatThrownBy(() -> GeneratedAnnReportEvidence.require(actual.clone().setGeneratedAnnConsumption(
                proof.setInputManifestSha256(MANIFEST).setConsumedRowsSha256(ByteString.EMPTY)).build(),
                PUBLICATION, SOURCE)).hasMessageContaining("exact complete");
    }

    private static ArtifactWorkReport.Builder work() {
        var output = ArtifactObject.newBuilder().setSourceObjectId(SOURCE).setRowCount(2);
        return ArtifactWorkReport.newBuilder().addOutputs(output.setObjectRole("INDEX"))
                .addOutputs(output.setObjectRole("RAW_VECTORS")).addOutputs(output.setObjectRole("ROW_LOCATORS"))
                .setGeneratedAnnConsumption(GeneratedAnnConsumptionProof.newBuilder().setSourceObjectId(SOURCE)
                        .setInputManifestSha256(MANIFEST).setInputBindingSha256(ByteString.fromHex("0".repeat(64)))
                        .setConsumedRowsSha256(ByteString.fromHex("1".repeat(64))).setConsumedRows(2));
    }
}
