package org.pangrova.protocol.catalog;

import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.SourceRowDeletionIntent;
import org.pangrova.connector.api.metadata.SourceSchemaEvolutionIntent;
import org.pangrova.connector.api.metadata.SourceSnapshot;
import org.pangrova.protocol.catalog.SourceMutationEvidence.Issuance;
import org.pangrova.protocol.catalog.SourceMutationEvidence.Request;
import org.pangrova.protocol.catalog.SourceMutationEvidence.Response;
import org.pangrova.protocol.v2.PrepareRowDeleteRequest;
import org.pangrova.protocol.v2.PrepareRowDeleteResult;
import org.pangrova.protocol.v2.PrepareSchemaEvolutionRequest;
import org.pangrova.protocol.v2.PrepareSchemaEvolutionResult;

import java.util.Optional;

/** Host-only bridge keeping generated mutation messages out of catalog persistence. */
public interface HostSourceMutationAuthority extends SourceSchemaMutationAuthority, SourceRowDeletionAuthority {
    Issuance issueSchema(SourceSchemaEvolutionIntent intent, Request request, String endpoint, byte[] scope);
    Optional<Issuance> reopenSchema(SourceSchemaEvolutionIntent intent);
    Issuance joinSchema(SourceSchemaEvolutionIntent intent, Issuance issued, Response result);
    Issuance issueRow(SourceRowDeletionIntent intent, Request request, String endpoint, byte[] scope);
    Optional<Issuance> reopenRow(SourceRowDeletionIntent intent);
    Issuance joinRow(SourceRowDeletionIntent intent, Issuance issued, Response result);

    @Override default SourceSchemaMutationAuthority.Issued issueSchemaMutation(SourceSchemaEvolutionIntent intent,
            PrepareSchemaEvolutionRequest request, String endpoint, byte[] scope) {
        return issueSchema(intent, Request.schema(intent, request), endpoint, scope).schema();
    }

    @Override default Optional<SourceSchemaMutationAuthority.Issued> reopenSchemaMutation(SourceSchemaEvolutionIntent intent) {
        return reopenSchema(intent).map(Issuance::schema);
    }

    @Override default SourceSchemaMutationAuthority.Issued joinSchemaMutation(SourceSchemaEvolutionIntent intent,
            SourceSchemaMutationAuthority.Issued issued, PrepareSchemaEvolutionResult result) {
        var original = Issuance.schema(intent, issued);
        return joinSchema(intent, original, SourceMutationEvidence.joinSchema(original, result)).schema();
    }

    @Override default SourceRowDeletionAuthority.Issued issueRowDeletion(SourceRowDeletionIntent intent,
            PrepareRowDeleteRequest request, String endpoint, byte[] scope) {
        return issueRow(intent, Request.row(intent, request), endpoint, scope).row();
    }

    @Override default Optional<SourceRowDeletionAuthority.Issued> reopenRowDeletion(SourceRowDeletionIntent intent) {
        return reopenRow(intent).map(Issuance::row);
    }

    @Override default SourceRowDeletionAuthority.Issued joinRowDeletion(SourceRowDeletionIntent intent,
            SourceRowDeletionAuthority.Issued issued, PrepareRowDeleteResult result) {
        var original = Issuance.row(intent, issued);
        return joinRow(intent, original, SourceMutationEvidence.joinRow(original, result)).row();
    }

    Optional<SourceMutationOutput.Recorded> inspectSchemaOutput(SourceSchemaEvolutionIntent intent, Issuance issued,
            SourceMutationOutput output);
    SourceMutationOutput.Recorded reserveSchemaOutput(SourceSchemaEvolutionIntent intent, Issuance issued,
            SourceMutationOutput output);
    void startSchemaOutput(SourceSchemaEvolutionIntent intent, Issuance issued, SourceMutationOutput output);
    void acknowledgeSchemaOutput(SourceSchemaEvolutionIntent intent, Issuance issued, SourceMutationOutput output,
            ExactObjectRevision revision);
    ExactObjectRevision acknowledgedSchemaOutput(SourceSchemaEvolutionIntent intent, Issuance issued,
            SourceMutationOutput output);
    CatalogObjectMembership.ExactReceipt confirmSchemaOutput(SourceSchemaEvolutionIntent intent, Issuance issued,
            SourceMutationOutput output, ExactObjectRevision revision, String observedSha256);
    SourceSnapshot adoptSchemaMutation(SourceSchemaEvolutionIntent intent, Issuance issued,
            LanceSchemaEvolutionCandidateProof proof);

    @Override default Optional<SourceMutationOutput.Recorded> inspectSchemaOutput(SourceSchemaEvolutionIntent intent,
            SourceSchemaMutationAuthority.Issued issued, SourceMutationOutput output) {
        return inspectSchemaOutput(intent, Issuance.schema(intent, issued), output);
    }
    @Override default SourceMutationOutput.Recorded reserveSchemaOutput(SourceSchemaEvolutionIntent intent,
            SourceSchemaMutationAuthority.Issued issued, SourceMutationOutput output) {
        return reserveSchemaOutput(intent, Issuance.schema(intent, issued), output);
    }
    @Override default void startSchemaOutput(SourceSchemaEvolutionIntent intent, SourceSchemaMutationAuthority.Issued issued,
            SourceMutationOutput output) {
        startSchemaOutput(intent, Issuance.schema(intent, issued), output);
    }
    @Override default void acknowledgeSchemaOutput(SourceSchemaEvolutionIntent intent,
            SourceSchemaMutationAuthority.Issued issued, SourceMutationOutput output, ExactObjectRevision revision) {
        acknowledgeSchemaOutput(intent, Issuance.schema(intent, issued), output, revision);
    }
    @Override default ExactObjectRevision acknowledgedSchemaOutput(SourceSchemaEvolutionIntent intent,
            SourceSchemaMutationAuthority.Issued issued, SourceMutationOutput output) {
        return acknowledgedSchemaOutput(intent, Issuance.schema(intent, issued), output);
    }
    @Override default CatalogObjectMembership.ExactReceipt confirmSchemaOutput(SourceSchemaEvolutionIntent intent,
            SourceSchemaMutationAuthority.Issued issued, SourceMutationOutput output, ExactObjectRevision revision,
            String observedSha256) {
        return confirmSchemaOutput(intent, Issuance.schema(intent, issued), output, revision, observedSha256);
    }
    @Override default SourceSnapshot adoptSchemaMutation(SourceSchemaEvolutionIntent intent,
            SourceSchemaMutationAuthority.Issued issued, LanceSchemaEvolutionCandidateProof proof) {
        return adoptSchemaMutation(intent, Issuance.schema(intent, issued), proof);
    }
}
