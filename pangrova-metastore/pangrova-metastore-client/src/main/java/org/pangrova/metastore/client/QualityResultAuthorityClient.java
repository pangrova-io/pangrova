package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import io.grpc.Channel;
import io.grpc.MethodDescriptor;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.client.QualityRuleAuthorityClient.Scope;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.QualityResultObservation;
import org.pangrova.protocol.meta.v1.ReadQualityResultRequest;
import org.pangrova.protocol.meta.v1.ReadQualityResultResponse;
import org.pangrova.protocol.meta.v1.ReadRoute;
import org.pangrova.protocol.meta.v1.RootEnrollmentRole;
import org.pangrova.protocol.meta.v1.SourceAuthorityEntered;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationReceipt;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationRequest;
import org.pangrova.protocol.meta.v1.SourceAuthorityServiceGrpc;
import org.pangrova.protocol.meta.v1.SourceAuthorityUnavailable;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

import static org.pangrova.metastore.client.SourceAuthorityChecks.digest;
import static org.pangrova.metastore.client.SourceAuthorityChecks.invalid;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.digestBytes;

@Internal
public final class QualityResultAuthorityClient
        extends SourceObjectTransfer<QualityResultAuthorityClient.Intent, SourceObjectTransfer.Phase> {
    private static final int READ_BYTES = 16 * 1024;
    private static final MethodDescriptor<ReadQualityResultRequest, ReadQualityResultResponse> READ =
            MetaWireCodec.boundedResponse(SourceAuthorityServiceGrpc.getReadQualityResultMethod(),
                    ReadQualityResultResponse.parser(), READ_BYTES);

    QualityResultAuthorityClient(Channel channel, MetaRoute route, String localCertificate) {
        super(channel, route, localCertificate, RootEnrollmentRole.ROOT_ENROLLMENT_ROLE_QUALITY_RESULT_PROVIDER,
                SourceAuthorityEntered.Kind.QUALITY_RESULT);
    }

    /** Immutable original for one check, scheduled occurrence or write gate. */
    public record Intent(SourceCatalogIntentCodec.DdlOwner owner, String acceptanceSha256, Scope scope,
            long ruleRevision, List<Long> ruleIds,
            ExactObjectRevision.Target target, String contentSha256, String sourceSha256, ProviderActor provider,
            Optional<SourceIssuerIntentCodec.Issuer> resultIssuer, Optional<WriteQualityRules.Evidence> writeGate)
            implements Original {
        public Intent {
            Objects.requireNonNull(scope);
            writeGate.ifPresent(gate -> gate.require(owner, acceptanceSha256, scope, resultIssuer));
            if (resultIssuer.isPresent()) {
                var issuer = resultIssuer.orElseThrow();
                if (writeGate.isEmpty() && ruleIds.size() != 1 || !scope.tenant().equals(issuer.owner().tenant())
                        || !scope.principal().equals(issuer.owner().principal())
                        || issuer.certificateSha256().equals(owner.coordinatorCertificate())
                        || issuer.certificateSha256().equals(provider.certificate())) {
                    throw new IllegalArgumentException("Invalid quality result issuer");
                }
            }
            digestBytes(acceptanceSha256);
            digestBytes(contentSha256);
            digestBytes(sourceSha256);
            ruleIds = List.copyOf(ruleIds);
            QualityResultIntentCodec.requireSelection(ruleRevision, ruleIds);
            if (writeGate.isPresent() && writeGate.orElseThrow().measurements().size() != ruleIds.size()) {
                throw new IllegalArgumentException("Incomplete write gate measurement vector");
            }
            if (target.sizeBytes() <= 0 || target.sizeBytes() > 1024 * 1024
                    || provider.certificate().equals(owner.coordinatorCertificate())) {
                throw new IllegalArgumentException("Invalid quality result original");
            }
        }
    }

    public static String eventSha256(String tenant, String executionId, long ruleRevision, List<Long> ruleIds) {
        return QualityResultIntentCodec.eventSha256(tenant, executionId, ruleRevision, ruleIds);
    }

    public static String statementSha256(Intent intent) {
        return QualityResultIntentCodec.statementSha256(intent);
    }

    @Override
    SourceAuthorityMutationRequest encode(ReadRoute route, Intent intent, Phase action, Instant deadline) {
        return QualityResultIntentCodec.request(route, intent, action, deadline);
    }

    @Override
    SourceAuthorityMutationReceipt checked(SourceAuthorityMutationRequest request, Intent intent, Phase action,
            SourceAuthorityMutationReceipt receipt) {
        return QualityResultIntentCodec.checked(request, intent, action, receipt);
    }

    /** A missing event and a retained, incomplete transfer are both distinct from failure to observe. */
    public sealed interface ReadResult {
        record Committed(SourceAuthorityMutationReceipt receipt, ExactObjectRevision original,
                String contentSha256, String sourceSha256, String acceptanceSha256, Instant expiresAt,
                long ruleRevision, List<Long> ruleIds) implements ReadResult {
            public Committed {
                ruleIds = List.copyOf(ruleIds);
                QualityResultIntentCodec.requireSelection(ruleRevision, ruleIds);
            }
        }

        record WriteMeasurement(long ruleRevision, long committedRevision, Instant committedAt,
                long totalRows, long failedRows, Instant expiresAt) implements ReadResult {}

        record Pending(long revision, Instant expiresAt) implements ReadResult {}

        record Absent(Instant expiresAt) implements ReadResult {}

        record Unavailable(SourceAuthorityUnavailable.Reason reason) implements ReadResult {}
    }

    /** Read the original event only. This method never submits a measurement or resumes a transfer. */
    public ReadResult read(Scope scope, long catalogRevision, String executionId, long ruleId,
            Instant absoluteDeadline, MetaCallDeadline workflow) {
        return select(scope, catalogRevision, executionId, ruleId, absoluteDeadline, workflow, false);
    }

    /** Read one measurement owned by the original writer. No batch or object locator is disclosed. */
    public ReadResult readWriteMeasurement(Scope scope, long catalogRevision, String executionId, long ruleId,
            Instant absoluteDeadline, MetaCallDeadline workflow) {
        return select(scope, catalogRevision, executionId, ruleId, absoluteDeadline, workflow, true);
    }

    private ReadResult select(Scope scope, long catalogRevision, String executionId, long ruleId,
            Instant absoluteDeadline, MetaCallDeadline workflow, boolean write) {
        if (catalogRevision <= 0) throw new IllegalArgumentException("Invalid catalog revision");
        if (ruleId <= 0) throw new IllegalArgumentException("Invalid rule ID");
        QualityResultIntentCodec.requireExecution(executionId);
        workflow.limit(absoluteDeadline);
        var uuid = scope.tableUuid();
        var request = ReadQualityResultRequest.newBuilder().setRoute(route)
                .setTenant(scope.tenant()).setPrincipal(scope.principal()).setCatalog(scope.catalog())
                .setCatalogIncarnation(scope.catalogIncarnation()).setCatalogRevision(catalogRevision)
                .setSchema(scope.schema()).setTable(scope.table())
                .setTableUuid(ByteString.copyFrom(ByteBuffer.allocate(16).putLong(uuid.getMostSignificantBits())
                        .putLong(uuid.getLeastSignificantBits()).array()))
                .setExpectedAuthorizationRevision(scope.authorizationRevision())
                .setAbsoluteDeadline(MetaWireCodec.encodeInstant(absoluteDeadline))
                .setExecutionId(executionId).setRuleId(ruleId).setWriteMeasurement(write).build();
        var response = MetaClient.unary(channel, READ, request, READ_BYTES, workflow);
        if (response.hasUnavailable()) {
            return new ReadResult.Unavailable(SourceAuthorityChecks.requireReason(response.getUnavailable()));
        }
        var row = response.getObservation();
        if (!row.hasSelection() || !request.equals(row.getSelection()) || !row.hasRoute()
                || !row.hasApplied() || !row.hasObservedAt() || !row.hasObservationExpiresAt()) {
            throw invalid("Changed quality result scope or identity");
        }
        var at = ReadObservationChecks.requireReadCut(route, row.getRoute(), row.getApplied(),
                row.getObservedAt(), absoluteDeadline);
        var expiry = ReadObservationChecks.requireExpiry(at, row.getObservationExpiresAt(), absoluteDeadline,
                "Invalid quality result observation expiry");
        var result = write ? writeMeasurement(row, ruleId, at, expiry) : decode(row, ruleId, at, expiry);
        workflow.limit(expiry);
        return result;
    }

    private static ReadResult writeMeasurement(QualityResultObservation row, long ruleId, Instant at, Instant expiry) {
        long applied = row.getApplied().getIndex();
        if (row.hasPendingRevision() && row.getPendingRevision() > ruleId && row.getPendingRevision() <= applied) {
            return new ReadResult.Pending(row.getPendingRevision(), expiry);
        }
        var value = row.getWriteMeasurement();
        if (!row.hasWriteMeasurement() || !value.hasCommittedAt()
                || value.getRuleRevision() < ruleId || value.getCommittedRevision() <= value.getRuleRevision()
                || value.getCommittedRevision() > applied || !value.hasTotalRows() || !value.hasFailedRows()
                || value.getFailedRows() < 0 || value.getTotalRows() < value.getFailedRows()) {
            throw invalid("Invalid write measurement");
        }
        var committed = ReadObservationChecks.requireInstant(value.getCommittedAt(), "Invalid measurement time");
        if (committed.isAfter(at)) throw invalid("Future write measurement");
        return new ReadResult.WriteMeasurement(value.getRuleRevision(), value.getCommittedRevision(), committed,
                value.getTotalRows(), value.getFailedRows(), expiry);
    }

    private static ReadResult decode(QualityResultObservation row, long ruleId,
            Instant at, Instant expiry) {
        long applied = row.getApplied().getIndex();
        if (applied < ruleId) throw invalid("Quality rule is beyond the observed revision");
        if (row.hasAbsent() && row.getAbsent()) return new ReadResult.Absent(expiry);
        if (row.hasPendingRevision() && row.getPendingRevision() > ruleId && row.getPendingRevision() <= applied) {
            return new ReadResult.Pending(row.getPendingRevision(), expiry);
        }
        var committed = row.getCommitted();
        long revision = committed.getRuleRevision();
        var ids = committed.getRuleIdsList();
        if (!ids.contains(ruleId)) throw invalid("Requested rule is absent from its quality result");
        String event;
        try {
            var query = row.getSelection();
            event = eventSha256(query.getTenant(), query.getExecutionId(), revision, ids);
        } catch (IllegalArgumentException invalidBatch) {
            throw invalid("Invalid quality result selection");
        }
        var receipt = committed.getReceipt();
        if (!receipt.hasQualityResult() || !receipt.hasAppliedRevision()
                || receipt.getAppliedRevision() <= revision || receipt.getAppliedRevision() > applied
                || !receipt.hasOriginalDeadline() || !QualityResultIntentCodec.operation(event, 5)
                        .equals(receipt.getOperationId())) {
            throw invalid("Missing original quality commit");
        }
        try {
            digest(receipt.getIntentSha256());
            var outcome = receipt.getQualityResult();
            var ref = ImmutableRootRefCodec.decodeObject(committed.getCanonicalObjectRef().toByteArray(), 1024 * 1024);
            String suffix = "/governance/quality/" + event + "/" + ref.contentSha256() + ".bin";
            if (outcome.getAction() != 5 || !outcome.hasStartSha256() || !outcome.hasCommittedAt()
                    || !event.equals(digest(outcome.getEventSha256()))
                    || !ref.contentSha256().equals(digest(outcome.getContentSha256()))
                    || !ref.revision().objectKey().endsWith(suffix)) throw invalid("Foreign quality result object");
            digest(outcome.getStartSha256());
            var time = ReadObservationChecks.requireInstant(outcome.getCommittedAt(), "Invalid quality commit time");
            if (time.isAfter(at) || time.isAfter(MetaWireCodec.decodeInstant(receipt.getOriginalDeadline()))) {
                throw invalid("Unobserved quality result commit");
            }
            return new ReadResult.Committed(receipt, ref.revision(), ref.contentSha256(),
                    digest(committed.getSourceSha256()), digest(committed.getAcceptanceSha256()),
                    expiry, revision, ids);
        } catch (IllegalArgumentException | IOException malformed) {
            throw invalid("Malformed quality result original");
        }
    }
}
