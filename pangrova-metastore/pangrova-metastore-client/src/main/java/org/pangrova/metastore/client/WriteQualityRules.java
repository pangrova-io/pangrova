package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import io.grpc.Channel;
import io.grpc.MethodDescriptor;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.metastore.client.QualityRuleAuthorityClient.Rule;
import org.pangrova.metastore.client.QualityRuleAuthorityClient.Scope;
import org.pangrova.metastore.client.SourceCatalogIntentCodec.DdlOwner;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.ReadRoute;
import org.pangrova.protocol.meta.v1.ReadWriteQualityRulesRequest;
import org.pangrova.protocol.meta.v1.ReadWriteQualityRulesResponse;
import org.pangrova.protocol.meta.v1.SourceAuthorityServiceGrpc;
import org.pangrova.protocol.meta.v1.WriteQualityRule;
import org.pangrova.protocol.meta.v1.WriteQualityRulesObservation;

import java.time.Instant;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

import static org.pangrova.metastore.client.SourceAuthorityChecks.invalid;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.ascii;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.digestBytes;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.encode;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.hash;

/** Internal write gate. A complete selection cannot grant publication or a caller-visible listing. */
@Internal
public final class WriteQualityRules {
    private static final int MAX_RULES = 64;
    private static final byte[] DOMAIN = ascii("PANGROVA-META-WRITE-QUALITY-GATE-V17\0");
    private static final MethodDescriptor<ReadWriteQualityRulesRequest, ReadWriteQualityRulesResponse> READ =
            MetaWireCodec.boundedResponse(SourceAuthorityServiceGrpc.getReadWriteQualityRulesMethod(),
                    ReadWriteQualityRulesResponse.parser(), 1024 * 1024);

    private WriteQualityRules() {}

    public record Original(DdlOwner owner, String acceptanceSha256, Scope scope,
            long catalogRevision, long expectedHeadRevision, String commitFingerprint) {
        public Original {
            Objects.requireNonNull(owner);
            Objects.requireNonNull(scope);
            digestBytes(acceptanceSha256);
            digestBytes(commitFingerprint);
            if (catalogRevision <= 0 || expectedHeadRevision <= 0) {
                throw new IllegalArgumentException("Write gate requires a live table revision");
            }
        }

        /** Binds the original submission to the immutable table head and commit fingerprint. */
        public String statementSha256() {
            return HexFormat.of().formatHex(hash(DOMAIN, encode(this::writeOriginal)));
        }

        /** Exact same statement body for the quality gate and every ordinary APPEND owner. */
        void writeOriginal(java.io.DataOutputStream out) throws java.io.IOException {
            QualityRuleIntentCodec.writeScope(out, owner, acceptanceSha256, scope);
            out.writeLong(catalogRevision);
            out.writeLong(expectedHeadRevision);
            out.write(digestBytes(commitFingerprint));
        }

        ReadWriteQualityRulesRequest request(ReadRoute route, Instant deadline) {
            var selection = QualityRuleAuthorityClient.selection(route, scope, catalogRevision, MAX_RULES, deadline);
            var anchor = owner.anchor();
            return ReadWriteQualityRulesRequest.newBuilder().setSelection(selection)
                    .setExecutionId(anchor.executionId()).setOwnerId(anchor.ownerId())
                    .setOwnerIncarnation(anchor.ownerIncarnation()).setFencingToken(anchor.fencingToken())
                    .setCoordinatorCertificateSha256(ByteString.copyFrom(digestBytes(owner.coordinatorCertificate())))
                    .setCoordinatorEnrollmentRevision(owner.enrollmentRevision())
                    .setAcceptanceSha256(ByteString.copyFrom(digestBytes(acceptanceSha256)))
                    .setCommitFingerprint(ByteString.copyFrom(digestBytes(commitFingerprint)))
                    .setExpectedHeadRevision(expectedHeadRevision).build();
        }
    }

    public record Measurement(long totalRows, long failedRows) {
        public Measurement {
            if (failedRows < 0 || failedRows > totalRows) {
                throw new IllegalArgumentException("Invalid write quality measurement");
            }
        }
    }

    public record Evidence(Original original, List<Measurement> measurements) {
        public Evidence {
            Objects.requireNonNull(original);
            measurements = List.copyOf(measurements);
            if (measurements.isEmpty() || measurements.size() > MAX_RULES) {
                throw new IllegalArgumentException("Invalid write gate measurement count");
            }
        }

        void require(DdlOwner owner, String acceptance, Scope scope, Optional<SourceIssuerIntentCodec.Issuer> issuer) {
            if (!original.owner().equals(owner) || !original.acceptanceSha256().equals(acceptance)
                    || !original.scope().equals(scope) || issuer.isEmpty()) {
                throw new IllegalArgumentException("Write gate result differs from authorized writer");
            }
        }
    }

    public record Proof(String eventSha256, long appliedRevision, String contentSha256, String sourceSha256) {
        public Proof {
            digestBytes(eventSha256);
            digestBytes(contentSha256);
            digestBytes(sourceSha256);
            if (appliedRevision <= 0) {
                throw new IllegalArgumentException("Missing quality result revision");
            }
        }
    }

    public record Permit(Original original, long ruleRevision, Optional<Proof> proof) {
        public Permit {
            Objects.requireNonNull(original);
            Objects.requireNonNull(proof);
            if (ruleRevision < 0 || proof.isPresent() && ruleRevision == 0) {
                throw new IllegalArgumentException("Invalid quality roster revision");
            }
        }
    }

    public record Assignment(String principal, Rule rule) {}

    public record Roster(long revision, List<Assignment> rules, Instant expiresAt) {
        public Roster {
            rules = List.copyOf(rules);
        }
    }

    static Roster read(Channel channel, ReadRoute route, Original original, Instant deadline, MetaCallDeadline budget) {
        budget.limit(deadline);
        var request = original.request(route, deadline);
        var result = MetaClient.unary(channel, READ, request, 64 * 1024, budget);
        if (result.hasUnavailable()) {
            throw new IllegalStateException("Write quality gate unavailable: "
                    + SourceAuthorityChecks.requireReason(result.getUnavailable()));
        }
        try {
            var roster = decode(request, result.getObservation(), deadline);
            budget.limit(roster.expiresAt());
            return roster;
        } catch (IllegalArgumentException malformed) {
            throw invalid("Invalid write quality gate roster");
        }
    }

    static Roster decode(ReadWriteQualityRulesRequest request, WriteQualityRulesObservation observed,
            Instant deadline) {
        if (!request.equals(observed.getSelection()) || !observed.hasObservedAt()
                || !observed.hasObservationExpiresAt() || !observed.hasApplied()
                || observed.getRowsCount() > MAX_RULES || observed.getRuleRevision() < 0
                || Long.compareUnsigned(observed.getRuleRevision(), observed.getApplied().getIndex()) > 0) {
            throw invalid("Changed write quality gate selection");
        }
        var at = ReadObservationChecks.requireObservation(request.getSelection().getRoute(),
                observed.getApplied(), observed.getObservedAt(), deadline);
        var expires = ReadObservationChecks.requireExpiry(at, observed.getObservationExpiresAt(), deadline,
                "Invalid write quality gate expiry");
        var rows = QualityRuleAuthorityClient.decodeRows(observed.getRowsList().stream()
                .map(WriteQualityRule::getRule).toList(), observed.getRuleRevision(), "", at);
        var result = new ArrayList<Assignment>(rows.size());
        for (int i = 0; i < rows.size(); i++) {
            var principal = observed.getRows(i).getPrincipal();
            QualityRuleIntentCodec.field(principal, 512);
            result.add(new Assignment(principal, rows.get(i)));
        }
        return new Roster(observed.getRuleRevision(), result, expires);
    }
}
