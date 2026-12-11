package org.pangrova.worker.task.report;

import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.OriginalSdkWriteAdmission;
import org.pangrova.protocol.catalog.PaimonAcceptedRequest;
import org.pangrova.protocol.catalog.PaimonTaskReadAccess;
import org.pangrova.protocol.http.PaimonOriginalReadReply;
import org.pangrova.protocol.http.PaimonOriginalReadRequest;
import org.pangrova.protocol.rest.task.PaimonOriginalReadWire;

import java.io.IOException;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.util.List;
import java.util.function.BiFunction;
import java.util.function.BooleanSupplier;

/** The original Paimon task borrows the already established task reporter's mTLS transport. */
final class PaimonOriginalReadClient implements PaimonTaskReadAccess {
    private final HttpClient client;
    private final BooleanSupplier active;
    private final BiFunction<String, HttpRequest.BodyPublisher, HttpRequest.Builder> privatePost;

    PaimonOriginalReadClient(HttpClient client, BooleanSupplier active,
            BiFunction<String, HttpRequest.BodyPublisher, HttpRequest.Builder> privatePost) {
        this.client = client;
        this.active = active;
        this.privatePost = privatePost;
    }

    @Override public void requireOriginal(OriginalSdkWriteAdmission.Paimon admission) { require(admission); }
    @Override public void requireOriginal(OriginalSdkWriteAdmission.PaimonFixed admission) { require(admission); }
    @Override public PaimonAcceptedRequest taskParent(OriginalSdkWriteAdmission.Paimon admission) {
        return parent(admission);
    }
    @Override public PaimonAcceptedRequest taskParent(OriginalSdkWriteAdmission.PaimonFixed admission) {
        return parent(admission);
    }
    @Override public List<CatalogObjectMembership.Receipt> taskMembers(OriginalSdkWriteAdmission.Paimon admission,
            long start, int limit) { return members(admission, start, limit); }
    @Override public List<CatalogObjectMembership.Receipt> taskMembers(OriginalSdkWriteAdmission.PaimonFixed admission,
            long start, int limit) { return members(admission, start, limit); }

    private void require(OriginalSdkWriteAdmission.PaimonAppend admission) {
        exchange(admission, PaimonOriginalReadWire.active(admission.original()));
    }

    private PaimonAcceptedRequest parent(OriginalSdkWriteAdmission.PaimonAppend admission) {
        var request = PaimonOriginalReadWire.parent(admission.original());
        try {
            var accepted = PaimonOriginalReadWire.decodeParent(request, exchange(admission, request));
            if (!admission.selection().parent().orElseThrow().equals(accepted.accepted())) {
                throw new IllegalStateException("Original Paimon parent result differs from its sealed selection");
            }
            return accepted;
        } catch (IOException invalid) {
            throw new IllegalStateException("Original Paimon parent result is malformed", invalid);
        }
    }

    private List<CatalogObjectMembership.Receipt> members(OriginalSdkWriteAdmission.PaimonAppend admission,
            long start, int limit) {
        var request = PaimonOriginalReadWire.members(admission.original(), start, limit);
        var expected = admission.selection().parent().orElseThrow();
        if (start > expected.memberCount()) throw new IllegalArgumentException("Invalid original membership ordinal");
        var result = PaimonOriginalReadWire.decodeMembers(request, exchange(admission, request));
        if (result.size() != Math.min(limit, expected.memberCount() - start) || result.stream().anyMatch(member ->
                !member.namespaceId().equals(expected.root().scope().namespaceId()))) {
            throw new IllegalStateException("Original Paimon member page differs from the selected root");
        }
        return result;
    }

    private PaimonOriginalReadReply exchange(OriginalSdkWriteAdmission.PaimonAppend admission,
            PaimonOriginalReadRequest request) {
        try {
            byte[] wire = OriginalTaskControlExchange.exchange(client, active, privatePost,
                    "/v1/task/paimon-original-read", request.toByteArray(), PaimonOriginalReadWire.MAX_REQUEST_BYTES,
                    PaimonOriginalReadWire.MAX_REPLY_BYTES, admission.original().deadlineEpochMs());
            var response = PaimonOriginalReadReply.parseFrom(wire);
            if (!active.getAsBoolean() || !java.util.Arrays.equals(wire, response.toByteArray())) {
                throw new IllegalArgumentException("Noncanonical original Paimon response");
            }
            return PaimonOriginalReadWire.requireReply(request, response);
        } catch (IOException invalid) {
            throw new IllegalStateException("Original Paimon task read is unconfirmed", invalid);
        }
    }
}
