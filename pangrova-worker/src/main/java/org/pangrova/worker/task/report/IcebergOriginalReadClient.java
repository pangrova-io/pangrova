package org.pangrova.worker.task.report;

import org.pangrova.protocol.catalog.IcebergOriginalWriteParent;
import org.pangrova.protocol.catalog.IcebergCdcReadParent;
import org.pangrova.protocol.http.IcebergOriginalReadRequest;
import org.pangrova.protocol.catalog.IcebergTaskReadAccess;
import org.pangrova.protocol.catalog.OriginalSdkWriteAdmission;
import org.pangrova.protocol.http.IcebergOriginalReadReply;
import org.pangrova.protocol.rest.task.IcebergOriginalReadWire;

import java.io.IOException;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.util.Arrays;
import java.util.Objects;
import java.util.function.BiFunction;
import java.util.function.BooleanSupplier;

/** Borrows the already registered original task reporter's mTLS transport. */
final class IcebergOriginalReadClient implements IcebergTaskReadAccess {
    private final HttpClient client;
    private final BooleanSupplier active;
    private final BiFunction<String, HttpRequest.BodyPublisher, HttpRequest.Builder> privatePost;

    IcebergOriginalReadClient(HttpClient client, BooleanSupplier active,
            BiFunction<String, HttpRequest.BodyPublisher, HttpRequest.Builder> privatePost) {
        this.client = Objects.requireNonNull(client);
        this.active = Objects.requireNonNull(active);
        this.privatePost = Objects.requireNonNull(privatePost);
    }

    @Override
    public IcebergOriginalWriteParent originalParent(OriginalSdkWriteAdmission.Iceberg original) {
        var request = IcebergOriginalReadWire.request(original.allocation());
        try {
            byte[] bytes = OriginalTaskControlExchange.exchange(client, active, privatePost,
                    "/v1/task/iceberg-original-read", request.toByteArray(), IcebergOriginalReadWire.MAX_REQUEST_BYTES,
                    IcebergOriginalReadWire.MAX_REPLY_BYTES, original.allocation().seal().getDeadlineEpochMs());
            var reply = IcebergOriginalReadReply.parseFrom(bytes);
            if (!active.getAsBoolean() || !Arrays.equals(bytes, reply.toByteArray())) {
                throw new IllegalArgumentException("Noncanonical original Iceberg metadata reply");
            }
            var parent = IcebergOriginalReadWire.decodeParent(request, reply);
            parent.requireAllocation(original.allocation());
            return parent;
        } catch (IOException failure) {
            throw new IllegalStateException("Original Iceberg task metadata is unconfirmed", failure);
        }
    }

    @Override
    public IcebergCdcReadParent cdcParent(OriginalSdkWriteAdmission.IcebergCdc original) {
        var request = IcebergOriginalReadWire.cdcParent(original.allocation());
        try {
            var parent = IcebergOriginalReadWire.decodeCdcParent(request, cdcExchange(request, original));
            parent.parent().requireAllocation(original.allocation().original());
            return parent;
        } catch (IOException failure) {
            throw new IllegalStateException("Original Iceberg CDC parent is unconfirmed", failure);
        }
    }

    @Override
    public IcebergCdcReadParent.Page cdcMembers(OriginalSdkWriteAdmission.IcebergCdc original,
            String parentDigest, int start, int limit) {
        var request = IcebergOriginalReadWire.cdcMembers(original.allocation(), parentDigest, start, limit);
        try {
            return IcebergOriginalReadWire.decodeCdcMembers(request, cdcExchange(request, original));
        } catch (IOException failure) {
            throw new IllegalStateException("Original Iceberg CDC membership page is unconfirmed", failure);
        }
    }

    private IcebergOriginalReadReply cdcExchange(IcebergOriginalReadRequest request,
            OriginalSdkWriteAdmission.IcebergCdc original) throws IOException {
        byte[] bytes = OriginalTaskControlExchange.exchange(client, active, privatePost,
                "/v1/task/iceberg-original-read", request.toByteArray(), IcebergOriginalReadWire.MAX_REQUEST_BYTES,
                IcebergOriginalReadWire.MAX_CDC_REPLY_BYTES,
                original.allocation().original().seal().getDeadlineEpochMs());
        var reply = IcebergOriginalReadReply.parseFrom(bytes);
        if (!active.getAsBoolean() || !Arrays.equals(bytes, reply.toByteArray())) {
            throw new IllegalArgumentException("Noncanonical original Iceberg CDC reply");
        }
        return reply;
    }
}
