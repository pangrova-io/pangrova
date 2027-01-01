package org.pangrova.server.meta.backup;

import com.google.protobuf.ByteString;
import io.grpc.Context;
import io.grpc.Contexts;
import io.grpc.Grpc;
import io.grpc.Metadata;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerInterceptor;
import io.grpc.Status;
import org.pangrova.common.crypto.Sha256Digests;

import javax.net.ssl.SSLPeerUnverifiedException;

import java.security.cert.CertificateEncodingException;
import java.security.cert.X509Certificate;

/** Derives the original leaf from the actual mTLS session, never from a wire identity. */
final class MetaBackupPeer implements ServerInterceptor {
    private static final Context.Key<ByteString> PEER = Context.key("original-meta-backup-peer");

    static ByteString originalLeaf() {
        var digest = PEER.get();
        if (digest == null) throw Status.UNAUTHENTICATED.asRuntimeException();
        return digest;
    }

    @Override public <Q, S> ServerCall.Listener<Q> interceptCall(
            ServerCall<Q, S> call, Metadata headers, ServerCallHandler<Q, S> next) {
        var session = call.getAttributes().get(Grpc.TRANSPORT_ATTR_SSL_SESSION);
        if (session == null) return unauthenticated(call);
        final ByteString digest;
        try {
            var chain = session.getPeerCertificates();
            if (chain.length == 0 || !(chain[0] instanceof X509Certificate leaf)) {
                return unauthenticated(call);
            }
            digest = ByteString.copyFrom(Sha256Digests.sha256().digest(leaf.getEncoded()));
        } catch (SSLPeerUnverifiedException | CertificateEncodingException failure) {
            return unauthenticated(call);
        }
        return Contexts.interceptCall(Context.current().withValue(PEER, digest), call, headers, next);
    }

    private static <Q, S> ServerCall.Listener<Q> unauthenticated(ServerCall<Q, S> call) {
        call.close(Status.UNAUTHENTICATED.withDescription("Original Meta TLS peer required"), new Metadata());
        return new ServerCall.Listener<>() {};
    }
}
