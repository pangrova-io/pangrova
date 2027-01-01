package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.metastore.client.ManagedFormatIntentCodec.PolicyInstall;

import java.io.*;
import java.nio.charset.StandardCharsets;
import java.util.*;

/**
 * Finite original semantic inputs reconciled by the independently enrolled real provider observer.
 */
public final class FreshNativeOrigin {
    private FreshNativeOrigin() {}

    private static final String ROSTER = "PANGROVA-NATIVE-FRESH-SOURCE-OWNERS-V17\0";
    private static final String STORAGE = "PANGROVA-NATIVE-FRESH-AWS-PROVIDER-CONTROL-V17\0";
    private static final String MINIO = "PANGROVA-NATIVE-FRESH-MINIO-PROVIDER-CONTROL-V17\0";
    private static final String SIGNED = "PANGROVA-META-ORIGINAL-SIGNED-NATIVE-PROOF-POLICY-V17\0";

    public record Provider(
            String root,
            String scope,
            String account,
            String writer,
            String observer,
            String guard) {}

    public record Sources(Provider proof, List<Provider> data, ByteString canonical) {
        public Sources {
            data = List.copyOf(data);
        }
    }

    public static Sources originals(
            NativeOriginReadPlan plan,
            PolicyInstall original,
            byte[] roster,
            byte[] provider,
            String actualIcebergAcceptance,
            String actualPaimonAcceptance,
            String observerEndpoint)
            throws IOException {
        if (!(original.action() instanceof ManagedFormatIntentCodec.ReserveOriginalObservation)
                || plan.exactObjects().size() != 5
                || roster.length > 32768
                || provider.length > 32768
                || !Sha256Digests.matchesSha256(roster, plan.exactObjects().get(2).contentSha256())
                || !Sha256Digests.matchesSha256(
                        provider, plan.exactObjects().get(3).contentSha256())) throw invalid();
        var r = in(roster, ROSTER);
        var localDomain = MINIO.getBytes(StandardCharsets.US_ASCII);
        boolean local = provider.length >= localDomain.length
                && Arrays.equals(provider, 0, localDomain.length, localDomain, 0, localDomain.length);
        var v = in(provider, local ? MINIO : STORAGE);
        var policy = in(original.originalPolicy().canonicalOriginalWire().toByteArray(), SIGNED);
        // Exact origin/source routes and signed current policy digest in both original documents.
        for (int i = 0; i < 2; i++) {
            for (int j = 0; j < 3; j++)
                if (!Arrays.equals(frame(r, 128), frame(policy, 128))) throw invalid();
            for (int j = 0; j < 3; j++) if (r.readLong() != policy.readLong()) throw invalid();
        }
        if (!sha(r).equals(sha(policy))
                || !text(policy, 2048).equals(plan.proofRoot())
                || !sha(policy).equals(plan.scopeSha256())
                || !sha(policy).equals(original.exclusiveNamespaceSha256())
                || !sha(v).equals(plan.exactObjects().get(2).contentSha256())) throw invalid();
        String iceberg = sha(policy), paimon = sha(policy);
        String writer = sha(policy);
        policy.skipNBytes(40);
        String observer = sha(policy);
        if (!iceberg.equals(actualIcebergAcceptance)
                || !paimon.equals(actualPaimonAcceptance)
                || !writer.equals(sha(v))
                || !observer.equals(sha(v))
                || !iceberg.equals(sha(v))
                || !paimon.equals(sha(v))) throw invalid();
        var proof = readProvider(v, local);
        if (!proof.root.equals(plan.proofRoot()) || !proof.scope.equals(plan.scopeSha256()))
            throw invalid();
        var bytes = new ByteArrayOutputStream();
        var o = new DataOutputStream(bytes);
        o.writeByte(local ? 2 : 1);
        put(o, proof);
        int n = r.readUnsignedByte();
        if (n == 0 || n > 8) throw invalid();
        o.writeByte(n);
        var stores = new ArrayList<Provider>(n);
        var buckets = new HashSet<String>();
        buckets.add(bucket(proof.root));
        String previous = "";
        for (int i = 0; i < n; i++) {
            String tenant = text(r, 128), catalog = text(r, 128), incarnation = text(r, 128);
            long revision = r.readLong();
            byte[] namespace = frame(r, 128);
            String receipt = sha(r);
            if (revision <= 0 || catalog.compareTo(previous) <= 0) throw invalid();
            previous = catalog;
            for (String field : List.of(tenant, catalog, incarnation)) put(o, field);
            o.writeLong(revision);
            o.writeShort(namespace.length);
            o.write(namespace);
            o.write(HexFormat.of().parseHex(receipt));
            var s = readProvider(v, local);
            if (!s.root.equals(text(r, 2048))
                    || !s.scope.equals(sha(r))
                    || !buckets.add(bucket(s.root))
                    || s.scope.equals(proof.scope)) throw invalid();
            stores.add(s);
            put(o, s);
        }
        // Only the observer's local route can supply the endpoint hashed into the signed scopes.
        if (local) {
            if (observerEndpoint == null || observerEndpoint.length() > 32) throw invalid();
            try {
                var uri = java.net.URI.create(observerEndpoint);
                if (!("127.0.0.1".equals(uri.getHost()) || "localhost".equals(uri.getHost()))
                        || uri.getPort() < 1 || uri.getPort() > 65535
                        || !observerEndpoint.equals("https://" + uri.getHost() + ":" + uri.getPort())) {
                    throw invalid();
                }
            } catch (IllegalArgumentException badRoute) {
                throw invalid();
            }
            o.writeByte(1);
            put(o, observerEndpoint);
        } else if (!"".equals(observerEndpoint)) {
            throw invalid();
        }
        if (r.read() != -1 || v.read() != -1 || bytes.size() > 32768) throw invalid();
        return new Sources(proof, stores, ByteString.copyFrom(bytes.toByteArray()));
    }

    private static String bucket(String root) throws IOException {
        try {
            var uri = java.net.URI.create(root);
            if (!"s3".equals(uri.getScheme())
                    || uri.getHost() == null
                    || uri.getUserInfo() != null
                    || uri.getPort() != -1
                    || uri.getRawQuery() != null
                    || uri.getRawFragment() != null
                    || !uri.getPath().equals(uri.getRawPath())
                    || uri.getPath().length() < 2
                    || !uri.getPath().equals(uri.normalize().getPath())
                    || uri.getPath().endsWith("/")) throw invalid();
            return uri.getHost();
        } catch (IllegalArgumentException e) {
            throw invalid();
        }
    }

    private static Provider readProvider(DataInputStream d, boolean local) throws IOException {
        var p =
                new Provider(
                        text(d, 2048), sha(d), text(d, 12), text(d, 192), text(d, 192), sha(d));
        if (p.writer.equals(p.observer)) throw invalid();
        bucket(p.root);
        if (local) {
            if (!p.account.equals("minio")
                    || !p.writer.matches("minio:user:[A-Za-z0-9_-]{1,64}")
                    || !p.observer.matches("minio:user:[A-Za-z0-9_-]{1,64}")) throw invalid();
            return p;
        }
        if (!p.account.matches("[0-9]{12}")) throw invalid();
        for (String role : List.of(p.writer, p.observer)) {
            String prefix = "arn:aws:iam::" + p.account + ":role/";
            if (!role.startsWith(prefix)
                    || !role.substring(prefix.length()).matches("[A-Za-z0-9+=,.@_/-]{1,128}")
                    || role.substring(prefix.length()).startsWith("/")
                    || role.endsWith("/")
                    || role.contains("//")) throw invalid();
        }
        return p;
    }

    private static void put(DataOutputStream d, Provider p) throws IOException {
        put(d, p.root);
        d.write(HexFormat.of().parseHex(p.scope));
        put(d, p.account);
        put(d, p.writer);
        put(d, p.observer);
        d.write(HexFormat.of().parseHex(p.guard));
    }

    private static void put(DataOutputStream d, String t) throws IOException {
        byte[] v = t.getBytes(StandardCharsets.US_ASCII);
        d.writeShort(v.length);
        d.write(v);
    }

    private static DataInputStream in(byte[] b, String domain) throws IOException {
        var d = new DataInputStream(new ByteArrayInputStream(b));
        byte[] marker = domain.getBytes(StandardCharsets.US_ASCII);
        if (!Arrays.equals(marker, d.readNBytes(marker.length))) throw invalid();
        return d;
    }

    private static byte[] frame(DataInputStream d, int max) throws IOException {
        int n = d.readUnsignedShort();
        if (n < 1 || n > max) throw invalid();
        var b = new byte[n];
        d.readFully(b);
        return b;
    }

    private static String text(DataInputStream d, int max) throws IOException {
        byte[] b = frame(d, max);
        for (byte c : b) if (c < 33 || c > 126) throw invalid();
        return new String(b, StandardCharsets.US_ASCII);
    }

    private static String sha(DataInputStream d) throws IOException {
        byte[] b = new byte[32];
        d.readFully(b);
        if (Arrays.equals(b, new byte[32])) throw invalid();
        return HexFormat.of().formatHex(b);
    }

    private static IOException invalid() {
        return new IOException(
                "Native original source/provider evidence is incomplete or misbound");
    }
}
