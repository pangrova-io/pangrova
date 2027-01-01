// SPDX-License-Identifier: Apache-2.0
package org.pangrova.testing.integration.e2e.speculation;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import org.pangrova.common.json.JsonMapperFactory;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.images.builder.Transferable;

/** The issuer is the exact HTTPS MinIO container. Never pass its root credentials to a role process. */
final class NativeMinioUsers {
    private NativeMinioUsers() {}

    static String paimon(String bucket, boolean write) {
        var arn = "arn:aws:s3:::" + bucket;
        var statements = new ArrayList<Map<String, Object>>();
        statements.add(Map.of("Effect", "Allow", "Resource", List.of(arn + "/paimon/*"),
                "Action", write ? List.of("s3:PutObject") : List.of("s3:GetObjectVersion")));
        if (!write) {
            statements.add(Map.of("Effect", "Allow", "Resource", List.of(arn),
                    "Action", List.of("s3:ListBucketVersions"),
                    "Condition", Map.of("StringLike", Map.of("s3:prefix", "paimon/*"))));
        }
        return JsonMapperFactory.shared().valueToTree(
                Map.of("Version", "2012-10-17", "Statement", statements)).toString();
    }

    static Map<String, String> install(GenericContainer<?> minio, Path ca, Map<String, String> policies)
            throws IOException {
        var users = new HashMap<String, String>();
        String path = "/tmp/pangrova-minio-" + UUID.randomUUID();
        var script = new StringBuilder("""
                set -eu
                umask 077
                export HOME="$(mktemp -d)"
                trap 'rm -rf "$HOME"; rm -f "$0"' EXIT
                export MC_CONFIG_DIR="$HOME/.mc"
                mkdir -p "$MC_CONFIG_DIR/certs/CAs"
                cat > "$MC_CONFIG_DIR/certs/CAs/local.crt" <<'END_CA'
                """);
        script.append(Files.readString(ca, StandardCharsets.US_ASCII)).append("\nEND_CA\n");
        script.append("""
                command -v mc >/dev/null || { echo missing-minio-client; exit 1; }
                mc alias set local https://localhost:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null 2>&1 ||
                    { echo issuer-tls; exit 1; }
                install_user() {
                    mc admin user add local "$1" "$2" >/dev/null 2>&1 || { echo "create-user $1"; exit 1; }
                    mc admin policy create local "$1" "$HOME/policy.json" >/dev/null 2>&1 ||
                        { echo "create-policy $1"; exit 1; }
                    mc admin policy attach local "$1" --user "$1" >/dev/null 2>&1 ||
                        { echo "attach-policy $1"; exit 1; }
                }
                """);
        for (var entry : policies.entrySet()) {
            var id = entry.getKey();
            String secret = UUID.randomUUID().toString();
            if (!id.matches("[a-z0-9]{3,32}") || entry.getValue().contains("\n")) {
                throw new IOException("Invalid MinIO role document");
            }
            users.put(id, secret);
            script.append("cat > \"$HOME/policy.json\" <<'END_POLICY'\n")
                    .append(entry.getValue()).append("\nEND_POLICY\n")
                    .append("install_user ").append(id).append(' ').append(secret).append('\n');
        }
        // The command log contains only a random path. Temporary material lives inside this disposable instance.
        minio.copyFileToContainer(Transferable.of(script.toString().getBytes(StandardCharsets.UTF_8), 0600), path);
        try {
            var result = minio.execInContainer("sh", path);
            if (result.getExitCode() != 0) {
                throw new IOException("Could not establish isolated native IAM: " + result.getStdout().trim());
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IOException("MinIO issuer interrupted", interrupted);
        }
        return Map.copyOf(users);
    }
}
