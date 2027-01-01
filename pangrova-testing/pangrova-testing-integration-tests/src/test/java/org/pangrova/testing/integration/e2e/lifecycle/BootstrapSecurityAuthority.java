package org.pangrova.testing.integration.e2e.lifecycle;

import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.eclipse.jetty.server.Request;
import org.eclipse.jetty.server.Server;
import org.eclipse.jetty.server.handler.AbstractHandler;
import org.pangrova.server.coordinator.bootstrap.CoordinatorBootstrapConfig;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.security.KeyPairGenerator;
import java.security.interfaces.RSAPublicKey;
import java.util.Arrays;
import java.util.Base64;
import java.util.Map;
import java.util.UUID;

/** Real RSA/JWKS discovery authority; no auth bypass or fake Coordinator. */
final class BootstrapSecurityAuthority implements AutoCloseable {
    private final String secret = "bootstrap-" + UUID.randomUUID();
    private final Server issuer;
    private final String publicKeys;

    BootstrapSecurityAuthority() throws Exception {
        var generator = KeyPairGenerator.getInstance("RSA");
        generator.initialize(2048);
        var key = (RSAPublicKey) generator.generateKeyPair().getPublic();
        publicKeys = "{\"keys\":[{\"kty\":\"RSA\",\"kid\":\"bootstrap-key\",\"n\":\""
                + unsigned(key.getModulus().toByteArray()) + "\",\"e\":\""
                + unsigned(key.getPublicExponent().toByteArray()) + "\"}]}";
        issuer = new Server(new InetSocketAddress("127.0.0.1", 0));
        issuer.setHandler(new DiscoveryHandler());
        issuer.start();
    }

    CoordinatorBootstrapConfig config(String id) {
        var defaults = CoordinatorBootstrapConfig.withDefaults(id, 0);
        return new CoordinatorBootstrapConfig(defaults.core(),
                new CoordinatorBootstrapConfig.FeatureFlags(false, true, false, false, false, false, false),
                defaults.query(), defaults.transport(), defaults.workerHealth(),
                new CoordinatorBootstrapConfig.SecurityConfig(
                        "OAUTH2", secret,
                        Map.of("issuerUri", issuerUri(), "audience", "worker-bootstrap")), null);
    }

    String secret() { return secret; }
    private String issuerUri() { return "http://127.0.0.1:" + issuer.getURI().getPort(); }

    private static String unsigned(byte[] value) {
        byte[] bytes = value[0] == 0 ? Arrays.copyOfRange(value, 1, value.length) : value;
        return Base64.getUrlEncoder().withoutPadding().encodeToString(bytes);
    }

    @Override
    public void close() throws Exception {
        issuer.stop();
    }

    private final class DiscoveryHandler extends AbstractHandler {
        @Override
        public void handle(String target, Request base, HttpServletRequest request, HttpServletResponse response)
                throws IOException {
            String json;
            if (target.equals("/.well-known/openid-configuration")) {
                json = "{\"jwks_uri\":\"" + issuerUri() + "/jwks\"}";
            } else if (target.equals("/jwks")) {
                json = publicKeys;
            } else {
                response.setStatus(404);
                base.setHandled(true);
                return;
            }
            response.setStatus(200);
            response.setContentType("application/json");
            response.getOutputStream().write(json.getBytes(StandardCharsets.UTF_8));
            base.setHandled(true);
        }
    }
}
