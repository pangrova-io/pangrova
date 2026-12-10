package org.pangrova.client.jdbc;

import org.pangrova.client.http.PangrovaRestClient;
import org.pangrova.client.http.authentication.ClientAuthentication;
import org.pangrova.transport.client.security.ResultTransportSecurity;
import org.pangrova.client.http.session.ConnectionPoolConfig;
import org.pangrova.common.client.session.RetryPolicy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.http.HttpClient;
import java.sql.Connection;
import java.sql.Driver;
import java.sql.DriverManager;
import java.sql.DriverPropertyInfo;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Properties;
import java.util.Set;

/**
 * JDBC Driver for Pangrova distributed query engine.
 * Auto-registered via {@code META-INF/services/java.sql.Driver}.
 *
 * <p>URL format: {@code jdbc:pangrova://<host>:<port>[/<catalog>][?property=value]}</p>
 *
 * <p>A single system-trust {@link HttpClient} is shared across JDBC connections,
 * avoiding per-connection thread pool overhead. Connections with an explicit
 * HTTPS trust store own their configured client; trust policies are never shared.
 * The shared client is created lazily on first connection. Explicit executor
 * shutdown preserves failed owners; driver deregistration does not yet transfer
 * or retire existing connection leases.</p>
 */
public final class PangrovaDriver implements Driver {

    private static final Logger LOG = LoggerFactory.getLogger(PangrovaDriver.class);
    private static final int DEFAULT_HTTP_CLIENT_POOL_SIZE = 4;
    private static final Set<String> KNOWN_PROPERTIES = Set.of(
            "token", "user", "password", "ssl", "sslTrustStore", "sslTrustStorePassword",
            "resultTlsRootCa", "resultTlsCertificateChain", "resultTlsPrivateKey",
            "failover", "retries", "connectTimeoutMs", "requestTimeoutMs",
            "poolSize");
    // Matched against a lower-cased key, so these literals stay lower-case even where the documented
    // spelling is mixed case ("resultTls...").
    private static final Set<String> SECURITY_PREFIXES = Set.of("ssl", "auth", "resulttls");
    private static final Map<String, String> CANONICAL_PROPERTIES = documentedSpellings();

    private static Map<String, String> documentedSpellings() {
        Map<String, String> byLowerName = new LinkedHashMap<>();
        for (String name : KNOWN_PROPERTIES.stream().sorted().toList()) {
            byLowerName.put(name.toLowerCase(Locale.ROOT), name);
        }
        return Map.copyOf(byLowerName);
    }

    /**
     * Shared HttpClient instance across all JDBC connections.
     * Lazily initialized on first {@link #connect} call.
     * Thread-safe: HttpClient is immutable after construction.
     */
    private static final JdbcSharedHttpOwner SHARED_HTTP_OWNER = new JdbcSharedHttpOwner();

    static {
        try {
            DriverManager.registerDriver(new PangrovaDriver());
            LOG.debug("event=pangrova_driver_registered");
        } catch (SQLException e) {
            throw new ExceptionInInitializerError(e);
        }
    }

    @Override
    public Connection connect(String url, Properties info) throws SQLException {
        if (!acceptsURL(url)) {
            return null;
        }
        try {
            JdbcConnectionParams params = JdbcUrlParser.parse(url);
            Map<String, String> mergedProps = mergeProperties(params.properties(), info);
            validateProperties(mergedProps);
            int poolSize = parsePoolSize(mergedProps);

            PangrovaRestClient.Builder builder = PangrovaRestClient.builder()
                    .coordinatorHost(params.host())
                    .coordinatorPort(params.port());
            if (!mergedProps.containsKey("sslTrustStore")) {
                builder.httpClient(SHARED_HTTP_OWNER.get(poolSize, mergedProps.containsKey("poolSize")));
            } else {
                builder.httpExecutorThreads(poolSize);
            }
            applyProperties(builder, params.host(), params.port(), mergedProps);

            PangrovaRestClient restClient = builder.build();
            try {
                return new PangrovaConnection(restClient, params.catalog());
            } catch (Exception e) {
                restClient.close();
                throw e;
            }
        } catch (SQLException e) {
            throw e;
        } catch (Exception e) {
            throw new SQLException("Failed to connect to Pangrova: " + e.getMessage(), e);
        }
    }

    private static Map<String, String> mergeProperties(Map<String, String> urlProps, Properties info) {
        Map<String, String> merged = new LinkedHashMap<>(urlProps);
        if (info != null) {
            info.forEach((k, v) -> merged.put(String.valueOf(k), String.valueOf(v)));
        }
        return merged;
    }

    private static void validateProperties(Map<String, String> props) throws SQLException {
        for (String key : props.keySet()) {
            String lower = key.toLowerCase(Locale.ROOT);
            String documented = CANONICAL_PROPERTIES.get(lower);
            if (documented != null) {
                if (!documented.equals(key)) {
                    // Applying only the documented spelling would turn "SSL=false" or "Password" into an
                    // inactive setting, so a mis-spelled security knob must fail rather than connect without it.
                    throw new SQLException("Connection property '" + key + "' must be spelled '" + documented + "'");
                }
                continue;
            }
            for (String prefix : SECURITY_PREFIXES) {
                if (lower.startsWith(prefix)) {
                    throw new SQLException("Unknown security property: " + key);
                }
            }
        }
        String ssl = props.get("ssl");
        if (ssl != null && !"true".equalsIgnoreCase(ssl) && !"false".equalsIgnoreCase(ssl)) {
            throw new SQLException("Invalid value for 'ssl': " + ssl + " (expected 'true' or 'false')");
        }
        boolean tls = "true".equalsIgnoreCase(ssl);
        if (!props.containsKey("sslTrustStore") && props.containsKey("sslTrustStorePassword")) {
            throw new SQLException("'sslTrustStorePassword' requires 'sslTrustStore'");
        }
        if (!tls && (props.containsKey("sslTrustStore") || props.containsKey("sslTrustStorePassword"))) {
            throw new SQLException("TLS trust store settings require 'ssl=true' and are never loaded "
                    + "into a plaintext connection");
        }
    }

    private static void applyProperties(PangrovaRestClient.Builder builder,
                                         String host, int port,
                                         Map<String, String> props) {
        applyAuthAndTlsProperties(builder, props);
        applyTimeoutProperties(builder, props);
        applyRetryPolicy(builder, props);
        applyFailoverConfig(builder, host, port, props);
    }

    private static void applyAuthAndTlsProperties(PangrovaRestClient.Builder builder,
                                                   Map<String, String> props) {
        boolean basic = props.containsKey("user") || props.containsKey("password");
        if (basic && props.containsKey("token")) {
            throw new IllegalArgumentException("Bearer token and Basic credentials are mutually exclusive");
        }
        if (basic) {
            builder.authentication(ClientAuthentication.basic(props.get("user"), props.get("password")));
        }
        if (props.containsKey("token")) {
            builder.bearerToken(props.get("token"));
        }
        if ("true".equalsIgnoreCase(props.get("ssl"))) {
            builder.useTls(true);
        }
        if (props.containsKey("sslTrustStore")) {
            builder.trustStorePath(props.get("sslTrustStore"));
        }
        if (props.containsKey("sslTrustStorePassword")) {
            builder.trustStorePassword(props.get("sslTrustStorePassword"));
        }
        builder.resultTransportSecurity(new ResultTransportSecurity(false,
                materialPath(props.get("resultTlsRootCa")), materialPath(props.get("resultTlsCertificateChain")),
                materialPath(props.get("resultTlsPrivateKey"))));
    }

    private static java.nio.file.Path materialPath(String value) {
        return value == null ? null : java.nio.file.Path.of(value);
    }

    private static void applyTimeoutProperties(PangrovaRestClient.Builder builder,
                                               Map<String, String> props) {
        if (props.containsKey("connectTimeoutMs")) {
            builder.connectTimeout(Duration.ofMillis(
                    Long.parseLong(props.get("connectTimeoutMs"))));
        }
        if (props.containsKey("requestTimeoutMs")) {
            builder.requestTimeout(Duration.ofMillis(
                    Long.parseLong(props.get("requestTimeoutMs"))));
        }
    }

    private static void applyRetryPolicy(PangrovaRestClient.Builder builder,
                                         Map<String, String> props) {
        if (props.containsKey("retries")) {
            int maxRetries = Integer.parseInt(props.get("retries"));
            builder.retryPolicy(new RetryPolicy(maxRetries,
                    RetryPolicy.DEFAULT.initialDelay(),
                    RetryPolicy.DEFAULT.maxDelay(),
                    RetryPolicy.DEFAULT.backoffMultiplier()));
        }
    }

    private static void applyFailoverConfig(PangrovaRestClient.Builder builder,
                                            String host, int port,
                                            Map<String, String> props) {
        if (props.containsKey("failover")) {
            String[] backups = props.get("failover").split(",");
            List<String> endpoints = new ArrayList<>();
            endpoints.add(host + ":" + port);
            for (String backup : backups) {
                endpoints.add(backup.trim());
            }
            builder.connectionPoolConfig(ConnectionPoolConfig.withFailover(endpoints));
        }
    }

    @Override
    public boolean acceptsURL(String url) {
        return JdbcUrlParser.accepts(url);
    }

    @Override
    public DriverPropertyInfo[] getPropertyInfo(String url, Properties info) {
        Map<String, String> current = new LinkedHashMap<>();
        if (url != null && acceptsURL(url)) {
            try {
                JdbcConnectionParams params = JdbcUrlParser.parse(url);
                current.putAll(params.properties());
            } catch (Exception ignored) {
            }
        }
        if (info != null) {
            info.forEach((k, v) -> current.put(String.valueOf(k), String.valueOf(v)));
        }
        return new DriverPropertyInfo[]{
                secretInfo("token", "Bearer token for authentication"),
                propInfo("user", current.get("user"), "Username for Basic authentication"),
                secretInfo("password", "Password for Basic authentication"),
                propInfo("ssl", current.get("ssl"), "Enable TLS (true/false)"),
                propInfo("sslTrustStore", current.get("sslTrustStore"), "Path to trust store"),
                secretInfo("sslTrustStorePassword", "Trust store password"),
                propInfo("resultTlsRootCa", current.get("resultTlsRootCa"), "PEM result-channel trust roots"),
                propInfo("resultTlsCertificateChain", current.get("resultTlsCertificateChain"),
                        "PEM result client certificate chain"),
                secretInfo("resultTlsPrivateKey", "PEM result client private key"),
                propInfo("failover", current.get("failover"), "Comma-separated backup host:port endpoints"),
                propInfo("retries", current.get("retries"), "Max retry attempts"),
                propInfo("connectTimeoutMs", current.get("connectTimeoutMs"), "Connect timeout in milliseconds"),
                propInfo("requestTimeoutMs", current.get("requestTimeoutMs"), "Request timeout in milliseconds"),
                propInfo("poolSize", current.get("poolSize"), "HTTP client thread pool size (default: 4)"),
        };
    }

    private static DriverPropertyInfo propInfo(String name, String value, String description) {
        DriverPropertyInfo pi = new DriverPropertyInfo(name, value);
        pi.required = false;
        pi.description = description;
        return pi;
    }

    /**
     * Advertises a credential-bearing property without echoing its configured value. Tooling that
     * inspects {@link DriverPropertyInfo} routinely logs or displays the reported values, so a
     * credential must never travel back out through this metadata surface.
     */
    private static DriverPropertyInfo secretInfo(String name, String description) {
        return propInfo(name, null, description + " (never echoed)");
    }

    @Override
    public int getMajorVersion() {
        return 0;
    }

    @Override
    public int getMinorVersion() {
        return 1;
    }

    @Override
    public boolean jdbcCompliant() {
        return false;
    }

    @Override
    public java.util.logging.Logger getParentLogger() throws SQLFeatureNotSupportedException {
        throw new SQLFeatureNotSupportedException("java.util.logging not supported");
    }

    /**
     * Explicitly drains the shared HTTP executor; failure retains its owner for retry.
     * This is not automatically invoked by driver deregistration or JVM shutdown.
     */
    static void shutdownSharedClient() {
        SHARED_HTTP_OWNER.close();
        LOG.info("event=shared_http_executor_terminated");
    }

    private static int parsePoolSize(Map<String, String> props) {
        String value = props.get("poolSize");
        if (value == null) {
            return DEFAULT_HTTP_CLIENT_POOL_SIZE;
        }
        try {
            int threads = Integer.parseInt(value);
            if (threads < 1) throw new IllegalArgumentException("poolSize must be a positive integer");
            return threads;
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("poolSize must be a positive integer", e);
        }
    }
}
