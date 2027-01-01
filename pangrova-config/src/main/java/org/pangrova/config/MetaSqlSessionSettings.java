package org.pangrova.config;

import org.pangrova.config.constants.MetaDeploymentOptions;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Objects;

/**
 * Dedicated mTLS material for the Meta roles required by the SQL session
 * and task window surface: the AuthenticationIssuer source channel, the
 * QueryJournalProvider accepted-assignment channel and the independent
 * TaskWindow channel. All reuse the single selected Meta endpoint, CA and peer
 * pin; none may reuse the ordinary Coordinator certificate.
 */
public record MetaSqlSessionSettings(Path authenticationIssuerCertificateChain,
        Path authenticationIssuerPrivateKey, Path queryJournalProviderCertificateChain,
        Path queryJournalProviderPrivateKey, Path taskWindowCertificateChain, Path taskWindowPrivateKey) {
    public MetaSqlSessionSettings {
        authenticationIssuerCertificateChain = material(authenticationIssuerCertificateChain,
                "AuthenticationIssuer certificate chain");
        authenticationIssuerPrivateKey = material(authenticationIssuerPrivateKey,
                "AuthenticationIssuer private key");
        queryJournalProviderCertificateChain = material(queryJournalProviderCertificateChain,
                "QueryJournalProvider certificate chain");
        queryJournalProviderPrivateKey = material(queryJournalProviderPrivateKey,
                "QueryJournalProvider private key");
        taskWindowCertificateChain = material(taskWindowCertificateChain,
                "TaskWindow certificate chain");
        taskWindowPrivateKey = material(taskWindowPrivateKey,
                "TaskWindow private key");
    }

    /** Compatibility for callers that construct only SQL session roles before TaskWindow is wired. */
    public MetaSqlSessionSettings(Path authenticationIssuerCertificateChain, Path authenticationIssuerPrivateKey,
            Path queryJournalProviderCertificateChain, Path queryJournalProviderPrivateKey) {
        this(authenticationIssuerCertificateChain, authenticationIssuerPrivateKey, queryJournalProviderCertificateChain,
                queryJournalProviderPrivateKey, queryJournalProviderCertificateChain, queryJournalProviderPrivateKey);
    }

    /** Explicit Meta mode requires complete, readable dedicated role material; no partial disable. */
    public static MetaSqlSessionSettings from(PangrovaConfiguration config) {
        Objects.requireNonNull(config, "config");
        return new MetaSqlSessionSettings(
                path(config, MetaDeploymentOptions.AUTHENTICATION_ISSUER_CERTIFICATE_CHAIN),
                path(config, MetaDeploymentOptions.AUTHENTICATION_ISSUER_PRIVATE_KEY),
                path(config, MetaDeploymentOptions.QUERY_JOURNAL_PROVIDER_CERTIFICATE_CHAIN),
                path(config, MetaDeploymentOptions.QUERY_JOURNAL_PROVIDER_PRIVATE_KEY),
                path(config, MetaDeploymentOptions.TASK_WINDOW_CERTIFICATE_CHAIN),
                path(config, MetaDeploymentOptions.TASK_WINDOW_PRIVATE_KEY));
    }

    private static Path path(PangrovaConfiguration config, ConfigOption<String> option) {
        String value = config.getString(option);
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("Missing explicit Meta SQL session TLS path: " + option.key());
        }
        return Path.of(value);
    }

    private static Path material(Path path, String description) {
        Objects.requireNonNull(path, description);
        if (!Files.isRegularFile(path) || !Files.isReadable(path)) {
            throw new IllegalArgumentException(description + " is unavailable");
        }
        return path;
    }

    @Override public String toString() {
        return "MetaSqlSessionSettings[dedicated roles, credentials redacted]";
    }
}
