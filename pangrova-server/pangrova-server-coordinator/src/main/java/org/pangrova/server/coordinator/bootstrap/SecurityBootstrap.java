package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.exception.BootstrapFailedException;
import org.pangrova.security.authentication.AuthenticationManager;
import org.pangrova.security.api.authentication.Authenticator;
import org.pangrova.security.api.authorization.AccessControl;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Supplier;

/**
 * Bootstraps the security subsystem (authentication, authorization, access control).
 * Discovers the configured authenticator through the security API.
 */
final class SecurityBootstrap {

    private static final Logger LOG = LoggerFactory.getLogger(SecurityBootstrap.class);

    private final CoordinatorBootstrapConfig config;
    private final Supplier<AccessControl> authorization;

    private AuthenticationManager authenticationManager;
    private AccessControl accessControl;

    SecurityBootstrap(CoordinatorBootstrapConfig config, Supplier<AccessControl> authorization) {
        this.config = java.util.Objects.requireNonNull(config, "config");
        this.authorization = java.util.Objects.requireNonNull(authorization, "authorization");
    }

    /** All production hosts obtain authorization from the selected Meta runtime. */
    static SecurityBootstrap meta(CoordinatorBootstrapConfig config, Supplier<CoordinatorMetaRuntime> runtime) {
        return meta(config, runtime, Optional.empty());
    }

    static SecurityBootstrap meta(CoordinatorBootstrapConfig config, Supplier<CoordinatorMetaRuntime> runtime,
            Optional<MetaIcebergPlanningRead> declarations) {
        return meta(config, runtime, declarations, Optional.empty());
    }

    static SecurityBootstrap meta(CoordinatorBootstrapConfig config, Supplier<CoordinatorMetaRuntime> runtime,
            Optional<MetaIcebergPlanningRead> declarations, Optional<MetaExternalLanceRead> external) {
        if (!config.tenantEnabled()) {
            throw new IllegalStateException("Meta authorization requires tenant isolation");
        }
        config.requireAuthenticatedTenancy();
        var catalogs = new CoordinatorMetaCatalogAuthority(runtime, external, declarations.map(read ->
                new MetaPaimonRead(read.projection(), read.secrets(), config.core().pluginDirectory())), declarations.map(read ->
                new MetaProtectedLanceRead(read.projection(), config.core().pluginDirectory())));
        return new SecurityBootstrap(config, () -> new CoordinatorMetaAccessControl(catalogs, declarations));
    }

    CoordinatorMetaCatalogAuthority metaCatalogAuthority() {
        if (!(accessControl instanceof CoordinatorMetaAccessControl meta)) {
            throw new IllegalStateException("Meta catalog authorization is not active");
        }
        return meta.catalogAuthority();
    }

    void start() {
        if (!config.securityEnabled()) {
            LOG.info("Phase skipped: security not configured");
            return;
        }
        try {
            authenticationManager = startAuthentication(config.securityConfig());
            accessControl = java.util.Objects.requireNonNull(authorization.get(), "accessControl");
            LOG.info("Phase: security — initialized (authenticator={})",
                    config.securityConfig().requireAuthenticator().providerId());
        } catch (Exception e) {
            try {
                shutdown();
            } catch (RuntimeException closeFailure) {
                e.addSuppressed(closeFailure);
            }
            throw new BootstrapFailedException("Security", e);
        }
    }

    void shutdown() {
        AuthenticationManager previous = authenticationManager;
        authenticationManager = null;
        accessControl = null;
        if (previous != null) {
            previous.close();
        }
    }

    static AuthenticationManager startAuthentication(CoordinatorBootstrapConfig.SecurityConfig config) {
        if (config == null) {
            throw new IllegalStateException("Security enabled but no authenticator configured");
        }
        Authenticator authenticator = java.util.Objects.requireNonNull(config.requireAuthenticator().create(),
                "authenticator");
        try {
            boolean bypass = config.bypassesAuthentication();
            if (bypass != authenticator.bypassesAuthentication()) {
                throw new IllegalStateException("Authenticator bypass capability conflicts with configured provider "
                        + config.requireAuthenticator().providerId());
            }
            if (bypass) {
                LOG.error("event=security_alarm severity=CRITICAL component=authentication "
                        + "message=\"Authentication is DISABLED (authenticator=NOOP/bypass): ALL "
                        + "requests are accepted without authentication. This MUST NOT be used in production.\"");
            }
            authenticator.init(bypass ? Map.of("bypass.enabled", "true") : config.authenticatorProperties());
            return new AuthenticationManager(List.of(authenticator));
        } catch (RuntimeException | Error failure) {
            try {
                authenticator.close();
            } catch (RuntimeException | Error cleanup) {
                if (cleanup != failure) {
                    failure.addSuppressed(cleanup);
                }
            }
            throw failure;
        }
    }

    AuthenticationManager authenticationManager() {
        return authenticationManager;
    }

    AccessControl accessControl() {
        return accessControl;
    }

    /**
     * Returns true if the security subsystem is healthy and operational.
     * Checks that authentication and authorization components are initialized.
     */
    boolean isHealthy() {
        if (!config.securityEnabled()) {
            return true; // security disabled = healthy by definition
        }
        return authenticationManager != null && accessControl != null;
    }
}
