package org.pangrova.testing.integration.e2e.speculation;

import org.pangrova.persistence.jdbc.migration.SchemaMigrationRunner;
import org.pangrova.persistence.security.postgresql.tenant.JdbcTenantStore;
import org.pangrova.security.api.authentication.AuthenticationRequest;
import org.pangrova.security.auth.ldap.LdapAuthenticator;
import org.pangrova.security.api.enums.Privilege;
import org.pangrova.security.api.policy.PrivilegeGrant;
import org.pangrova.security.api.policy.Role;
import org.pangrova.security.api.policy.UserRoleAssignment;
import org.pangrova.persistence.security.postgresql.policy.JdbcGrantStore;
import org.pangrova.persistence.security.postgresql.policy.JdbcRoleStore;
import org.pangrova.security.api.tenant.ResourceQuota;
import org.pangrova.security.api.tenant.Tenant;
import org.pangrova.security.api.enums.TenantRole;
import org.pangrova.security.api.enums.TenantStatus;
import org.pangrova.testing.integration.e2e.SharedTestContainers;
import org.postgresql.ds.PGSimpleDataSource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.containers.wait.strategy.WaitAllStrategy;
import org.testcontainers.images.builder.Transferable;
import org.testcontainers.utility.DockerImageName;

import java.nio.charset.StandardCharsets;
import java.security.SecureRandom;
import java.sql.DriverManager;
import java.time.Duration;
import java.time.Instant;
import java.util.Base64;
import java.util.List;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.UUID;

import static org.awaitility.Awaitility.await;

/** Owns real directory authentication and isolated migrated PostgreSQL state. */
final class ProcessSecurityAuthority implements AutoCloseable {
    static final String USER = "spec_user";
    static final String INSERT_ONLY_USER = "spec_insert_only";
    private static final String INSERT_ONLY_ROLE = "spec_target_insert";
    private final String insertPassword = UUID.randomUUID().toString();
    private PrivilegeGrant insertOnly;
    static final String PEER_WRITER = "quality_peer_writer";
    private final String writerPassword = UUID.randomUUID().toString();
    static final String SECOND_USER = "quality_peer";
    static final String SECOND_TENANT = "quality-peer-tenant";
    private final String peerPassword = UUID.randomUUID().toString();
    private boolean secondTenant;
    static final String PASSWORD = "spéc:process-password";
    static final String TENANT = "spec-process-tenant";
    // Migrations own fixed schemas (materialization, cdc, ...), so isolation is a whole database.
    // The external Shuffle service references public.execution_anchor and public.execution_read_window.
    // Keep the production schema in the isolated database for every process and its JDBC relay.
    private final String database = "spec_" + UUID.randomUUID().toString().replace("-", "");
    private final boolean isolatedServer;
    private final Network network;
    private PostgreSQLContainer<?> ownedPostgres;
    private final String queryPeerKey = newQueryPeerKey();
    private final PGSimpleDataSource dataSource = new PGSimpleDataSource();
    private final LinkedHashSet<String> models = new LinkedHashSet<>();
    private final LinkedHashSet<String> catalogs = new LinkedHashSet<>(List.of("spec_catalog"));
    private final LinkedHashSet<String> schemas = new LinkedHashSet<>(List.of("default"));
    private final GenericContainer<?> ldap;
    private boolean storageCreated;

    ProcessSecurityAuthority(Network network) {
        this(network, false);
    }

    ProcessSecurityAuthority(Network network, boolean isolatedServer) {
        this.network = network;
        this.isolatedServer = isolatedServer;
        ldap = new GenericContainer<>(DockerImageName.parse("osixia/openldap:1.5.0"))
                .withNetwork(network).withNetworkAliases("spec-directory").withExposedPorts(389)
                .withEnv("LDAP_ORGANISATION", "Pangrova")
                .withEnv("LDAP_DOMAIN", "pangrova.org").withEnv("LDAP_ADMIN_PASSWORD", "directory-admin")
                .withEnv("LDAP_TLS", "false")
                .withCopyToContainer(Transferable.of(ldif(USER, PASSWORD).getBytes(StandardCharsets.UTF_8)),
                        "/container/service/slapd/assets/config/bootstrap/ldif/custom/spec-user.ldif")
                .withCommand("--copy-service")
                // The image opens port 389 during LDIF bootstrap and closes it before serving.
                .waitingFor(new WaitAllStrategy()
                        .withStrategy(Wait.forLogMessage(".*First start is done[.]{3}.*\\s", 1))
                        .withStrategy(Wait.forListeningPort())
                        .withStartupTimeout(Duration.ofSeconds(120)));
    }

    void start() throws Exception {
        try {
            if (isolatedServer) {
                ownedPostgres = SharedTestContainers.startIsolatedPostgres(network);
            }
            initializeDatabase();
            ldap.start();
            verifyDirectory();
        } catch (Exception | Error startupFailure) {
            try {
                close();
            } catch (Exception cleanupFailure) {
                startupFailure.addSuppressed(cleanupFailure);
            }
            throw startupFailure;
        }
    }

    PGSimpleDataSource dataSource() { return dataSource; }

    String queryPeerKey() { return queryPeerKey; }

    private static String newQueryPeerKey() {
        byte[] key = new byte[32];
        new SecureRandom().nextBytes(key);
        return Base64.getEncoder().encodeToString(key);
    }

    private int concurrentQueries = 2;

    void enableInsertOnlyWriter(String catalog, String table) {
        if (storageCreated || insertOnly != null || !catalog.matches("[a-z_][a-z0-9_]*")
                || !table.matches("[a-z_][a-z0-9_]*")) {
            throw new IllegalStateException("Expected one exact INSERT target before process startup");
        }
        insertOnly = PrivilegeGrant.of(INSERT_ONLY_ROLE, Privilege.INSERT, "TABLE", catalog, "default", table, null);
        byte[] writerEntry = ldif(INSERT_ONLY_USER, insertPassword).getBytes(StandardCharsets.UTF_8);
        ldap.withCopyToContainer(Transferable.of(writerEntry),
                "/container/service/slapd/assets/config/bootstrap/ldif/custom/insert-writer.ldif");
    }

    String insertPassword() {
        if (insertOnly == null) throw new IllegalStateException("INSERT writer is not configured");
        return insertPassword;
    }

    void enableSecondTenant() {
        if (storageCreated) throw new IllegalStateException("Process permissions are already initialized");
        secondTenant = true;
        String users = ldif(SECOND_USER, peerPassword) + "\n" + ldif(PEER_WRITER, writerPassword);
        ldap.withCopyToContainer(Transferable.of(users.getBytes(StandardCharsets.UTF_8)),
                "/container/service/slapd/assets/config/bootstrap/ldif/custom/quality-peer.ldif");
    }

    String writerPassword() {
        if (!secondTenant) throw new IllegalStateException("Second tenant is not configured");
        return writerPassword;
    }

    String peerPassword() {
        if (!secondTenant) throw new IllegalStateException("Second tenant is not configured");
        return peerPassword;
    }

    void useSingleQuerySlot() {
        if (storageCreated) throw new IllegalStateException("Process permissions are already initialized");
        concurrentQueries = 1;
    }

    void allowModel(String model) {
        if (storageCreated) throw new IllegalStateException("Process permissions are already initialized");
        models.add(model);
    }

    void allowCatalog(String catalog, String... additionalSchemas) {
        if (storageCreated) throw new IllegalStateException("Process permissions are already initialized");
        catalogs.add(catalog);
        schemas.addAll(List.of(additionalSchemas));
    }
    String hostLdapUrl() {
        return "ldap://" + ldap.getHost() + ":" + ldap.getMappedPort(389);
    }
    private PostgreSQLContainer<?> postgres() {
        return isolatedServer ? java.util.Objects.requireNonNull(ownedPostgres, "Isolated PostgreSQL not started")
                : SharedTestContainers.POSTGRES;
    }

    String hostJdbcUrl() {
        String url = postgres().getJdbcUrl().replaceFirst("/[^/?]+(?=\\?|$)", "/" + database);
        return url + (url.contains("?") ? "&" : "?") + "currentSchema=public";
    }
    String processJdbcUrl() {
        String url = "jdbc:postgresql://host.testcontainers.internal:" + postgres().getMappedPort(5432)
                + "/" + database;
        return url + "?currentSchema=public";
    }
    int postgresPort() { return postgres().getMappedPort(5432); }

    private void initializeDatabase() throws Exception {
        var postgres = postgres();
        try (var connection = DriverManager.getConnection(postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword());
             var statement = connection.createStatement()) {
            statement.execute("CREATE DATABASE " + database);
            storageCreated = true;
        }
        dataSource.setURL(hostJdbcUrl());
        dataSource.setUser(postgres.getUsername());
        dataSource.setPassword(postgres.getPassword());
        SchemaMigrationRunner.migrate(dataSource);
        initializePermissions();
    }

    private void initializePermissions() {
        var roles = new JdbcRoleStore(dataSource);
        roles.createRole(Role.of("spec_process_operator"));
        roles.grantRoleToUser(UserRoleAssignment.of(USER, "spec_process_operator"));
        var grants = new JdbcGrantStore(dataSource);
        for (String model : models) {
            for (var privilege : List.of(Privilege.MANAGE_MODEL, Privilege.USAGE_MODEL)) {
                grants.addGrant(PrivilegeGrant.of("spec_process_operator", privilege, "MODEL", model, null, null, null));
            }
        }
        for (String catalog : catalogs) {
            grants.addGrant(PrivilegeGrant.of("spec_process_operator", Privilege.ALL, "CATALOG", catalog, "*", "*", null));
        }
        var tenants = new JdbcTenantStore(dataSource);

        tenants.createTenant(new Tenant(TENANT, "Process speculation", TenantStatus.ACTIVE,
                new ResourceQuota(1L << 30, concurrentQueries, 2, 300_000, 4L << 30, 100, 40L << 30, 4L << 30),
                List.copyOf(catalogs), List.copyOf(schemas), null, Map.of(), Instant.now(), USER));
        tenants.addUserToTenant(TENANT, USER, TenantRole.OWNER);
        if (insertOnly != null) {
            roles.createRole(Role.of(INSERT_ONLY_ROLE));
            roles.grantRoleToUser(UserRoleAssignment.of(INSERT_ONLY_USER, INSERT_ONLY_ROLE));
            grants.addGrant(insertOnly);
            tenants.addUserToTenant(TENANT, INSERT_ONLY_USER, TenantRole.MEMBER);
        }
        if (secondTenant) {
            roles.grantRoleToUser(UserRoleAssignment.of(SECOND_USER, "spec_process_operator"));
            tenants.createTenant(new Tenant(SECOND_TENANT, "Quality peer", TenantStatus.ACTIVE,
                    tenants.getTenant(TENANT).orElseThrow().quota(), List.copyOf(catalogs), List.copyOf(schemas),
                    null, Map.of(), Instant.now(), SECOND_USER));
            tenants.addUserToTenant(SECOND_TENANT, SECOND_USER, TenantRole.OWNER);
            roles.grantRoleToUser(UserRoleAssignment.of(PEER_WRITER, "spec_process_operator"));
            tenants.addUserToTenant(SECOND_TENANT, PEER_WRITER, TenantRole.MEMBER);
        }
    }

    private void verifyDirectory() {
        try (var authenticator = new LdapAuthenticator()) {
            authenticator.init(Map.of("ldapUrl", hostLdapUrl(),
                    "baseDn", "dc=pangrova,dc=org", "userDnPattern", "uid={0},dc=pangrova,dc=org"));
            await("actual directory user bind").pollDelay(Duration.ZERO).atMost(Duration.ofSeconds(30)).until(() -> {
                try (var request = new AuthenticationRequest(USER, PASSWORD.toCharArray(), null, null, Map.of(), "127.0.0.1")) {
                    return authenticator.authenticate(request).success();
                }
            });
        }
    }

    private static String ldif(String user, String password) {
        return "dn: uid=" + user + ",dc=pangrova,dc=org\nobjectClass: inetOrgPerson\n"
                + "cn: Process User\nsn: User\nuid: " + user + "\nuserPassword:: "
                + java.util.Base64.getEncoder().encodeToString(password.getBytes(StandardCharsets.UTF_8)) + "\n";
    }

    @Override public void close() throws Exception {
        try (AutoCloseable postgresOwner = this::stopOwnedPostgres; AutoCloseable directory = ldap::stop) {
            if (storageCreated && !isolatedServer) {
                var postgres = postgres();
                try (var connection = DriverManager.getConnection(
                        postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword());
                     var statement = connection.createStatement()) {
                    statement.execute("DROP DATABASE " + database + " WITH (FORCE)");
                    storageCreated = false;
                }
            }
        }
    }

    private void stopOwnedPostgres() {
        if (ownedPostgres != null) {
            ownedPostgres.stop();
            ownedPostgres = null;
            storageCreated = false;
        }
    }
}
