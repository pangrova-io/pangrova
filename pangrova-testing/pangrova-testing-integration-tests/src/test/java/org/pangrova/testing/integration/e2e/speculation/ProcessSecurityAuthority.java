package org.pangrova.testing.integration.e2e.speculation;

import org.pangrova.security.api.authentication.AuthenticationRequest;
import org.pangrova.security.auth.ldap.LdapAuthenticator;
import org.pangrova.testing.integration.e2e.SharedTestContainers;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.containers.wait.strategy.WaitAllStrategy;
import org.testcontainers.images.builder.Transferable;
import org.testcontainers.utility.DockerImageName;

import java.nio.charset.StandardCharsets;
import java.security.SecureRandom;
import java.io.DataOutputStream;
import java.io.IOException;
import java.time.Duration;
import java.util.Base64;
import java.util.List;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.UUID;

import static org.awaitility.Awaitility.await;

/** Owns real directory authentication and the signed tenant roster for an independent Meta authority. */
final class ProcessSecurityAuthority implements AutoCloseable {
    static final String USER = "spec_user";
    static final String INSERT_ONLY_USER = "spec_insert_only";
    static final String ADMIN = "spec_admin";
    private final String adminPassword = UUID.randomUUID().toString();
    private final String insertPassword = UUID.randomUUID().toString();
    private List<String> insertOnly;
    static final String PEER_WRITER = "quality_peer_writer";
    private final String writerPassword = UUID.randomUUID().toString();
    static final String SECOND_USER = "quality_peer";
    static final String SECOND_TENANT = "quality-peer-tenant";
    private final String peerPassword = UUID.randomUUID().toString();
    private boolean secondTenant;
    static final String PASSWORD = "spéc:process-password";
    static final String TENANT = "spec-process-tenant";
    private PaimonFirstReadProvisioning paimonFirst;
    private IcebergFirstReadProvisioning icebergFirst;
    private ProcessMetaAuthority authority;

    IndependentNativeQualification nativeRelease(ProcessMetaAuthority.Features features) throws Exception {
        if (features.applicationRoot().isEmpty()) return null;
        if (!storageCreated || authority != null || icebergFirst == null || indexProvision != null || paimonFirst != null) {
            throw new IllegalStateException("Native qualification requires the original managed Iceberg roster");
        }
        return new IndependentNativeQualification();
    }
    private String externalCatalog;
    private final String queryPeerKey = newQueryPeerKey();
    private final LinkedHashSet<String> models = new LinkedHashSet<>();
    private final LinkedHashSet<String> catalogs = new LinkedHashSet<>(List.of("spec_catalog"));
    private final LinkedHashSet<String> schemas = new LinkedHashSet<>(List.of("default"));
    private final GenericContainer<?> ldap;
    private boolean storageCreated;

    ProcessSecurityAuthority(Network network) {
        ldap = new GenericContainer<>(DockerImageName.parse("osixia/openldap:1.5.0"))
                .withNetwork(network).withNetworkAliases("spec-directory").withExposedPorts(389)
                .withEnv("LDAP_ORGANISATION", "Pangrova")
                .withEnv("LDAP_DOMAIN", "pangrova.org").withEnv("LDAP_ADMIN_PASSWORD", "directory-admin")
                .withEnv("LDAP_TLS", "false")
                .withCopyToContainer(Transferable.of((ldif(USER, PASSWORD) + "\n" + ldif(ADMIN, adminPassword))
                                .getBytes(StandardCharsets.UTF_8)),
                        "/container/service/slapd/assets/config/bootstrap/ldif/custom/spec-user.ldif")
                .withCommand("--copy-service")
                // The image opens port 389 during LDIF bootstrap and closes it before serving.
                .waitingFor(new WaitAllStrategy()
                        .withStrategy(Wait.forLogMessage(".*First start is done[.]{3}.*\\s", 1))
                        .withStrategy(Wait.forListeningPort())
                        .withStartupTimeout(Duration.ofSeconds(120)));
    }

    void start(java.nio.file.Path workspace, IndependentStageStorage storage,
            ProcessMetaAuthority.Features features) throws Exception {
        try {
            if (storageCreated) throw new IllegalStateException("Process roster already signed");
            storageCreated = true;
            authority = new ProcessMetaAuthority(workspace, storage, this, features);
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

    ProcessMetaAuthority meta() { return java.util.Objects.requireNonNull(authority, "MetaServer not started"); }

    String adminPassword() { return adminPassword; }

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
        insertOnly = List.of(catalog, table);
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

    /** Only the external Iceberg JDBC connector opts into this schema. */
    synchronized String hostJdbcUrl() {
        if (externalCatalog == null) {
            var external = SharedTestContainers.externalCatalog();
            String schema = "iceberg_" + UUID.randomUUID().toString().replace("-", "");
            try (var connection = java.sql.DriverManager.getConnection(
                    external.getJdbcUrl(), external.getUsername(), external.getPassword());
                    var statement = connection.createStatement()) {
                statement.execute("CREATE SCHEMA " + schema);
            } catch (java.sql.SQLException failure) {
                throw new IllegalStateException("Cannot isolate the external Iceberg catalog", failure);
            }
            String url = external.getJdbcUrl();
            externalCatalog = url + (url.contains("?") ? "&" : "?") + "currentSchema=" + schema;
        }
        return externalCatalog;
    }

    record IndexProvision(String coordinator,String root,LocalReleaseEvidence.PreparedSigner signer) {
        java.util.List<String> publicStartup(){
            var raw=((java.security.interfaces.EdECPublicKey)signer.keypair().getPublic()).getEncoded();
            String pub=java.util.HexFormat.of().formatHex(java.util.Arrays.copyOfRange(raw,raw.length-32,raw.length));
            return List.of("index-retirement-v17",coordinator,TENANT,root,pub);
        }
        java.nio.file.Path grant(){return signer.key().resolveSibling("meta-delegate.json");}
    }
    private IndexProvision indexProvision;
    void provisionIndexRetirement(java.nio.file.Path workspace,String coordinator,String root)throws Exception{
        if(storageCreated||paimonFirst!=null||icebergFirst!=null||indexProvision!=null)throw new IllegalStateException("Retirement must precede isolated bootstrap");
        var owner=java.nio.file.Files.createDirectory(workspace.resolve("retirement"));
        indexProvision=new IndexProvision(coordinator,root,LocalReleaseEvidence.NATIVE_INDEX_RETIREMENT.prepare(owner));
    }
    java.util.Optional<IndexProvision> indexRetirement(){return java.util.Optional.ofNullable(indexProvision);}

    void provisionIceberg(IcebergFirstReadProvisioning seed) {
        if (storageCreated || paimonFirst != null || icebergFirst != null || indexProvision != null
                || !catalogs.contains(seed.catalog().name())) {
            throw new IllegalStateException("Iceberg seed requires an expressly permitted first catalog");
        }
        icebergFirst = java.util.Objects.requireNonNull(seed);
    }

    java.util.Optional<IcebergFirstReadProvisioning> icebergFirstRead() {
        return java.util.Optional.ofNullable(icebergFirst);
    }

    void provisionPaimon(PaimonFirstReadProvisioning seed) {
        if (storageCreated || paimonFirst != null || icebergFirst != null || indexProvision != null) throw new IllegalStateException("Paimon seed must precede startup");
        paimonFirst = java.util.Objects.requireNonNull(seed);
    }

    java.util.Optional<PaimonFirstReadProvisioning> paimonFirstRead() {
        return java.util.Optional.ofNullable(paimonFirst);
    }

    void writeRoster(DataOutputStream writer) throws IOException {
        writer.writeInt(concurrentQueries);
        writer.writeUTF(TENANT);
        writer.writeUTF(USER);
        for (var values : List.of(catalogs, schemas, models)) {
            if (values.size() > 65535) throw new IOException("Oversized process roster");
            writer.writeShort(values.size());
            for (var name : values) writer.writeUTF(name);
        }
        writer.writeUTF(ADMIN);
        writer.writeBoolean(insertOnly != null);
        if (insertOnly != null) {
            writer.writeUTF(INSERT_ONLY_USER);
            writer.writeUTF(insertOnly.get(0));
            writer.writeUTF(insertOnly.get(1));
        }
        writer.writeBoolean(secondTenant);
        if (secondTenant) {
            writer.writeUTF(SECOND_TENANT);
            writer.writeUTF(SECOND_USER);
            writer.writeUTF(PEER_WRITER);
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
        try (var server = authority) {
            ldap.stop();
        }
    }
}
