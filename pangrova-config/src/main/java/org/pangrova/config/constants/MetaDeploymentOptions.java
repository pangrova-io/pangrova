package org.pangrova.config.constants;

import org.pangrova.config.ConfigOption;
import org.pangrova.config.ConfigOptions;

/** One explicit operator-selected Java Meta connection/route shared by service roles. */
public final class MetaDeploymentOptions {
    private MetaDeploymentOptions() {}

    public static final ConfigOption<String> HOST = required("meta.client.host", "Selected Meta network address");
    public static final ConfigOption<String> TLS_SERVER_NAME = required("meta.client.tls-server-name",
            "Explicit Meta TLS authority for certificate verification and server name indication");
    public static final ConfigOption<Integer> PORT = ConfigOptions.key("meta.client.port").intType()
            .withDescription("Selected Meta TLS port").build();
    public static final ConfigOption<String> CLUSTER = required("meta.client.cluster-incarnation",
            "Exact opaque cluster incarnation in lowercase even-length hexadecimal");
    public static final ConfigOption<String> GROUP = required("meta.client.group-id",
            "Exact selected physical group in lowercase even-length hexadecimal");
    public static final ConfigOption<String> SCOPE = required("meta.client.scope-id",
            "Exact selected stable scope in lowercase even-length hexadecimal");
    public static final ConfigOption<String> OWNER_EPOCH = required("meta.client.owner-epoch",
            "Exact nonzero unsigned owner epoch in canonical decimal");
    public static final ConfigOption<String> DIRECTORY_REVISION = required("meta.client.directory-revision",
            "Exact nonzero unsigned directory revision in canonical decimal");
    public static final ConfigOption<String> AUTHORITY_EPOCH = required("meta.client.authority-epoch",
            "Exact nonzero unsigned scope authority epoch in canonical decimal");
    public static final ConfigOption<String> ROOT_CA = required("meta.client.root-ca", "Original operator PEM CA");
    public static final ConfigOption<String> CERTIFICATE_CHAIN = required("meta.client.certificate-chain",
            "Original enrolled service PEM leaf and certificate chain");
    public static final ConfigOption<String> PRIVATE_KEY = required("meta.client.private-key",
            "Original enrolled service PEM private key file");
    public static final ConfigOption<String> COORDINATOR_ENROLLMENT_READY_DIRECTORY = required(
            "meta.client.coordinator.enrollment-ready-directory",
            "Protected Coordinator enrollment synchronization directory");
    public static final ConfigOption<String> WORKER_CERTIFICATE_CHAIN = required(
            "meta.client.worker.certificate-chain", "Enrolled Worker PEM leaf and certificate chain");
    public static final ConfigOption<String> WORKER_PRIVATE_KEY = required(
            "meta.client.worker.private-key", "Enrolled Worker PEM private key file");
    public static final ConfigOption<String> WORKER_ENROLLMENT_READY_DIRECTORY = required(
            "meta.client.worker.enrollment-ready-directory", "Protected Worker enrollment synchronization directory");
    public static final ConfigOption<String> PEER_CERTIFICATE_SHA256 = required("meta.client.peer-certificate-sha256",
            "Exact operator-selected Meta endpoint leaf SHA-256 in lowercase hexadecimal");
    public static final ConfigOption<String> AUTHENTICATION_ISSUER_CERTIFICATE_CHAIN = required(
            "meta.client.authentication-issuer.certificate-chain",
            "Enrolled AuthenticationIssuer PEM leaf and certificate chain for SourceAuthority SQL session admission");
    public static final ConfigOption<String> AUTHENTICATION_ISSUER_PRIVATE_KEY = required(
            "meta.client.authentication-issuer.private-key",
            "Enrolled AuthenticationIssuer PEM private key for SourceAuthority SQL session admission");
    public static final ConfigOption<String> QUERY_JOURNAL_PROVIDER_CERTIFICATE_CHAIN = required(
            "meta.client.query-journal-provider.certificate-chain",
            "Enrolled QueryJournalProvider PEM leaf and certificate chain for accepted query assignments");
    public static final ConfigOption<String> QUERY_JOURNAL_PROVIDER_PRIVATE_KEY = required(
            "meta.client.query-journal-provider.private-key",
            "Enrolled QueryJournalProvider PEM private key for accepted query assignments");
    public static final ConfigOption<String> TASK_WINDOW_CERTIFICATE_CHAIN = required(
            "meta.client.task-window.certificate-chain",
            "Enrolled TaskWindow PEM leaf and certificate chain for task window admission");
    public static final ConfigOption<String> TASK_WINDOW_PRIVATE_KEY = required(
            "meta.client.task-window.private-key",
            "Enrolled TaskWindow PEM private key for task window admission");

    public static final ConfigOption<String> SEMANTIC_DEFINITION_PROVIDER_CERTIFICATE_CHAIN = required(
            "meta.client.semantic-definition-provider.certificate-chain",
            "Enrolled SemanticDefinitionProvider PEM leaf and certificate chain for immutable definitions");
    public static final ConfigOption<String> SEMANTIC_DEFINITION_PROVIDER_PRIVATE_KEY = required(
            "meta.client.semantic-definition-provider.private-key",
            "Enrolled SemanticDefinitionProvider PEM private key for immutable definitions");
    public static final ConfigOption<String> QUALITY_RESULT_PROVIDER_CERTIFICATE_CHAIN = required(
            "meta.client.quality-result-provider.certificate-chain",
            "Enrolled QualityResultProvider PEM leaf and certificate chain for immutable quality measurements");
    public static final ConfigOption<String> QUALITY_RESULT_PROVIDER_PRIVATE_KEY = required(
            "meta.client.quality-result-provider.private-key",
            "Enrolled QualityResultProvider PEM private key for immutable quality measurements");
    public static final ConfigOption<String> CATALOG_CONFIG_PROVIDER_CERTIFICATE_CHAIN = required(
            "meta.client.catalog-config-provider.certificate-chain",
            "Enrolled CatalogConfigProvider PEM leaf and certificate chain for catalog configuration writes");
    public static final ConfigOption<String> CATALOG_CONFIG_PROVIDER_PRIVATE_KEY = required(
            "meta.client.catalog-config-provider.private-key",
            "Enrolled CatalogConfigProvider PEM private key for catalog configuration writes");

    private static ConfigOption<String> required(String key, String description) {
        return ConfigOptions.key(key).stringType().withDescription(description).build();
    }
}
