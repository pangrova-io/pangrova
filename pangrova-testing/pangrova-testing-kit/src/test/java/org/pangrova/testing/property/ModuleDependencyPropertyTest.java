package org.pangrova.testing.property;

import org.junit.jupiter.api.Test;
import org.pangrova.testing.testkit.architecture.JavaSourceReferences;
import org.pangrova.testing.testkit.TestProjectPaths;
import org.w3c.dom.Document;
import org.w3c.dom.Element;
import org.yaml.snakeyaml.Yaml;

import javax.xml.parsers.DocumentBuilderFactory;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.ArrayDeque;
import java.util.Collection;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.regex.Pattern;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Verifies the artifact/package/dependency model declared in
 * {@code .pangrova/modules.yaml} against the actual reactor.
 *
 * <p>Facts are recomputed from POMs and sources on every run; the committed
 * {@code .pangrova/module-baseline.yaml} must stay identical to them, so an
 * unreviewed structural change fails instead of silently expanding the
 * architecture. Each production artifact edge and imported package must be explicitly allowed.</p>
 */
class ModuleDependencyPropertyTest {

    private static final Path ROOT = TestProjectPaths.findProjectRoot();
    private static final Pattern MODULE_NAME_PATTERN =
            Pattern.compile("[A-Za-z_$][A-Za-z0-9_$]*(\\.[A-Za-z_$][A-Za-z0-9_$]*)*");

    private static final Model MODEL = Model.load(ROOT);

    @Test
    void canonicalCatalogWireContractsAreConsumedByTheMetaClient() {
        String client = "pangrova-metastore-client";
        assertThat(MODEL.pomDependencies(client)).containsEntry("pangrova-protocol", "compile");
        var protocols = MODEL.importedTypes(client, "main").stream()
                .filter(name -> isUnder(name, "org.pangrova.protocol")).toList();
        assertThat(protocols).anyMatch(name -> isUnder(name, "org.pangrova.protocol.catalog"))
                .anyMatch(name -> isUnder(name, "org.pangrova.protocol.meta.v1"));
        assertThat(protocols).allMatch(name -> List.of("catalog", "execution.identity", "meta.v1", "rest.task",
                "rest.worker", "shuffle.codec", "source", "task", "v2").stream()
                .anyMatch(scope -> isUnder(name, "org.pangrova.protocol." + scope)));
    }

    @Test
    void retiredMetastoreModulesCannotReturnThroughAnotherRoleOrTestScope() {
        var retired = Pattern.compile("pangrova-metastore-(?:.*-postgresql|jdbc-.*|migrations)");
        assertThat(MODEL.policies().keySet()).noneMatch(name -> retired.matcher(name).matches());
        for (var artifact : MODEL.policies().keySet()) {
            assertThat(MODEL.pomDependencies(artifact).keySet()).as("%s direct dependency", artifact)
                    .noneMatch(name -> retired.matcher(name).matches());
            for (String kind : List.of("main", "test")) {
                assertThat(MODEL.importedTypes(artifact, kind)).as("%s %s", artifact, kind)
                        .noneMatch(name -> isUnder(name, "org.pangrova.persistence.jdbc")
                                || name.startsWith("org.pangrova.persistence.") && name.contains(".postgresql."));
            }
        }
    }

    @Test
    void coordinatorProductionClosureExcludesWorkerRuntime() {
        Set<String> forbidden = Set.of("pangrova-worker", "pangrova-server-worker", "pangrova-bundle");
        for (String root : List.of("pangrova-coordination-control", "pangrova-server-coordinator")) {
            assertProductionClosureExcludes(root, forbidden);
        }
    }

    @Test
    void coordinatorCoreDoesNotCarryProcessConfigurationAtRuntime() {
        String control = "pangrova-coordination-control";
        String config = "pangrova-config";
        assertThat(MODEL.pomDependencies(control)).containsEntry(config, "test");
        assertThat(MODEL.imports(control).get("main")).doesNotContain(config);
        assertThat(MODEL.policies().get(control).forbiddenImports()).contains(config);
        assertProductionClosureExcludes(control, Set.of(config));
        assertThat(MODEL.pomDependencies("pangrova-server-coordinator")).containsEntry(config, "compile");
    }

    @Test
    void typedConfigurationHasNoInternalModuleDependencies() {
        String config = "pangrova-config";
        assertThat(MODEL.pomDependencies(config)).isEmpty();
        assertThat(MODEL.imports(config).get("main")).isEmpty();
        assertThat(MODEL.imports(config).get("test")).isEmpty();
    }

    @Test
    void providerNeutralQueryTracingDoesNotRequireObservabilitySdkAtRuntime() {
        String sdk = "pangrova-observability-sdk";
        assertThat(MODEL.pomDependencies("pangrova-coordination-control")).containsEntry(sdk, "test");
        assertProductionClosureExcludes("pangrova-coordination-control", Set.of(sdk));
        assertProductionClosureExcludes("pangrova-observability-instrumentation", Set.of(sdk));
    }

    @Test
    void shuffleProvidersAndServiceProductionClosuresExcludeEngineCoreAndProcessAssembly() {
        Set<String> forbidden = Set.of("pangrova-shuffle-exchange", "pangrova-worker",
                "pangrova-coordination-control", "pangrova-server-coordinator", "pangrova-testing-kit",
                "pangrova-planner");
        for (String root : List.of("pangrova-shuffle-api", "pangrova-shuffle-local",
                "pangrova-shuffle-pangrova", "pangrova-shuffle-service")) {
            assertProductionClosureExcludes(root, forbidden);
        }
    }

    @Test
    void domainProductionClosuresExcludePersistenceBackends() {
        var backends = new TreeSet<String>();
        for (Policy policy : MODEL.policies().values()) {
            String artifact = policy.artifactId();
            if (artifact.startsWith("pangrova-metastore-") && !policy.resourceOnly() && !artifact.endsWith("-api")) {
                backends.add(artifact);
            }
        }
        for (Policy domain : MODEL.policies().values()) {
            if (domain.testSurface() || backends.contains(domain.artifactId())
                    || domain.path().startsWith("pangrova-server/") || domain.artifactId().equals("pangrova-standalone")) {
                continue;
            }
            assertProductionClosureExcludes(domain.artifactId(), backends);
        }
    }

    @Test
    void stageImportSelectionUsesWorkflowApiWithoutCouplingFilePersistence() {
        assertThat(MODEL.pomDependencies("pangrova-metastore-file-api"))
                .doesNotContainKeys("pangrova-table", "pangrova-metastore-workflow-api",
                        "pangrova-metastore-workflow-postgresql");
        Set<String> crossDomain = Set.of("pangrova-table", "pangrova-metastore-workflow-api",
                "pangrova-metastore-workflow-postgresql");
        assertProductionClosureExcludes("pangrova-metastore-file-api", crossDomain);
        assertThat(MODEL.pomDependencies("pangrova-metastore-workflow-api"))
                .containsEntry("pangrova-file", "compile")
                .containsEntry("pangrova-metastore-file-api", "compile")
                .containsEntry("pangrova-table", "compile");
        assertThat(MODEL.pomDependencies("pangrova-coordination-control"))
                .containsEntry("pangrova-metastore-workflow-api", "compile")
                .doesNotContainKey("pangrova-metastore-workflow-postgresql");
        assertThat(MODEL.imports("pangrova-coordination-control").get("main"))
                .doesNotContain("pangrova-metastore-workflow-postgresql");
    }

    @Test
    void metadataCatalogProductionClosureExcludesGenerationAndIndexingFixtureDependencies() {
        String catalog = "pangrova-metadata-catalog";
        Set<String> fixtureDependencies = Set.of("pangrova-security-codec", "pangrova-generation-api",
                "pangrova-metastore-query-api", "pangrova-generation-codec",
                "pangrova-metastore-generation-api", "pangrova-generation-workflow");
        for (String fixture : fixtureDependencies) {
            assertThat(MODEL.pomDependencies(catalog)).containsEntry(fixture, "test");
        }
        assertThat(MODEL.pomDependencies(catalog)).doesNotContainKey("pangrova-indexing-api")
                .doesNotContainKeys("pangrova-metastore-migrations", "pangrova-metastore-jdbc-api",
                        "pangrova-metastore-jdbc-support");
        // Query persistence remains reachable through Governance Runtime; it is not a direct catalog contract.
        assertProductionClosureExcludes(catalog, Set.of("pangrova-function-api", "pangrova-generation-api",
                "pangrova-generation-codec", "pangrova-generation-workflow", "pangrova-indexing-api",
                "pangrova-metastore-generation-api", "pangrova-metastore-jdbc-api", "pangrova-metastore-jdbc-support",
                "pangrova-protocol", "pangrova-security-codec", "pangrova-shuffle-api"));
    }

    @Test
    void executionContextProductionClosureExcludesGenerationAndQueryPersistencePorts() {
        assertProductionClosureExcludes("pangrova-execution-context",
                Set.of("pangrova-metastore-generation-api", "pangrova-metastore-query-api"));
    }

    @Test
    void connectorProductionClosuresNeverIncludeMetastore() {
        var metastoreArtifacts = new TreeSet<String>();
        for (Policy artifact : MODEL.policies().values()) {
            if (artifact.path().startsWith("pangrova-metastore/")) {
                metastoreArtifacts.add(artifact.artifactId());
            }
        }
        assertThat(metastoreArtifacts).contains("pangrova-metastore-query-api", "pangrova-metastore-client");
        for (String connector : List.of("pangrova-connector-api", "pangrova-connector-runtime",
                "pangrova-connector-iceberg", "pangrova-connector-paimon", "pangrova-connector-lance")) {
            assertProductionClosureExcludes(connector, metastoreArtifacts);
        }
    }

    @Test
    void coreDomainsDoNotChooseInMemoryMetastoreBackends() {
        Set<String> providers = Set.of("pangrova-metastore-coordination-memory", "pangrova-metastore-query-memory",
                "pangrova-metastore-security-memory", "pangrova-metastore-streaming-memory",
                "pangrova-metastore-table-memory");
        assertThat(MODEL.policies().keySet()).as("Forbidden backends must be real reactor artifacts")
                .containsAll(providers);
        for (String core : List.of("pangrova-query", "pangrova-table", "pangrova-indexing-api", "pangrova-file",
                "pangrova-security-api", "pangrova-security-access")) {
            assertProductionClosureExcludes(core, providers);
        }
    }

    @Test
    void queryProductionClosureExcludesBackendsAndProcessAssembly() {
        Set<String> forbidden = Set.of("pangrova-metastore-generation-postgresql",
                "pangrova-metastore-table-postgresql", "pangrova-metastore-table-memory",
                "pangrova-metastore-file-postgresql",
                "pangrova-coordination-control", "pangrova-server-coordinator", "pangrova-worker", "pangrova-planner");
        for (String root : List.of("pangrova-query")) {
            assertProductionClosureExcludes(root, forbidden);
        }
    }

    @Test
    void tableProductionClosureExcludesBackendsAndProcessAssembly() {
        Set<String> forbidden = Set.of("pangrova-metastore-generation-postgresql",
                "pangrova-metastore-table-postgresql", "pangrova-metastore-table-memory",
                "pangrova-metastore-file-postgresql",
                "pangrova-metastore-security-postgresql", "pangrova-metastore-security-memory",
                "pangrova-testing-kit", "pangrova-coordination-control", "pangrova-server-coordinator",
                "pangrova-worker", "pangrova-metadata-catalog",
                "pangrova-planner");
        for (String root : List.of("pangrova-table")) {
            assertProductionClosureExcludes(root, forbidden);
        }
    }

    @Test
    void tableAndStreamingProductionClosuresKeepMaintenanceOwnershipSeparate() {
        assertProductionClosureExcludes("pangrova-table",
                Set.of("pangrova-streaming-api", "pangrova-streaming-pipeline", "pangrova-server-worker"));
        assertProductionClosureExcludes("pangrova-streaming-pipeline", Set.of("pangrova-table"));
    }

    @Test
    void indexingApiProductionClosureExcludesImplementations() {
        // Direct test scope would shadow the Connector API's typed production contract.
        assertThat(MODEL.pomDependencies("pangrova-indexing-api"))
                .containsEntry("pangrova-types", "compile")
                .containsEntry("pangrova-batch", "compile");
        assertThat(MODEL.pomDependencies("pangrova-indexing-lifecycle"))
                .containsEntry("pangrova-types", "compile");
        Set<String> forbidden = Set.of("pangrova-metastore-generation-postgresql",
                "pangrova-metastore-table-postgresql", "pangrova-metastore-table-memory",
                "pangrova-metastore-file-postgresql",
                "pangrova-coordination-control", "pangrova-server-coordinator", "pangrova-worker", "pangrova-planner", "pangrova-indexing-lifecycle", "pangrova-indexing-codec",
                "pangrova-metadata-catalog", "pangrova-protocol", "pangrova-metastore-generation-api");
        for (String root : List.of("pangrova-indexing-api")) {
            assertProductionClosureExcludes(root, forbidden);
        }
    }

    @Test
    void indexingImplementationBoundariesExcludeReverseDependencies() {
        Map<String, Set<String>> boundaries = Map.of(
                "pangrova-indexing-lifecycle", Set.of("pangrova-indexing-strategies-builtin", "pangrova-planner",
                        "pangrova-generation-workflow", "pangrova-metastore-generation-api",
                        "pangrova-query", "pangrova-metastore-query-api"),
                "pangrova-planner", Set.of("pangrova-indexing-lifecycle", "pangrova-indexing-strategies-builtin"),
                "pangrova-indexing-codec", Set.of("pangrova-indexing-lifecycle", "pangrova-indexing-strategies-builtin"),
                "pangrova-indexing-strategies-builtin", Set.of("pangrova-indexing-lifecycle",
                        "pangrova-planner", "pangrova-coordination-control", "pangrova-worker"));
        for (String root : boundaries.keySet()) {
            Set<String> forbidden = boundaries.get(root);
            assertProductionClosureExcludes(root, forbidden);
        }
    }

    @Test
    void centralSpiArtifactAndNamespaceAreRetired() {
        assertThat(MODEL.policies()).doesNotContainKey("pangrova-spi");
        assertThat(ROOT.resolve("pangrova-spi")).doesNotExist();
        for (Policy policy : MODEL.policies().values()) {
            assertThat(scanPomDependencies(ROOT.resolve(policy.path()).resolve("pom.xml")))
                    .as("%s must not restore the retired central SPI", policy.path())
                    .doesNotContainKey("pangrova-spi");
        }
    }

    @Test
    void filePersistenceBackendIsSelectedOnlyByAssembly() {
        for (String root : List.of("pangrova-metastore-file-api", "pangrova-file",
                "pangrova-coordination-control", "pangrova-worker")) {
            Set<String> forbidden = root.equals("pangrova-worker")
                    ? Set.of("pangrova-metastore-file-api", "pangrova-metastore-file-postgresql")
                    : Set.of("pangrova-metastore-file-postgresql");
            assertProductionClosureExcludes(root, forbidden);
        }
    }

    @Test
    void fileProductionClosureExcludesBackendsAndProcessAssembly() {
        Set<String> forbidden = Set.of("pangrova-metastore-generation-postgresql",
                "pangrova-metastore-table-postgresql", "pangrova-metastore-table-memory",
                "pangrova-metastore-file-postgresql",
                "pangrova-metastore-security-postgresql", "pangrova-metastore-security-memory",
                "pangrova-testing-kit", "pangrova-coordination-control", "pangrova-server-coordinator",
                "pangrova-worker", "pangrova-metadata-catalog",
                "pangrova-planner");
        for (String root : List.of("pangrova-file")) {
            assertProductionClosureExcludes(root, forbidden);
        }
    }

    @Test
    void securityProductionClosureExcludesBackendsAndTestFixtures() {
        Set<String> forbidden = Set.of("pangrova-metastore-generation-postgresql",
                "pangrova-metastore-table-postgresql", "pangrova-metastore-table-memory",
                "pangrova-metastore-file-postgresql",
                "pangrova-metastore-security-postgresql", "pangrova-metastore-security-memory",
                "pangrova-testing-kit", "pangrova-coordination-control", "pangrova-server-coordinator",
                "pangrova-worker");
        for (String root : List.of("pangrova-security-api", "pangrova-security-access")) {
            assertProductionClosureExcludes(root, forbidden);
        }
    }

    @Test
    void streamingRolesKeepActualProductionBoundaries() {
        Set<String> ordinaryForbidden = Set.of("pangrova-coordination-control", "pangrova-server-coordinator",
                "pangrova-worker", "pangrova-server-worker", "pangrova-bundle");
        for (String artifact : List.of("pangrova-streaming-api", "pangrova-streaming-pipeline",
                "pangrova-streaming-source-kafka", "pangrova-streaming-formats-builtin")) {
            assertStreamingBoundary(artifact, ordinaryForbidden);
        }

        String workerRole = "pangrova-server-worker";
        String coordinatorRole = "pangrova-server-coordinator";
        assertStreamingBoundary(workerRole, Set.of("pangrova-coordination-control",
                coordinatorRole, "pangrova-planner", "pangrova-metadata-catalog"));
        assertThat(MODEL.mainPackages(workerRole)).contains("org.pangrova.streaming.worker");
        assertThat(MODEL.pomDependencies(coordinatorRole)).doesNotContainKey(workerRole);
        assertThat(MODEL.importedTypes(coordinatorRole, "test")).noneMatch(type ->
                isUnder(type, "org.pangrova.streaming.worker"));
        assertThat(MODEL.pomDependencies("pangrova-testing-integration-tests"))
                .containsEntry(workerRole, "test");
    }

    private static void assertStreamingBoundary(String artifact, Set<String> forbidden) {
        assertThat(MODEL.mainPackages(artifact)).as("Actual production packages for %s", artifact).isNotEmpty();
        assertThat(MODEL.imports(artifact).get("main"))
                .as("Actual production source references for %s", artifact)
                .isNotEmpty().doesNotContainAnyElementsOf(forbidden);
        assertProductionClosureExcludes(artifact, forbidden);
    }

    @Test
    void defaultSchedulerProviderRemainsOnTheCoordinatorRoleOnly() {
        String policy = "pangrova-scheduler-policy";
        assertThat(MODEL.providers(policy))
                .containsEntry("org.pangrova.scheduler.api.placement.WorkerSelectionStrategyFactory",
                        List.of("org.pangrova.scheduler.strategies.placement.LoadBalancedStrategyFactory"));
        assertThat(MODEL.pomDependencies("pangrova-server-coordinator")).containsEntry(policy, "compile");
        for (String isolated : List.of("pangrova-worker", "pangrova-server-worker",
                "pangrova-client-http", "pangrova-client-jdbc", "pangrova-connector-runtime")) {
            assertProductionClosureExcludes(isolated, Set.of(policy));
        }
    }

    @Test
    void formatProvidersExcludeConnectorPluginRuntime() {
        Set<String> forbidden = Set.of("pangrova-connector-runtime");
        for (String format : List.of("pangrova-connector-iceberg", "pangrova-connector-paimon",
                "pangrova-connector-lance")) {
            assertThat(MODEL.imports(format).get("main")).doesNotContainAnyElementsOf(forbidden);
            assertProductionClosureExcludes(format, forbidden);
        }
    }

    @Test
    void operationalPoliciesAreAssembledByServerNotCoordinationCore() {
        String core = "pangrova-coordination-control";
        String server = "pangrova-server-coordinator";
        assertThat(MODEL.imports(core).get("main")).doesNotContain(server);
        assertProductionClosureExcludes(core, Set.of(server));
        assertThat(MODEL.mainPackages(server)).contains("org.pangrova.server.coordinator.recovery");
    }

    @Test
    void domainStorePortsStayPrivateToTheirExistingProductionOwners() {
        assertMainPortConsumers("org.pangrova.persistence.materialization.api",
                Set.of("pangrova-materialization-api", "pangrova-materialization-lifecycle",
                        "pangrova-coordination-control",
                        "pangrova-server-coordinator"));
        assertMainPortConsumers("org.pangrova.persistence.catalog.api",
                Set.of("pangrova-metadata-api", "pangrova-metadata-catalog", "pangrova-coordination-control",
                        "pangrova-metastore-workflow-api", "pangrova-server-coordinator",
                        "pangrova-testing-kit"));
        assertProductionClosureExcludes("pangrova-materialization-api",
                Set.of("pangrova-metastore-materialization-postgresql", "pangrova-materialization-lifecycle"));
        assertProductionClosureExcludes("pangrova-metadata-api",
                Set.of("pangrova-metastore-catalog-postgresql", "pangrova-metadata-catalog"));
    }

    private static void assertMainPortConsumers(String packagePrefix, Set<String> allowed) {
        for (String artifact : MODEL.policies().keySet()) {
            if (MODEL.importedTypes(artifact, "main").stream().anyMatch(type -> isUnder(type, packagePrefix))) {
                assertThat(allowed).as("%s must not access the internal ports %s", artifact, packagePrefix)
                        .contains(artifact);
            }
        }
    }

    @Test
    void workerProductionClosureExcludesCoordinatorPlannerAndOperationalPolicies() {
        Set<String> forbidden = Set.of("pangrova-server-coordinator", "pangrova-coordination-control",
                "pangrova-planner");
        assertProductionClosureExcludes("pangrova-worker", forbidden);
        assertProductionClosureExcludes("pangrova-server-worker", forbidden);
    }

    @Test
    void aiConfigurationAndWorkerRolesExcludeAiControlState() {
        assertThat(MODEL.pomDependencies("pangrova-ai-config").entrySet().stream()
                .filter(dependency -> !dependency.getValue().equals("test"))
                .map(Map.Entry::getKey).toList())
                .containsExactlyInAnyOrder("pangrova-ai-api", "pangrova-common");
        assertProductionClosureExcludes("pangrova-ai-config", Set.of("pangrova-ai-control",
                "pangrova-metastore-ai-postgresql", "pangrova-protocol", "pangrova-ai-worker",
                "pangrova-worker", "pangrova-ai-http", "pangrova-ai-openai", "pangrova-ai-qwen"));

        Set<String> stateArtifacts = Set.of("pangrova-ai-control", "pangrova-metastore-ai-postgresql");
        for (String role : List.of("pangrova-worker", "pangrova-ai-worker", "pangrova-server-worker")) {
            assertProductionClosureExcludes(role, stateArtifacts);
        }
    }

    @Test
    void formatProvidersAreInstalledByServerRolesNotEngineCores() {
        Set<String> providers = Set.of("pangrova-connector-iceberg", "pangrova-connector-paimon",
                "pangrova-connector-lance");
        for (String core : List.of("pangrova-coordination-control", "pangrova-worker")) {
            assertThat(MODEL.pomDependencies(core)).containsEntry("pangrova-connector-lance", "test");
            assertThat(MODEL.imports(core).get("main")).doesNotContainAnyElementsOf(providers);
            assertProductionClosureExcludes(core, providers);
        }
        for (String role : List.of("pangrova-server-worker", "pangrova-server-coordinator")) {
            for (String provider : providers) {
                assertThat(MODEL.pomDependencies(role)).containsEntry(provider, "runtime");
            }
            assertThat(MODEL.imports(role).get("main")).doesNotContainAnyElementsOf(providers);
            assertDeclaredClosureExcludes(role, providers, Set.of("compile", "provided"));
        }
        assertDeclaredClosureExcludes("pangrova-standalone", providers, Set.of("compile", "provided"));
    }

    @Test
    void cdcProvidersRemainRuntimePluginsOfServerRoles() {
        Set<String> providers = Set.of("pangrova-streaming-source-kafka", "pangrova-streaming-formats-builtin");
        for (String role : List.of("pangrova-server-worker", "pangrova-server-coordinator")) {
            assertThat(MODEL.pomDependencies(role))
                    .containsEntry("pangrova-streaming-api", "compile")
                    .containsEntry("pangrova-streaming-source-kafka", "runtime")
                    .containsEntry("pangrova-streaming-formats-builtin", "runtime");
            assertThat(MODEL.imports(role).get("main")).doesNotContainAnyElementsOf(providers);
            assertDeclaredClosureExcludes(role, providers, Set.of("compile", "provided"));
        }
        assertDeclaredClosureExcludes("pangrova-standalone", providers, Set.of("compile", "provided"));
    }

    @Test
    void workerFilesystemProvidersRemainRuntimePlugins() {
        Set<String> providers = Set.of("pangrova-filesystem-s3", "pangrova-filesystem-oss",
                "pangrova-filesystem-local");
        for (String role : List.of("pangrova-worker", "pangrova-server-worker")) {
            assertThat(MODEL.pomDependencies(role))
                    .containsEntry("pangrova-filesystem-api", "compile")
                    .containsEntry("pangrova-filesystem-s3", "runtime")
                    .containsEntry("pangrova-filesystem-oss", "runtime");
            assertThat(MODEL.imports(role).get("main")).doesNotContainAnyElementsOf(providers);
            assertDeclaredClosureExcludes(role, providers, Set.of("compile", "provided"));
        }
        assertDeclaredClosureExcludes("pangrova-ai-worker", providers, Set.of("compile", "provided"));

        Element workerPom = parseXml(ROOT.resolve("pangrova-worker/pom.xml")).getDocumentElement();
        for (Element dependencies : childElements(workerPom, "dependencies")) {
            for (Element dependency : childElements(dependencies, "dependency")) {
                if (!"test".equals(childText(dependency, "scope"))) {
                    assertThat(childText(dependency, "groupId"))
                            .as("Filesystem provider SDKs belong in the installed provider artifact")
                            .isNotIn("software.amazon.awssdk", "com.aliyun", "com.aliyun.oss");
                }
            }
        }
    }

    private static void assertProductionClosureExcludes(String root, Set<String> forbidden) {
        assertDeclaredClosureExcludes(root, forbidden, Set.of("compile", "runtime"));
    }

    private static void assertDeclaredClosureExcludes(String root, Set<String> forbidden, Set<String> includedScopes) {
        var pending = new ArrayDeque<List<String>>();
        var visited = new HashSet<String>();
        pending.add(List.of(root));
        while (!pending.isEmpty()) {
            List<String> path = pending.removeFirst();
            String artifact = path.get(path.size() - 1);
            if (!visited.add(artifact)) {
                continue;
            }
            assertThat(forbidden).as("Dependency path %s for scopes %s", path, includedScopes)
                    .doesNotContain(artifact);
            Policy policy = MODEL.policies().get(artifact);
            assertThat(policy).as("Production artifact %s has an owner", artifact).isNotNull();
            MODEL.pomDependencies(artifact).forEach((target, scope) -> {
                if (includedScopes.contains(scope)) {
                    var next = new ArrayList<>(path);
                    next.add(target);
                    pending.addLast(next);
                }
            });
        }
    }

    @Test
    void canonicalProtocolOwnsContractsWithoutTransportImplementations() {
        String protocol = "pangrova-protocol";
        Set<String> transports = Set.of("pangrova-transport-http", "pangrova-transport-flight",
                "pangrova-transport-client");
        var policy = MODEL.policies().get(protocol);
        assertThat(policy.allowedImports()).doesNotContainAnyElementsOf(transports);
        assertThat(policy.forbiddenImports()).containsAll(transports);
        assertThat(MODEL.pomDependencies(protocol).keySet()).doesNotContainAnyElementsOf(transports);
        for (String scope : List.of("main", "test")) {
            assertThat(MODEL.imports(protocol).get(scope)).doesNotContainAnyElementsOf(transports);
        }
        assertProductionClosureExcludes(protocol, transports);
    }

    @Test
    void clientTransportAndHttpSdkKeepTheirDirectOwnerBoundaries() {
        Map<String, String> boundaries = Map.of("pangrova-transport-client", "pangrova-transport-http",
                "pangrova-client-http", "pangrova-protocol");
        boundaries.forEach((source, target) -> {
            var policy = MODEL.policies().get(source);
            assertThat(policy.allowedImports()).doesNotContain(target);
            assertThat(policy.forbiddenImports()).contains(target);
            assertThat(MODEL.pomDependencies(source)).doesNotContainKey(target);
            for (String scope : List.of("main", "test")) {
                assertThat(MODEL.imports(source).get(scope)).doesNotContain(target);
            }
        });
        // Result decoding still needs the canonical Protocol contracts through Transport Client.
        assertThat(MODEL.pomDependencies("pangrova-transport-client"))
                .containsEntry("pangrova-protocol", "compile");
    }

    @Test
    void transportClientDoesNotDirectlyDependOnEnginePagesOrTypes() {
        String transport = "pangrova-transport-client";
        Set<String> engineArtifacts = Set.of("pangrova-batch", "pangrova-types");
        assertThat(MODEL.pomDependencies(transport).keySet()).doesNotContainAnyElementsOf(engineArtifacts);
        for (String scope : List.of("main", "test")) {
            assertThat(MODEL.imports(transport).get(scope)).doesNotContainAnyElementsOf(engineArtifacts);
        }
    }

    @Test
    void reactorIsFullyDeclared() {
        assertThat(MODEL.discoveredPoms())
                .as("every pom.xml must be declared in modules.yaml or module-baseline.yaml; "
                        + "an undeclared module can escape every architecture rule")
                .isEqualTo(MODEL.declaredPoms());

        MODEL.declaredPoms().forEach((artifactId, path) -> {
            assertThat(artifactId).as("name the implementation's responsibility").doesNotEndWith("-core");
            Path pom = ROOT.resolve(path).resolve("pom.xml");
            assertThat(pom).as("declared pom for %s", artifactId).exists();
            assertThat(pomArtifactId(pom)).as("artifactId in %s", path).isEqualTo(artifactId);
        });

        Set<String> moduleNames = new HashSet<>();
        for (Policy policy : MODEL.policies().values()) {
            assertThat(policy.moduleName())
                    .as("Automatic-Module-Name for %s", policy.artifactId())
                    .matches(MODULE_NAME_PATTERN);
            assertThat(moduleNames.add(policy.moduleName()))
                    .as("duplicate Automatic-Module-Name %s", policy.moduleName())
                    .isTrue();
            assertThat(pomModuleName(ROOT.resolve(policy.path()).resolve("pom.xml")))
                    .as("%s must declare <module.name>%s</module.name> so the jar manifest "
                            + "carries the Automatic-Module-Name declared in modules.yaml",
                            policy.artifactId(), policy.moduleName())
                    .isEqualTo(policy.moduleName());
        }
    }

    @Test
    void packageOwnershipIsUnambiguous() {
        Map<String, List<String>> rootOwners = new TreeMap<>();
        for (Policy policy : MODEL.policies().values()) {
            if (policy.resourceOnly()) {
                assertThat(policy.packageRoots()).as("resource artifacts cannot own Java packages").isEmpty();
                assertThat(policy.testPackageRoots()).isEmpty();
                assertThat(policy.exports()).isEmpty();
                assertThat(policy.providers()).isEmpty();
                assertThat(ResourceOnlyModuleLayout.violations(ROOT.resolve(policy.path()), policy.resourceRoots()))
                        .as("%s resource-only layout", policy.artifactId()).isEmpty();
            } else {
                assertThat(policy.resourceRoots()).as("resource roots require resourceOnly declaration").isEmpty();
                assertThat(policy.packageRoots())
                        .as("%s must declare at least one package root", policy.artifactId()).isNotEmpty();
            }
            assertThat(policy.exports())
                    .as("%s exports must be declared package roots", policy.artifactId())
                    .allMatch(policy.packageRoots()::contains);
            if (!policy.forbiddenImports().isEmpty()) {
                assertThat(policy.allowedImports())
                        .as("%s allowedImports and forbiddenImports overlap", policy.artifactId())
                        .doesNotContainAnyElementsOf(policy.forbiddenImports());
            }
            assertThat(MODEL.facts().keySet())
                    .as("%s imports an undeclared artifact", policy.artifactId())
                    .containsAll(policy.allowedImports())
                    .containsAll(policy.forbiddenImports());

            for (Map.Entry<String, List<String>> friend : policy.friendExports().entrySet()) {
                assertThat(policy.allowedImports())
                        .as("%s friend export %s must also be an allowed import",
                                policy.artifactId(), friend.getKey())
                        .contains(friend.getKey());
            }
            for (String root : concat(policy.packageRoots(), policy.testPackageRoots())) {
                rootOwners.computeIfAbsent(root, ignored -> new ArrayList<>()).add(policy.artifactId());
            }
        }
        rootOwners.forEach((root, owners) -> assertThat(owners)
                .as("package root %s is declared by more than one artifact", root)
                .hasSize(1));

        Map<String, List<String>> splitPackages = new TreeMap<>();
        for (Policy policy : MODEL.policies().values()) {
            Set<String> declaredPackages = new HashSet<>(MODEL.mainPackages(policy.artifactId()));
            declaredPackages.addAll(MODEL.testPackages(policy.artifactId()));
            if (policy.resourceOnly()) {
                assertThat(declaredPackages).as("resource-only artifacts must not contain Java source").isEmpty();
            } else {
                assertThat(declaredPackages)
                        .as("%s declares no packages at all", policy.artifactId()).isNotEmpty();
            }
            assertThat(policy.packageRoots())
                    .as("%s packageRoots are not backed by sources", policy.artifactId())
                    .allMatch(root -> declaredPackages.stream().anyMatch(packageName -> isUnder(packageName, root)));

            for (String packageName : MODEL.mainPackages(policy.artifactId())) {
                assertThat(List.of(packageName.split("\\.")))
                        .as("capability packages in %s", packageName)
                        .doesNotContain("core", "adapter", "bridge", "nativebridge", "spi");
                assertThat(MODEL.ownerOf(packageName))
                        .as("%s declares main package %s outside its packageRoots",
                                policy.artifactId(), packageName)
                        .isEqualTo(policy.artifactId());
                splitPackages.computeIfAbsent(packageName, ignored -> new ArrayList<>())
                        .add(policy.artifactId());
            }
            for (String packageName : MODEL.testPackages(policy.artifactId())) {
                assertThat(MODEL.ownerOf(packageName))
                        .as("%s declares test package %s outside its packageRoots/testPackageRoots",
                                policy.artifactId(), packageName)
                        .isEqualTo(policy.artifactId());
            }
        }
        splitPackages.values().removeIf(owners -> owners.size() == 1);
        assertThat(splitPackages)
                .as("split packages are illegal on a single classpath")
                .isEmpty();
    }

    @Test
    void singleImplementationDomainsPublishFromTheirFamilyRoot() {
        for (String domain : List.of("parser", "batch", "file", "planner", "query", "semantic", "table", "worker")) {
            String artifact = "pangrova-" + domain;
            assertThat(MODEL.declaredPoms()).containsEntry(artifact, artifact);
            assertThat(MODEL.mainPackages(artifact)).as("%s owns production code", artifact).isNotEmpty();
            Element project = parseXml(ROOT.resolve(artifact).resolve("pom.xml")).getDocumentElement();
            String packaging = childText(project, "packaging");
            assertThat(packaging == null ? "jar" : packaging).as("%s packaging", artifact).isEqualTo("jar");
            assertThat(project.getElementsByTagName("module").getLength())
                    .as("%s does not aggregate another implementation", artifact).isZero();
            assertThat(MODEL.declaredPoms().values()).noneMatch(path -> path.startsWith(artifact + "/"));
        }
    }

    @Test
    void pomOnlyModulesHaveConcreteBuildRoles() {
        MODEL.aggregators.forEach((artifactId, path) -> {
            Element project = parseXml(ROOT.resolve(path).resolve("pom.xml")).getDocumentElement();
            List<Element> children = childElements(project, "modules").stream()
                    .flatMap(modules -> childElements(modules, "module").stream()).toList();
            if (!children.isEmpty()) {
                for (Element child : children) {
                    assertThat(ROOT.resolve(path).resolve(child.getTextContent().trim()).resolve("pom.xml"))
                            .as("%s must aggregate an existing child", artifactId).isRegularFile();
                }
            } else {
                // This source-less POM produces the platform classifier consumed by native-runtime.
                assertThat(artifactId).as("Remove empty POM modules without a concrete build role")
                        .isEqualTo("pangrova-bundle");
                assertThat(project.getElementsByTagName("resource").getLength()).isPositive();
                var executions = project.getElementsByTagName("execution");
                boolean packagesNativeClassifier = false;
                for (int index = 0; index < executions.getLength(); index++) {
                    var execution = (Element) executions.item(index);
                    packagesNativeClassifier |= "package-native-classifier".equals(childText(execution, "id"))
                            && "package".equals(childText(execution, "phase"));
                }
                assertThat(packagesNativeClassifier).as("Native bundle must retain classifier packaging").isTrue();
            }
        });
    }

    @Test
    void sourceTreesHaveNoEmptyPackagesOrPackageInfo() throws IOException {
        List<String> placeholders = new ArrayList<>();
        for (Policy policy : MODEL.policies().values()) {
            for (String sourceSet : List.of("main", "test")) {
                Path source = ROOT.resolve(policy.path()).resolve("src").resolve(sourceSet).resolve("java");
                if (!Files.isDirectory(source)) {
                    continue;
                }
                try (Stream<Path> paths = Files.walk(source)) {
                    for (Path path : paths.toList()) {
                        if (path.getFileName().toString().equals("package-info.java")) {
                            placeholders.add(ROOT.relativize(path).toString());
                        } else if (!path.equals(source) && Files.isDirectory(path)) {
                            try (Stream<Path> children = Files.list(path)) {
                                if (children.findAny().isEmpty()) {
                                    placeholders.add(ROOT.relativize(path) + "/ (empty package)");
                                }
                            }
                        }
                    }
                }
            }
        }
        assertThat(placeholders)
                .as("Remove empty Java packages and package-info sources; ownership belongs in modules.yaml/docs")
                .isEmpty();
    }

    @Test
    void mainImportsFollowDeclaredPolicy() {
        assertThat(MODEL.unresolvedImports())
                .as("imports resolve to no declared package root")
                .isEmpty();

        for (Policy policy : MODEL.policies().values()) {
            Set<String> edges = MODEL.imports(policy.artifactId()).getOrDefault("main", Set.of());
            if (!policy.testSurface()) {
                for (String target : edges) {
                    assertThat(policy.forbiddenImports())
                            .as("%s imports forbidden artifact %s", policy.artifactId(), target)
                            .doesNotContain(target);
                    assertThat(policy.allowedImports())
                            .as("%s -> %s is not allowed",
                                    policy.artifactId(), target)
                            .contains(target);
                    assertFriendExport(MODEL, policy, target);
                    assertExportedPackages(MODEL, policy, target);
                }
            }

            assertThat(pomScope(MODEL, policy.artifactId(), edges))
                    .as("%s must declare a compile/runtime/provided POM dependency for every main import",
                            policy.artifactId())
                    .isEmpty();
        }

    }

    @Test
    void testImportsUseDeclaredDependencies() {
        for (Policy policy : MODEL.policies().values()) {
            assertTestDependencies(MODEL, policy.artifactId());
        }
    }

    @Test
    void serviceProvidersMatchDeclaredFamilies() {
        for (Policy policy : MODEL.policies().values()) {
            Map<String, List<String>> descriptors = MODEL.providers(policy.artifactId());
            assertThat(providerSets(descriptors))
                    .as("%s ServiceLoader descriptors differ from modules.yaml providers",
                            policy.artifactId())
                    .isEqualTo(providerSets(policy.providers()));

            for (String providerClass : descriptors.values().stream().flatMap(Collection::stream).toList()) {
                String packageName = MODEL.packageOf(providerClass);
                assertThat(packageName)
                        .as("%s provider %s has no declared package", policy.artifactId(), providerClass)
                        .isNotNull();
                assertThat(MODEL.ownerOf(packageName))
                        .as("%s provider %s is owned by another artifact",
                                policy.artifactId(), providerClass)
                        .isEqualTo(policy.artifactId());
                assertThat(ROOT.resolve(policy.path()).resolve("src/main/java")
                        .resolve(providerClass.replace('.', '/') + ".java"))
                        .as("provider class %s must be main source of %s", providerClass, policy.artifactId())
                        .isRegularFile();
            }

            for (String service : descriptors.keySet()) {
                if (!service.startsWith("org.pangrova.")) {
                    continue;
                }
                String servicePackage = MODEL.packageOf(service);
                assertThat(servicePackage)
                        .as("%s registers service %s that no artifact owns", policy.artifactId(), service)
                        .isNotNull();
                String owner = MODEL.ownerOf(servicePackage);
                if (owner != null && !owner.equals(policy.artifactId())) {
                    assertThat(policy.allowedImports())
                            .as("%s registers service %s from non-allowed artifact %s",
                                    policy.artifactId(), service, owner)
                            .contains(owner);
                }
            }
        }
    }

    @Test
    void baselineIsCurrent() {
        assertThat(MODEL.policies().keySet())
                .as("modules.yaml and module-baseline.yaml declare different artifacts")
                .isEqualTo(MODEL.facts().keySet());

        for (Policy policy : MODEL.policies().values()) {
            Facts facts = MODEL.facts().get(policy.artifactId());
            assertThat(facts.path())
                    .as("%s path differs from modules.yaml", policy.artifactId())
                    .isEqualTo(policy.path());
            assertThat(MODEL.mainPackages(policy.artifactId()))
                    .as("%s mainPackages are stale; regenerate the baseline", policy.artifactId())
                    .isEqualTo(new TreeSet<>(facts.mainPackages()));
            assertThat(MODEL.imports(policy.artifactId()))
                    .as("%s imports are stale; regenerate the baseline", policy.artifactId())
                    .isEqualTo(facts.imports());
            assertThat(MODEL.exportedPackages(policy.artifactId()))
                    .as("%s exportedPackages are stale; regenerate the baseline", policy.artifactId())
                    .isEqualTo(new TreeSet<>(facts.exportedPackages()));
            assertThat(providerSets(MODEL.providers(policy.artifactId())))
                    .as("%s providers are stale; regenerate the baseline", policy.artifactId())
                    .isEqualTo(providerSets(facts.providers()));
            assertThat(MODEL.pomDependencies(policy.artifactId()))
                    .as("%s pomDependencies are stale; regenerate the baseline", policy.artifactId())
                    .isEqualTo(facts.pomDependencies());
        }
    }

    static void assertFriendExport(Model model, Policy policy, String target) {
        List<String> friends = policy.friendExports().get(target);
        if (friends == null) {
            return;
        }
        for (String importedType : model.importedTypes(policy.artifactId(), "main")) {
            String ownedPackage = model.packageOf(importedType);
            if (ownedPackage == null || !target.equals(model.ownerOf(ownedPackage))) {
                continue;
            }
            // Generated wire classes may resolve to the declared owner package, rather than their source namespace.
            // Check the exact imported qualified name so a generated namespace can remain explicitly restricted.
            assertThat(friends)
                    .as("%s may only import %s from %s; %s", policy.artifactId(), friends, target,
                            model.typeWitness(policy.artifactId(), "main", importedType))
                    .anyMatch(friend -> isUnder(importedType, friend));
        }
    }

    static void assertExportedPackages(Model model, Policy policy, String target) {
        Policy targetPolicy = model.policies().get(target);
        for (String importedPackage : importedPackages(model, policy.artifactId(), target)) {
            assertThat(targetPolicy.exports())
                    .as("%s imports %s from %s, which is not exported there; %s",
                            policy.artifactId(), importedPackage, target,
                            model.witness(policy.artifactId(), "main", importedPackage))
                    .anyMatch(export -> isUnder(importedPackage, export));
        }
    }

    private static Set<String> importedPackages(Model model, String artifact, String target) {
        Set<String> packages = new TreeSet<>();
        for (String fqcn : model.importedTypes(artifact, "main")) {
            String packageName = model.packageOf(fqcn);
            if (packageName != null && target.equals(model.ownerOf(packageName))) {
                packages.add(packageName);
            }
        }
        return packages;
    }

    static Set<String> pomScope(Model model, String artifact, Set<String> imports) {
        Map<String, String> deps = model.pomDependencies(artifact);
        Set<String> missing = new TreeSet<>();
        for (String target : imports) {
            String scope = deps.get(target);
            if (scope == null || scope.equals("test")) {
                missing.add(target + "(" + (scope == null ? "absent" : scope) + ")");
            }
        }
        return missing;
    }

    static void assertTestDependencies(Model model, String artifact) {
        Set<String> declared = model.pomDependencies(artifact).keySet();
        for (String target : model.imports(artifact).getOrDefault("test", Set.of())) {
            assertThat(declared).as("%s test code references %s without a POM dependency", artifact, target)
                    .contains(target);
        }
    }

    private static Map<String, Set<String>> providerSets(Map<String, List<String>> providers) {
        Map<String, Set<String>> sets = new TreeMap<>();
        providers.forEach((service, classes) -> sets.put(service, new TreeSet<>(classes)));
        return sets;
    }

    private static boolean isUnder(String packageName, String root) {
        return packageName.equals(root) || packageName.startsWith(root + ".");
    }

    private static List<String> concat(Collection<String> first, Collection<String> second) {
        List<String> all = new ArrayList<>(first);
        all.addAll(second);
        return all;
    }

    // ------------------------------------------------------------------
    // Model
    // ------------------------------------------------------------------

    record Policy(
            String artifactId,
            String path,
            String moduleName,
            boolean testSurface,
            boolean resourceOnly,
            List<String> resourceRoots,
            List<String> packageRoots,
            List<String> testPackageRoots,
            List<String> exports,
            Set<String> allowedImports,
            Set<String> forbiddenImports,
            Map<String, List<String>> friendExports,
            Map<String, List<String>> providers) {}

    record Facts(
            String path,
            List<String> mainPackages,
            Map<String, String> pomDependencies,
            Map<String, Set<String>> imports,
            List<String> exportedPackages,
            Map<String, List<String>> providers) {}

    static final class Model {

        private final Map<String, Policy> policies;
        private final Map<String, Facts> facts;
        private final Map<String, String> aggregators;
        private final Map<String, Set<String>> mainPackages;
        private final Map<String, Set<String>> testPackages;
        private final Map<String, Map<String, Set<String>>> imports;
        private final Map<String, Map<String, Set<String>>> rawImports;
        private final Map<String, Map<String, Map<String, String>>> witnesses;
        private final Map<String, Map<String, List<String>>> providers;
        private final Map<String, Map<String, String>> pomDependencies;
        private final Map<String, Set<String>> exportedPackages;
        private final Set<String> unresolvedImports;
        private final Map<String, String> discoveredPoms;
        private final Set<String> allPackages;

        private Model(Path root) {
            Map<String, Object> policyYaml = readYaml(root.resolve(".pangrova/modules.yaml"));
            Map<String, Object> baselineYaml = readYaml(root.resolve(".pangrova/module-baseline.yaml"));

            policies = parsePolicies(map(policyYaml.get("artifacts")));
            facts = parseFacts(map(baselineYaml.get("artifacts")));
            aggregators = new TreeMap<>();
            for (Object entry : list(baselineYaml.get("reactor"))) {
                Map<String, Object> aggregator = map(entry);
                aggregators.put(string(aggregator.get("artifactId")), string(aggregator.get("path")));
            }

            mainPackages = new TreeMap<>();
            testPackages = new TreeMap<>();
            imports = new TreeMap<>();
            rawImports = new TreeMap<>();
            witnesses = new TreeMap<>();
            providers = new TreeMap<>();
            pomDependencies = new TreeMap<>();
            exportedPackages = new TreeMap<>();
            unresolvedImports = new TreeSet<>();
            discoveredPoms = discoverPoms(root);

            List<Path> sourceRoots = policies.values().stream().flatMap(policy ->
                    List.of("main", "test").stream().map(kind ->
                            root.resolve(policy.path()).resolve("src/" + kind + "/java"))).toList();
            Map<Path, JavaSourceReferences.SourceFacts> scanned;
            try {
                scanned = JavaSourceReferences.scan(sourceRoots);
            } catch (IOException failure) {
                throw new UncheckedIOException("Cannot inspect architecture sources", failure);
            }
            for (Policy policy : policies.values()) {
                Path module = root.resolve(policy.path());
                mainPackages.put(policy.artifactId(), scanned.get(module.resolve("src/main/java")).packages());
                testPackages.put(policy.artifactId(), scanned.get(module.resolve("src/test/java")).packages());
                Map<String, Set<String>> importedTypes = new TreeMap<>();
                Map<String, Map<String, String>> sourceWitnesses = new TreeMap<>();
                for (String kind : List.of("main", "test")) {
                    var references = scanned.get(module.resolve("src/" + kind + "/java")).references();
                    importedTypes.put(kind, references.keySet());
                    sourceWitnesses.put(kind, references);
                }
                rawImports.put(policy.artifactId(), importedTypes);
                witnesses.put(policy.artifactId(), sourceWitnesses);
                providers.put(policy.artifactId(),
                        scanProviders(module.resolve("src/main/resources/META-INF/services")));
                pomDependencies.put(policy.artifactId(),
                        scanPomDependencies(module.resolve("pom.xml")));
            }

            Set<String> packages = new HashSet<>();
            mainPackages.values().forEach(packages::addAll);
            testPackages.values().forEach(packages::addAll);
            allPackages = Set.copyOf(packages);

            policies.keySet().forEach(id -> exportedPackages.put(id, new TreeSet<>()));
            for (Policy policy : policies.values()) {
                Map<String, Set<String>> edges = new TreeMap<>();
                for (Map.Entry<String, Set<String>> kind : rawImports.get(policy.artifactId()).entrySet()) {
                    Set<String> targets = new TreeSet<>();
                    for (String fqcn : kind.getValue()) {
                        String packageName = packageOf(fqcn);
                        String owner = packageName == null ? null : ownerOf(packageName);
                        if (owner == null) {
                            unresolvedImports.add(fqcn);
                            continue;
                        }
                        if (owner.equals(policy.artifactId())) {
                            continue;
                        }
                        targets.add(owner);
                        exportedPackages.get(owner).add(packageName);
                    }
                    edges.put(kind.getKey(), targets);
                }
                imports.put(policy.artifactId(), edges);
            }
        }

        static Model load(Path root) {
            return new Model(root);
        }

        Map<String, Policy> policies() {
            return policies;
        }

        Map<String, Facts> facts() {
            return facts;
        }

        Map<String, String> declaredPoms() {
            Map<String, String> declared = new TreeMap<>(aggregators);
            policies.values().forEach(policy -> declared.put(policy.artifactId(), policy.path()));
            return declared;
        }

        Map<String, String> discoveredPoms() {
            return discoveredPoms;
        }

        Set<String> mainPackages(String artifact) {
            return mainPackages.getOrDefault(artifact, Set.of());
        }

        Set<String> testPackages(String artifact) {
            return testPackages.getOrDefault(artifact, Set.of());
        }

        Map<String, Set<String>> imports(String artifact) {
            return imports.getOrDefault(artifact, Map.of());
        }

        Set<String> importedTypes(String artifact, String kind) {
            return rawImports.getOrDefault(artifact, Map.of()).getOrDefault(kind, Set.of());
        }

        String typeWitness(String artifact, String kind, String type) {
            return policies.get(artifact).path() + "/src/" + kind + "/java/"
                    + witnesses.get(artifact).get(kind).get(type) + " -> " + type;
        }

        String witness(String artifact, String kind, String packageName) {
            return new TreeMap<>(witnesses.get(artifact).get(kind)).entrySet().stream()
                    .filter(entry -> packageName.equals(packageOf(entry.getKey())))
                    .map(entry -> policies.get(artifact).path() + "/src/" + kind + "/java/"
                            + entry.getValue() + " -> " + entry.getKey())
                    .findFirst().orElseThrow();
        }

        Set<String> exportedPackages(String artifact) {
            return exportedPackages.getOrDefault(artifact, Set.of());
        }

        Map<String, List<String>> providers(String artifact) {
            return providers.getOrDefault(artifact, Map.of());
        }

        Map<String, String> pomDependencies(String artifact) {
            return pomDependencies.getOrDefault(artifact, Map.of());
        }

        Set<String> unresolvedImports() {
            return unresolvedImports;
        }

        String packageOf(String fqcn) {
            String candidate = fqcn;
            while (candidate.contains(".")) {
                if (allPackages.contains(candidate)) {
                    return candidate;
                }
                candidate = candidate.substring(0, candidate.lastIndexOf('.'));
            }
            return null;
        }

        String ownerOf(String packageName) {
            String owner = null;
            int best = -1;
            for (Policy policy : policies.values()) {
                for (String root : concat(policy.packageRoots(), policy.testPackageRoots())) {
                    if (isUnder(packageName, root) && root.length() > best) {
                        owner = policy.artifactId();
                        best = root.length();
                    }
                }
            }
            return owner;
        }
    }

    // ------------------------------------------------------------------
    // Parsing / scanning
    // ------------------------------------------------------------------

    private static Map<String, Policy> parsePolicies(Map<String, Object> entries) {
        Map<String, Policy> policies = new TreeMap<>();
        entries.forEach((artifactId, raw) -> {
            Map<String, Object> node = map(raw);
            Map<String, List<String>> friends = new TreeMap<>();
            map(node.getOrDefault("friendExports", Map.of())).forEach(
                    (target, packages) -> friends.put(target, strings(packages).stream().toList()));
            policies.put(artifactId, new Policy(
                    artifactId,
                    string(node.get("path")),
                    string(node.get("moduleName")),
                    Boolean.TRUE.equals(node.get("testSurface")),
                    Boolean.TRUE.equals(node.get("resourceOnly")),
                    List.copyOf(strings(node.getOrDefault("resourceRoots", List.of()))),
                    List.copyOf(strings(node.get("packageRoots"))),
                    List.copyOf(strings(node.getOrDefault("testPackageRoots", List.of()))),
                    List.copyOf(strings(node.get("exports"))),
                    strings(node.get("allowedImports")),
                    strings(node.get("forbiddenImports")),
                    friends,
                    stringLists(node.getOrDefault("providers", Map.of()))));
        });
        return policies;
    }

    private static Map<String, Facts> parseFacts(Map<String, Object> entries) {
        Map<String, Facts> facts = new TreeMap<>();
        entries.forEach((artifactId, raw) -> {
            Map<String, Object> node = map(raw);
            Map<String, String> dependencies = new TreeMap<>();
            map(node.get("pomDependencies")).forEach((key, value) ->
                    dependencies.put(key, value == null ? "" : value.toString()));
            Map<String, Set<String>> imports = new TreeMap<>();
            map(node.get("imports")).forEach((kind, targets) ->
                    imports.put(kind, strings(targets)));
            facts.put(artifactId, new Facts(
                    string(node.get("path")),
                    List.copyOf(strings(node.get("mainPackages"))),
                    dependencies,
                    imports,
                    List.copyOf(strings(node.get("exportedPackages"))),
                    stringLists(node.getOrDefault("providers", Map.of()))));
        });
        return facts;
    }

    private static Map<String, String> discoverPoms(Path root) {
        Map<String, String> poms = new TreeMap<>();
        try (Stream<Path> stream = Files.walk(root)) {
            stream.filter(path -> path.getFileName().toString().equals("pom.xml"))
                    .filter(path -> !path.toString().contains("/target/"))
                    .filter(path -> !path.toString().contains("/node_modules/"))
                    .filter(path -> !path.toString().contains("/.git/"))
                    .filter(path -> !path.toString().contains("/.qoder/"))
                    .forEach(pom -> {
                        String relative = root.relativize(pom.getParent()).toString().replace('\\', '/');
                        poms.put(pomArtifactId(pom), relative.isEmpty() ? "." : relative);
                    });
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return poms;
    }

    private static Map<String, String> scanPomDependencies(Path pom) {
        Map<String, String> dependencies = new TreeMap<>();
        Element project = parseXml(pom).getDocumentElement();
        for (Element dependenciesElement : childElements(project, "dependencies")) {
            for (Element dependency : childElements(dependenciesElement, "dependency")) {
                String group = childText(dependency, "groupId");
                String artifact = childText(dependency, "artifactId");
                if (artifact == null) {
                    continue;
                }
                if ((group == null || !group.contains("pangrova")) && !artifact.startsWith("pangrova-")) {
                    continue;
                }
                String scope = childText(dependency, "scope");
                String effective = scope == null ? "compile" : scope;
                dependencies.merge(artifact, effective,
                        (existing, candidate) -> precedence(candidate) >= precedence(existing)
                                ? candidate : existing);
            }
        }
        return dependencies;
    }

    private static int precedence(String scope) {
        return switch (scope) {
            case "compile" -> 4;
            case "runtime" -> 3;
            case "provided" -> 2;
            default -> 1;
        };
    }

    private static String pomArtifactId(Path pom) {
        return childText(parseXml(pom).getDocumentElement(), "artifactId");
    }

    private static String pomModuleName(Path pom) {
        Element project = parseXml(pom).getDocumentElement();
        for (Element properties : childElements(project, "properties")) {
            String moduleName = childText(properties, "module.name");
            if (moduleName != null) {
                return moduleName;
            }
        }
        return null;
    }

    private static Map<String, List<String>> scanProviders(Path serviceDir) {
        Map<String, List<String>> providers = new TreeMap<>();
        if (!Files.isDirectory(serviceDir)) {
            return providers;
        }
        try (Stream<Path> stream = Files.list(serviceDir)) {
            stream.filter(Files::isRegularFile).forEach(descriptor -> {
                try {
                    List<String> classes = Files.readAllLines(descriptor).stream()
                            .map(String::trim)
                            .filter(line -> !line.isEmpty() && !line.startsWith("#"))
                            .toList();
                    providers.put(descriptor.getFileName().toString(), classes);
                } catch (IOException e) {
                    throw new UncheckedIOException(e);
                }
            });
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return providers;
    }

    private static Document parseXml(Path pom) {
        try (InputStream stream = Files.newInputStream(pom)) {
            DocumentBuilderFactory factory = DocumentBuilderFactory.newInstance();
            factory.setNamespaceAware(false);
            factory.setExpandEntityReferences(false);
            return factory.newDocumentBuilder().parse(stream);
        } catch (Exception e) {
            throw new IllegalStateException("cannot parse " + pom, e);
        }
    }

    private static List<Element> childElements(Element parent, String name) {
        List<Element> elements = new ArrayList<>();
        var children = parent.getChildNodes();
        for (int index = 0; index < children.getLength(); index++) {
            if (children.item(index) instanceof Element element && name.equals(element.getTagName())) {
                elements.add(element);
            }
        }
        return elements;
    }

    private static String childText(Element parent, String name) {
        List<Element> elements = childElements(parent, name);
        return elements.isEmpty() ? null : elements.get(0).getTextContent().trim();
    }

    private static Map<String, Object> readYaml(Path path) {
        try (InputStream stream = Files.newInputStream(path)) {
            return map(new Yaml().load(stream));
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }



    private static Map<String, Object> map(Object value) {
        Map<String, Object> result = new LinkedHashMap<>();
        if (value == null || (value instanceof List<?> entries && entries.isEmpty())) {
            return result;
        }
        if (!(value instanceof Map<?, ?> raw)) {
            throw new IllegalArgumentException("expected mapping but got " + value.getClass());
        }
        raw.forEach((key, entry) -> result.put(key.toString(), entry));
        return result;
    }

    private static List<Object> list(Object value) {
        if (value == null) {
            return List.of();
        }
        if (value instanceof List<?> entries) {
            return new ArrayList<>(entries);
        }
        return List.of(value);
    }

    private static Set<String> strings(Object value) {
        return new LinkedHashSet<>(list(value).stream().map(Object::toString).toList());
    }

    private static Map<String, List<String>> stringLists(Object value) {
        Map<String, List<String>> result = new TreeMap<>();
        map(value).forEach((key, entry) -> result.put(key, List.copyOf(strings(entry))));
        return result;
    }

    private static String string(Object value) {
        return value == null ? null : value.toString();
    }
}
