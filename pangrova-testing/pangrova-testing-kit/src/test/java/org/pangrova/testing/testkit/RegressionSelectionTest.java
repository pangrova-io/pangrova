package org.pangrova.testing.testkit;

import com.sun.source.tree.AssignmentTree;
import com.sun.source.tree.ClassTree;
import com.sun.source.tree.ExpressionTree;
import com.sun.source.tree.LiteralTree;
import com.sun.source.tree.MethodTree;
import com.sun.source.tree.ModifiersTree;
import com.sun.source.util.JavacTask;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.w3c.dom.Element;
import org.w3c.dom.NodeList;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;

import javax.tools.ToolProvider;
import javax.xml.XMLConstants;
import javax.xml.parsers.DocumentBuilderFactory;
import javax.xml.xpath.XPathConstants;
import javax.xml.xpath.XPathFactory;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Release regression must not silently inherit daily test exclusions. */
class RegressionSelectionTest {
    private static final Path ROOT = TestProjectPaths.findProjectRoot();
    private static final String PROFILE = "/project/profiles/profile[id='full-regression']";
    private static final String CONFIGURATION = PROFILE
            + "/build/plugins/plugin[artifactId='maven-surefire-plugin']/configuration";

    @Test
    void fullRegressionIncludesUntaggedIntegrationAndPropertyTests() throws Exception {
        var project = read(ROOT.resolve("pom.xml"));
        assertThat(value(project, CONFIGURATION + "/includes/@combine.self")).isEqualTo("override");
        assertThat(value(project, CONFIGURATION + "/includes/include")).isEqualTo("**/*Test.java");
        assertThat(value(project, CONFIGURATION + "/excludes/@combine.self")).isEqualTo("override");
        assertThat(value(project, CONFIGURATION + "/excludes/exclude")).isEqualTo("none");
        assertThat(value(project, CONFIGURATION + "/groups/@combine.self")).isEqualTo("override");
        assertThat(value(project, CONFIGURATION + "/groups")).isEmpty();
    }

    @Test
    void e2eModuleConsumesTheReleaseExclusionPolicy() throws Exception {
        var project = read(ROOT.resolve("pom.xml"));
        assertThat(value(project, PROFILE + "/properties/pangrova.e2e.excludedGroups"))
                .isEqualTo("native-runtime-owner");
        var e2e = read(ROOT.resolve("pangrova-testing/pangrova-testing-integration-tests/pom.xml"));
        assertThat(value(e2e, "/project/build/plugins/plugin[artifactId='maven-surefire-plugin']"
                + "/configuration/excludedGroups")).isEqualTo("${pangrova.e2e.excludedGroups}");
        var workflow = Files.readString(ROOT.resolve(".github/workflows/ci.yml"));
        assertThat(normalizeCommands(workflow)).contains(
                "-Dpangrova.e2e.excludedGroups=none -Dtest=\"$suite\" -DfailIfNoTests=true"
                        + " -Dsurefire.failIfNoSpecifiedTests=true test");
        for (var owner : List.of("WorkerBootstrapE2ETest",
                "NativeExchangeTransportExternalIntegrationTest",
                "WorkerShuffleChannelAdmissionIntegrationTest",
                "NativeShuffleEgressContractIntegrationTest",
                "NativeAiFailureProjectionRegistrationTest",
                "WorkerMembershipAdmissionE2ETest",
                "LocalGovernedFileSqlE2ETest",
                "CopySourceReadHttpE2ETest#privateTicketStagesExactVersionAndRestartsFromManagedBytes")) {
            assertThat(workflow).contains(owner);
        }
    }

    @Test
    void everyRuntimeOwnerSourceHasAnIsolatedCiSelection() throws Exception {
        java.util.Map<?, ?> workflow;
        try (var input = Files.newBufferedReader(ROOT.resolve(".github/workflows/ci.yml"))) {
            workflow = new org.yaml.snakeyaml.Yaml().load(input);
        }
        var jobs = (java.util.Map<?, ?>) workflow.get("jobs");
        var production = (java.util.Map<?, ?>) jobs.get("production-regression");
        var steps = (List<?>) production.get("steps");
        String isolatedRun = steps.stream().map(java.util.Map.class::cast)
                .filter(step -> "Run isolated Native runtime owner E2E".equals(step.get("name")))
                .map(step -> (String) step.get("run")).findFirst().orElseThrow();
        String ossQualification = Files.readString(
                ROOT.resolve(".pangrova/scripts/run-oss-materialized-qualification.sh"));
        for (var script : List.of(isolatedRun, ossQualification)) {
            assertThat(script).contains("-Dpangrova.e2e.reuseForks=false", "verify-surefire-selection.py");
        }
        var linked = selectors(ossQualification);
        assertThat(linked).containsExactlyInAnyOrder("IndependentOssMaterializedDatasetE2ETest",
                "IndependentOssTensorDatasetE2ETest", "IndependentOssLanceTensorDatasetE2ETest",
                "IndependentLanceOrdinaryPublicationE2ETest", "IndependentOssManagedBlobPublicationE2ETest",
                "IndependentIcebergCompactionE2ETest", "IndependentManagedIcebergOssE2ETest",
                "IndependentManagedPaimonOssE2ETest", "IndependentExternalIcebergRegistrationE2ETest",
                "IndependentExternalLanceRegistrationE2ETest", "IndependentExternalPaimonRegistrationE2ETest");
        var isolated = selectors(isolatedRun);
        var selected = new HashSet<>(linked);
        selected.addAll(isolated);
        var owners = runtimeOwnerSelectors(selected);
        assertThat(owners).containsAll(linked);
        owners.removeAll(linked);
        // This one S3 case also qualifies the actual image. The full class requires the OSS-linked classifier.
        owners.add("IndependentLanceOrdinaryPublicationE2ETest"
                + "#actualIndependentNativeWorkersReadPartialScalarCoverageWithoutMissingOriginalRows");
        assertThat(isolated).containsExactlyInAnyOrderElementsOf(owners);
    }

    private static List<String> selectors(String script) {
        var loop = java.util.regex.Pattern.compile("suites=\\( (.+?) \\)").matcher(normalizeCommands(script));
        assertThat(loop.find()).as("isolated suite selection").isTrue();
        var expanded = new ArrayList<String>();
        for (var selector : loop.group(1).replace("'", "").split(" ")) {
            int separator = selector.indexOf('#');
            if (separator < 0) {
                expanded.add(selector);
                continue;
            }
            String owner = selector.substring(0, separator);
            for (var method : selector.substring(separator + 1).split("\\+", -1)) {
                assertThat(method).as("exact isolated Native method").isNotBlank();
                expanded.add(owner + "#" + method);
            }
        }
        return expanded;
    }

    private static List<String> runtimeOwnerSelectors(java.util.Set<String> selected) throws IOException {
        var owners = new ArrayList<String>();
        var compiler = ToolProvider.getSystemJavaCompiler();
        try (var files = compiler.getStandardFileManager(null, null, StandardCharsets.UTF_8);
             var sources = Files.walk(ROOT.resolve(
                     "pangrova-testing/pangrova-testing-integration-tests/src/test/java"))) {
            var candidates = new ArrayList<Path>();
            for (var source : sources.filter(path -> path.toString().endsWith("Test.java")).toList()) {
                if (Files.readString(source).contains("native-runtime-owner")) candidates.add(source);
            }
            var task = (JavacTask) compiler.getTask(null, files, null, List.of("-proc:none"), null,
                    files.getJavaFileObjectsFromPaths(candidates));
            for (var unit : task.parse()) {
                for (var declaration : unit.getTypeDecls()) {
                    if (!(declaration instanceof ClassTree type)) continue;
                    String name = type.getSimpleName().toString();
                    if (isOwner(type.getModifiers())) {
                        if (selected.contains(name)) {
                            owners.add(name);
                        } else {
                            // A class-level owner may be spelled as all its individual tests.
                            // Never let a partial class selector silently satisfy this contract.
                            var methods = type.getMembers().stream().filter(MethodTree.class::isInstance)
                                    .map(MethodTree.class::cast).filter(RegressionSelectionTest::isTest)
                                    .map(method -> name + "#" + method.getName()).toList();
                            assertThat(methods).as("all tests of isolated class %s", name).isNotEmpty();
                            owners.addAll(methods);
                        }
                    }
                    for (var member : type.getMembers()) {
                        if (member instanceof MethodTree method && isOwner(method.getModifiers())) {
                            owners.add(name + "#" + method.getName());
                        }
                    }
                }
            }
        }
        return owners;
    }

    private static boolean isTest(MethodTree method) {
        return method.getModifiers().getAnnotations().stream().anyMatch(annotation -> {
            String name = annotation.getAnnotationType().toString();
            return List.of("Test", "ParameterizedTest", "RepeatedTest", "TestFactory", "TestTemplate")
                    .contains(name.substring(name.lastIndexOf('.') + 1));
        });
    }

    private static boolean isOwner(ModifiersTree modifiers) {
        for (var annotation : modifiers.getAnnotations()) {
            String name = annotation.getAnnotationType().toString();
            if (!name.equals("Tag") && !name.equals("org.junit.jupiter.api.Tag")) continue;
            ExpressionTree argument = annotation.getArguments().get(0);
            if (argument instanceof AssignmentTree assignment) argument = assignment.getExpression();
            if (argument instanceof LiteralTree literal && "native-runtime-owner".equals(literal.getValue())) {
                return true;
            }
        }
        return false;
    }

    @Test
    void dailyRunsRetainTheirExplicitResourceCategories() throws Exception {
        var project = read(ROOT.resolve("pom.xml"));
        assertThat(value(project, "/project/properties/pangrova.e2e.excludedGroups"))
                .isEqualTo("routing-integration,native-required,performance,e2e");
        // The jqwik engine ignores tag filters, so E2E property tests are excluded
        // by path in the daily build and re-enabled by full regression.
        assertThat(value(project, "/project/build/pluginManagement/plugins/"
                + "plugin[artifactId='maven-surefire-plugin']/configuration/excludes/exclude[2]"))
                .isEqualTo("${pangrova.e2e.excludedClasses}");
        assertThat(value(project, "/project/properties/pangrova.e2e.excludedClasses"))
                .isEqualTo("**/e2e/**/*PropertyTest.java");
        assertThat(value(project, PROFILE + "/properties/pangrova.e2e.excludedClasses")).isEqualTo("none");
    }

    @Test
    void moduleGroupPoliciesCannotOverrideFullRegression() throws Exception {
        var project = read(ROOT.resolve("pom.xml"));
        for (var module : List.of("worker", "coordinator", "metadata")) {
            var property = "pangrova." + module + ".excludedTestGroups";
            assertThat(value(project, PROFILE + "/properties/" + property)).isEqualTo("none");
            var ownerPath = switch (module) {
                case "worker" -> "pangrova-worker";
                case "coordinator" -> "pangrova-coordination/pangrova-coordination-control";
                default -> "pangrova-metadata/pangrova-metadata-catalog";
            };
            var owner = read(ROOT.resolve(ownerPath).resolve("pom.xml"));
            assertThat(value(owner, "/project/properties/" + property)).isEmpty();
            assertThat(value(owner, "/project/build/plugins/plugin[artifactId='maven-surefire-plugin']"
                    + "/configuration/excludedGroups")).isEqualTo("${" + property + "}");
        }
        var worker = read(ROOT.resolve("pangrova-worker/pom.xml"));
        assertThat(value(worker, CONFIGURATION + "/excludes/exclude")).isEqualTo("none");
        var profileRetries = value(worker, CONFIGURATION + "/rerunFailingTestsCount");
        var inheritedRetries = value(worker, "/project/build/plugins/plugin[artifactId='maven-surefire-plugin']"
                + "/configuration/rerunFailingTestsCount");
        assertThat(profileRetries.isEmpty() ? inheritedRetries : profileRetries).isEqualTo("0");
    }

    @Test
    void coverageAgentSurvivesEveryModuleJvmOverride() throws Exception {
        verifyReactorCoverageAgent(ROOT);
    }

    @Test
    void coverageAgentCheckFindsProfileModulesAndExecutionOverrides(@TempDir Path reactor) throws Exception {
        Files.writeString(reactor.resolve("pom.xml"), """
                <project>
                  <build><pluginManagement><plugins><plugin>
                    <artifactId>maven-surefire-plugin</artifactId>
                    <configuration><argLine>@{jacoco.agent.argLine}</argLine></configuration>
                  </plugin></plugins></pluginManagement></build>
                  <profiles><profile><id>integration</id><modules><module>profile-owner</module></modules>
                  </profile></profiles>
                </project>
                """);
        var module = Files.createDirectory(reactor.resolve("profile-owner")).resolve("pom.xml");
        var execution = """
                <project><build><plugins><plugin>
                  <artifactId>maven-surefire-plugin</artifactId>
                  <executions><execution><id>profile-tests</id>
                    <configuration>%s</configuration>
                  </execution></executions>
                </plugin></plugins></build></project>
                """;
        Files.writeString(module, execution.formatted("<argLine>@{jacoco.agent.argLine} -Xmx1g</argLine>"));
        verifyReactorCoverageAgent(reactor);

        Files.writeString(module, execution.formatted("<argLine>-Xmx1g</argLine>"));
        assertThatThrownBy(() -> verifyReactorCoverageAgent(reactor))
                .isInstanceOf(AssertionError.class)
                .hasMessageContaining("profile-owner");

        Files.writeString(module, execution.formatted("").replace(
                "<configuration>", "<configuration combine.self=\"override\">"));
        assertThatThrownBy(() -> verifyReactorCoverageAgent(reactor))
                .isInstanceOf(AssertionError.class)
                .hasMessageContaining("profile-owner");
    }

    private static void verifyReactorCoverageAgent(Path reactor) throws Exception {
        var surefire = "plugin[artifactId='maven-surefire-plugin']";
        var pluginManagement = "/project/build/pluginManagement/plugins/" + surefire;
        var rootPom = reactor.resolve("pom.xml");
        var agent = "@{jacoco.agent.argLine}";
        assertThat(value(read(rootPom), pluginManagement + "/configuration/argLine"))
                .as("Inherited Surefire JaCoCo agent in %s", rootPom)
                .contains(agent);

        var configuration = "//" + surefire;
        var overrides = configuration + "/configuration[ argLine or @combine.self='override' ]"
                + " | " + configuration + "/executions/execution/configuration[ argLine or @combine.self='override' ]";
        var expression = XPathFactory.newInstance().newXPath();
        var pending = new ArrayDeque<Path>();
        var seen = new HashSet<Path>();
        pending.add(rootPom);
        while (!pending.isEmpty()) {
            var pom = pending.remove();
            if (!seen.add(pom)) {
                continue;
            }
            var project = read(pom);
            var configurations = (NodeList) expression.evaluate(overrides, project, XPathConstants.NODESET);
            for (var i = 0; i < configurations.getLength(); i++) {
                assertThat(expression.evaluate("argLine", configurations.item(i)).trim())
                        .as("JaCoCo late-bound agent in %s, Surefire override %s", reactor.relativize(pom), i + 1)
                        .contains(agent);
            }
            var modules = (NodeList) expression.evaluate(
                    "/project/modules/module | /project/profiles/profile/modules/module",
                    project, XPathConstants.NODESET);
            for (var i = 0; i < modules.getLength(); i++) {
                var path = pom.getParent().resolve(modules.item(i).getTextContent().trim()).normalize();
                assertThat(path.startsWith(reactor))
                        .as("Reactor module stays inside the repository: %s", path).isTrue();
                pending.add(Files.isRegularFile(path) ? path : path.resolve("pom.xml"));
            }
        }
    }

    @Test
    void sanitizerCiUsesTheSamePresetEnvironmentAsLocalValidation() throws Exception {
        var caller = Files.readString(ROOT.resolve(".github/workflows/ci.yml"));
        assertThat(caller).contains("uses: ./.github/workflows/native-sanitizer.yml",
                "preset: dev-asan", "preset: dev-ubsan", "preset: ${{ matrix.sanitizer.preset }}");
        var workflow = Files.readString(ROOT.resolve(".github/workflows/native-sanitizer.yml"));
        assertThat(normalizeCommands(workflow)).contains(
                "python3 bin/run-native-tests.py --build-dir build-${{ inputs.name }} "
                        + "--prepared-java \"$RUNNER_TEMP/native-java-fixture\" "
                        + "-- --preset ${{ inputs.preset }} --timeout 300")
                .doesNotContain("detect_leaks=1:halt_on_error=1:suppressions=sanitizer-suppressions/asan.supp");
    }

    @Test
    void productionCiBuildsAnActualImageBeforeUnfilteredRegression() throws Exception {
        var workflow = Files.readString(ROOT.resolve(".github/workflows/ci.yml"));
        var imageStart = workflow.indexOf("  production-image:");
        var start = workflow.indexOf("  production-regression:");
        var end = workflow.indexOf("  tpc-contracts:", start);
        assertThat(imageStart).isGreaterThanOrEqualTo(0);
        assertThat(start).isGreaterThan(imageStart);
        assertThat(end).isGreaterThan(start);
        var image = normalizeCommands(workflow.substring(imageStart, start));
        var production = normalizeCommands(workflow.substring(start, end));
        assertThat(image).contains("needs: [change-scope, iceberg-sdk]",
                "IMAGE=\"$PANGROVA_E2E_IMAGE\" SOURCE_COMMIT=\"$GITHUB_SHA\" docker buildx bake",
                "image_id=$(docker image inspect --format '{{.Id}}' \"$PANGROVA_E2E_IMAGE\")",
                "docker image save \"$PANGROVA_E2E_IMAGE\"",
                "image-id=$image_id", "artifact=production-image-$GITHUB_RUN_ATTEMPT",
                "name: ${{ steps.build.outputs.artifact }}");
        assertThat(production).contains(
                "needs: [change-scope, iceberg-sdk, linux-native, production-image, python-sdk]",
                        "needs.iceberg-sdk.result == 'success'", "needs.linux-native.result == 'success'",
                        "needs.production-image.result == 'success'", "needs.python-sdk.result == 'success'",
                        "name: ${{ needs.production-image.outputs.artifact }}", "digest-mismatch: error",
                        "EXPECTED_IMAGE_ID: ${{ needs.production-image.outputs.image-id }}",
                        "docker image load --input",
                        "image_id=$(docker image inspect --format '{{.Id}}' \"$PANGROVA_E2E_IMAGE\")",
                        "\"$image_id\" != \"$EXPECTED_IMAGE_ID\" || \"$revision\" != \"$GITHUB_SHA\"")
                .contains("\"PANGROVA_E2E_IMAGE_ID=$image_id\" >> \"$GITHUB_ENV\"")
                .contains("stage-production-regression-native.sh \"$PANGROVA_E2E_IMAGE_ID\"")
                .contains("-Pnative-runtime,full-regression verify")
                .contains("-Dtest=\"$suite\" -DfailIfNoTests=true -Dsurefire.failIfNoSpecifiedTests=true test")
                .doesNotContain("-Dtest=ActivationSmokeE2ETest test")
                .doesNotContain("diff-coverage-check.sh")
                .doesNotContain("pangrova/pangrova:latest");
        int bakeStart = image.indexOf("docker buildx bake --load");
        int inspectStart = image.indexOf("image_id=$(docker image inspect", bakeStart);
        assertThat(bakeStart).isGreaterThanOrEqualTo(0);
        assertThat(inspectStart).isGreaterThan(bakeStart);
        assertThat(image.substring(bakeStart, inspectStart).trim())
                .startsWith("docker buildx bake --load -f deploy/docker/docker-bake.hcl ")
                .doesNotContain(
                        "pangrova-iceberg-sdk", "contexts.iceberg-sdk", "fs.read=$RUNNER_TEMP/pangrova-iceberg-sdk")
                .endsWith(" pangrova");
        assertThat(production.indexOf("docker image load")).isLessThan(production.indexOf("docker image inspect"));
        assertThat(production.indexOf("docker image inspect"))
                .isLessThan(production.indexOf("stage-production-regression-native"));
        assertThat(production.indexOf("stage-production-regression-native"))
                .isLessThan(production.indexOf("full-regression verify"));
        // Each independent execution must consume the actual packaged image. A global
        // occurrence count neither identifies the command nor protects the new capability capture.
        var capture = productionStep(production, "Capture actual packaged Worker capability handshake");
        var regression = productionStep(production, "Run full regression");
        var isolated = productionStep(production, "Run isolated Native runtime owner E2E");
        assertThat(capture).contains("-Dtest=NativeCapabilityHandshakeE2ETest -DfailIfNoTests=true",
                "-Dpangrova.e2e.excludedGroups=none", "-Dpangrova.e2e.native-inventory-output=");
        assertThat(regression).contains("-Pnative-runtime,full-regression verify")
                .doesNotContain("-Dtest=", "-DskipTests", "-Dmaven.test.skip");
        assertThat(isolated).contains(
                "-Dtest=\"$suite\" -DfailIfNoTests=true -Dsurefire.failIfNoSpecifiedTests=true test", "-Dpangrova.e2e.excludedGroups=none");
        assertThat(isolated).contains("-Dpangrova.e2e.dataset.python=\"$PANGROVA_TESTED_PYTHON\"");
        for (var invocation : List.of(capture, regression, isolated)) {
            // Limit the evidence to this step's Maven execution, not a later artifact command.
            int maven = invocation.indexOf("mvn -B -Pnative-runtime,full-regression");
            assertThat(maven).isGreaterThanOrEqualTo(0);
            for (var property : List.of("-Dpangrova.e2e.image=\"$PANGROVA_E2E_IMAGE\"",
                    "-Dpangrova.e2e.image-id=\"$PANGROVA_E2E_IMAGE_ID\"")) {
                assertThat(invocation.substring(maven).split(java.util.regex.Pattern.quote(property), -1).length - 1)
                        .as("Packaged image property in %s", invocation.substring(0, maven)).isEqualTo(1);
            }
        }
    }

    private static String productionStep(String production, String name) {
        int start = production.indexOf("- name: " + name);
        assertThat(start).as("Production step %s", name).isGreaterThanOrEqualTo(0);
        int end = production.indexOf("- name:", start + 1);
        return production.substring(start, end < 0 ? production.length() : end);
    }

    private static Element read(Path file) throws Exception {
        var factory = DocumentBuilderFactory.newInstance();
        factory.setFeature(XMLConstants.FEATURE_SECURE_PROCESSING, true);
        factory.setAttribute(XMLConstants.ACCESS_EXTERNAL_DTD, "");
        factory.setAttribute(XMLConstants.ACCESS_EXTERNAL_SCHEMA, "");
        return factory.newDocumentBuilder().parse(file.toFile()).getDocumentElement();
    }

    private static String normalizeCommands(String workflow) {
        return workflow.replaceAll("\\\\\\r?\\n\\s*", " ").replaceAll("\\s+", " ");
    }

    private static String value(Element project, String expression) throws Exception {
        return XPathFactory.newInstance().newXPath().evaluate(expression, project).trim();
    }
}
