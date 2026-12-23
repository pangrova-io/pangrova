/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.pangrova.generation.api.dependency;

import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class GenerationDependencySetTest {

    private static final String SHARED_VECTOR_SHA256 =
            "9e4739f5cda65f336924f1d0fc609b448cb2c5080df0f6c3ab7065d48af5ab79";

    @Test
    void ordersSharedVectorByUnsignedUtf8BytesAndHashesLengthPrefixedFields() {
        GenerationDependencySet set = GenerationDependencySet.of(List.of(
                dependency("\uD800\uDC00", "prefix", "v1"),
                dependency("\uE000", "prefix", "v1"),
                dependency("B", "id", "v1"),
                dependency("B", "i", "v2"),
                dependency("AA", "id", "v1"),
                dependency("A", "id", "v1")));

        assertThat(set.dependencies()).containsExactly(
                dependency("A", "id", "v1"),
                dependency("AA", "id", "v1"),
                dependency("B", "i", "v2"),
                dependency("B", "id", "v1"),
                dependency("\uE000", "prefix", "v1"),
                dependency("\uD800\uDC00", "prefix", "v1"));
        assertThat(set.sha256()).isEqualTo(SHARED_VECTOR_SHA256);
    }

    @Test
    void exactSelectedSourceAndPhysicalOwnerAreIndependentCanonicalDependencies() {
        String source = "cat.db.table";
        var proof = new GenerationDependencySet.NativeSourceIdentity("actual-selection", "a".repeat(64));
        var selected = GenerationDependencySet.nativeSourceSnapshot(source, "42", proof);
        assertThat(selected.dependencies()).containsExactly(
                dependency("SOURCE_OWNER", source, proof.ownerIdentity()),
                dependency("SOURCE_SELECTION", source, proof.selectedIdentity()),
                dependency("SOURCE_SNAPSHOT", source, "42"));
        assertThat(selected.nativeSourceIdentity(source, "42")).contains(proof);
        assertThat(selected.nativeSourceIdentity(source, "43")).isEmpty();
        assertThat(selected.nativeSourceIdentity("other.db.table", "42")).isEmpty();
        var legacy = GenerationDependencySet.sourceSnapshot(source, "42");
        assertThat(legacy.nativeSourceIdentity(source, "42")).isEmpty();
        assertThat(legacy.sha256()).isNotEqualTo(selected.sha256());
        var selectedOnly = GenerationDependencySet.of(List.of(
                dependency("SOURCE_SELECTION", source, proof.selectedIdentity()),
                dependency("SOURCE_SNAPSHOT", source, "42")));
        assertThat(selectedOnly.nativeSourceIdentity(source, "42")).isEmpty();
        var unrelated = GenerationDependencySet.of(List.of(
                dependency("SOURCE_OWNER", "other.db.table", proof.ownerIdentity()),
                dependency("SOURCE_SELECTION", source, proof.selectedIdentity()),
                dependency("SOURCE_SNAPSHOT", source, "42")));
        assertThat(unrelated.nativeSourceIdentity(source, "42")).isEmpty();
        var otherOwner = GenerationDependencySet.nativeSourceSnapshot(source, "42",
                new GenerationDependencySet.NativeSourceIdentity(proof.selectedIdentity(), "b".repeat(64)));
        assertThat(otherOwner).isNotEqualTo(selected);
        assertThat(otherOwner.sha256()).isNotEqualTo(selected.sha256());
    }

    @Test
    void generatedVectorCompositePinsEveryOriginalIdentityWithoutWeakeningPhysicalSource() {
        String source = "cat.db.table";
        var nativeSource = new GenerationDependencySet.NativeSourceIdentity("actual-selection", "a".repeat(64));
        var vector = new GenerationDependencySet.GeneratedVectorPublication("generated-1", "b".repeat(64),
                "c".repeat(64), "embedding", "d".repeat(64), "e".repeat(64), "f".repeat(64), "0".repeat(64));
        var composite = new GenerationDependencySet.NativeGeneratedVectorIdentity(nativeSource, vector);
        var exact = GenerationDependencySet.nativeGeneratedVectorSourceSnapshot(source, "42", composite);
        assertThat(exact.dependencies()).hasSize(10);
        assertThat(exact.sha256()).isEqualTo("ca612f90953cceb980a4a00d504c85eedd759eae5e21c686a9515eb713827dab");
        assertThat(exact.nativeGeneratedVectorIdentity(source, "42")).contains(composite);
        assertThat(exact.nativeSourceIdentity(source, "42")).isEmpty();
        assertThat(exact.nativeGeneratedVectorIdentity(source, "43")).isEmpty();
        var plain = GenerationDependencySet.nativeSourceSnapshot(source, "42", nativeSource);
        assertThat(plain.nativeSourceIdentity(source, "42")).contains(nativeSource);
        assertThat(plain.nativeGeneratedVectorIdentity(source, "42")).isEmpty();
        exact.requireNativeGeneratedVectorArtifactScope("VECTOR_INDEX",
                org.pangrova.generation.api.enums.GenerationExecutionKind.BUILD, source, "42");
        assertThatThrownBy(() -> exact.requireNativeGeneratedVectorArtifactScope("TEXT_INDEX",
                org.pangrova.generation.api.enums.GenerationExecutionKind.BUILD, source, "42"))
                .hasMessageContaining("VECTOR_INDEX BUILD");

        var missing = exact.dependencies().stream().filter(role -> !role.kind().equals("GENERATED_VECTOR_MODEL_SIGNATURE"))
                .toList();
        assertThatThrownBy(() -> GenerationDependencySet.of(missing)).hasMessageContaining("Incomplete");
        var substituted = exact.dependencies().stream().map(role -> role.kind().equals("GENERATED_VECTOR_MANIFEST")
                ? dependency(role.kind(), "other", role.version()) : role).toList();
        assertThatThrownBy(() -> GenerationDependencySet.of(substituted)).hasMessageContaining("noncanonical");
        var extra = new java.util.ArrayList<>(exact.dependencies());
        extra.add(dependency("UNRELATED", "anything", "x"));
        assertThatThrownBy(() -> GenerationDependencySet.of(extra)).hasMessageContaining("noncanonical");
        var differentModel = new GenerationDependencySet.GeneratedVectorPublication(vector.artifactId(),
                vector.generation(), vector.manifestSha256(), vector.targetColumn(), vector.schemaSha256(),
                vector.generatedColumnsSha256(), "1".repeat(64), vector.modelSignatureSha256());
        assertThat(GenerationDependencySet.nativeGeneratedVectorSourceSnapshot(source, "42",
                new GenerationDependencySet.NativeGeneratedVectorIdentity(nativeSource, differentModel)).sha256())
                .isNotEqualTo(exact.sha256());
    }

    @Test
    void rejectsNulC1ControlAndMalformedUnicode() {
        assertThatThrownBy(() -> dependency("SOURCE\u0000SNAPSHOT", "id", "v1"))
                .hasMessageContaining("control");
        assertThatThrownBy(() -> dependency("SOURCE", "id\u0085", "v1"))
                .hasMessageContaining("control");
        assertThatThrownBy(() -> dependency("SOURCE", "id", "\uD800"))
                .hasMessageContaining("Unicode scalar");
    }

    @Test
    void rejectsDuplicateStructuralIdentityWithoutDelimiterKeys() {
        assertThatThrownBy(() -> GenerationDependencySet.of(List.of(
                dependency("SOURCE", "table", "v1"),
                dependency("SOURCE", "table", "v2"))))
                .hasMessageContaining("duplicate logical identity");
    }

    private static GenerationDependency dependency(
            String kind, String id, String version) {
        return new GenerationDependency(kind, id, version);
    }
}
