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
package org.pangrova.testing.integration.e2e.index;

import org.pangrova.generation.api.output.GenerationOutput;
import org.pangrova.indexing.api.descriptor.IndexDescriptor;
import org.pangrova.testing.integration.e2e.index.VectorIndexChecks.PublishedIndex;
import org.pangrova.types.value.TypedRow;

import java.nio.file.Path;
import java.util.List;

/** Embedded vector tests and independent Workers use the same issued-plan assertions. */
public abstract class VectorIndexE2ETestBase extends NativeIndexE2ETestBase {
    private static VectorIndexChecks checks(String fqn) {
        String catalog = fqn.split("\\.")[0];
        String tenant = authenticatedCatalogSession(catalog).getProperties().get("tenant_id");
        return new VectorIndexChecks((source,name)->org.pangrova.server.coordinator.bootstrap.MetaNativeIndexFixture.local(fileAuthorityFixture(),
                authenticatedCatalogSession(source.split("\\.")[0]),source,name), tenant, nativeArtifactCacheDirectory(), false);
    }

    protected static IndexDescriptor findIndex(String indexName, String fqn) {
        return checks(fqn).findIndex(indexName, fqn);
    }

    protected static PublishedIndex awaitPublishedVectorIndex(String indexName, String fqn) {
        return checks(fqn).awaitPublishedVectorIndex(indexName, fqn);
    }

    protected static List<TypedRow> executeAnn(String sql, PublishedIndex index) {
        QueryEvidence evidence = executeObserved(sql);
        assertAnn(index, evidence);
        return evidence.rows();
    }

    protected static double assertAnn(PublishedIndex index, QueryEvidence evidence) {
        return checks(index.manifest().sourceId()).assertAnn(index, evidence);
    }

    protected static double assertFilteredAnn(PublishedIndex index, QueryEvidence evidence) {
        return checks(index.manifest().sourceId()).assertFilteredAnn(index, evidence);
    }

    protected static void assertDatasetSnapshot(QueryEvidence dataset, PublishedIndex index) {
        VectorIndexChecks.assertDatasetSnapshot(dataset, index);
    }

    protected static void assertFunctionalRecall(List<TypedRow> exact, List<TypedRow> actual, double required) {
        VectorIndexChecks.assertFunctionalRecall(exact, actual, required);
    }

    protected static void assertExact(QueryEvidence evidence) {
        VectorIndexChecks.assertExact(evidence);
    }

    protected static Path cachedObject(GenerationOutput object) {
        return new VectorIndexChecks((source,name)->org.pangrova.server.coordinator.bootstrap.MetaNativeIndexFixture.local(fileAuthorityFixture(),
                authenticatedCatalogSession(source.split("\\.")[0]),source,name), e2eTenantId(), nativeArtifactCacheDirectory(), false)
                .cachedObject(object);
    }
}
