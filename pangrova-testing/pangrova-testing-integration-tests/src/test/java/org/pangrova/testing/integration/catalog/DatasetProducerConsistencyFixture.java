package org.pangrova.testing.integration.catalog;

import org.pangrova.ai.control.feature.DatasetDefinitionJson;
import org.pangrova.ai.control.feature.DatasetSourceConsistencyEvidence;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.json.JsonMapperFactory;

import java.util.LinkedHashMap;
import java.util.Map;

/** Supplies an explicit fixture producer attestation to the same version vector used by each SQL test. */
public final class DatasetProducerConsistencyFixture {
    private DatasetProducerConsistencyFixture() {}

    public static Map<String, ?> attest(Map<String, ?> definition) {
        var sources = JsonMapperFactory.shared().valueToTree(definition.get("source_snapshots"));
        if (sources.size() <= 1) return definition;
        var digest = Sha256Digests.sha256Hex("fixture-observed-vector-v1:" + DatasetDefinitionJson.fragmentSha256(sources));
        var result = new LinkedHashMap<String, Object>(definition);
        result.put(DatasetSourceConsistencyEvidence.FIELD, DatasetSourceConsistencyEvidence.reference(sources, digest));
        return result;
    }
}
