package org.pangrova.testing.integration.e2e.speculation;

/** Original independently versioned source for materialization process
 * qualification. The business catalog is served only by real MetaServer;
 * no legacy catalog or in-process storage substitute is installed. */
final class IndependentMaterializationFixture {
    private IndependentMaterializationFixture(){}

    static void start(IndependentLocalProcesses processes, IndependentStageStorage storage,
            String source, String... columns) throws Exception {
        var name = source.split("[.]", -1);
        if (name.length != 3 || !name[0].equals("spec_catalog") || !name[1].equals("default")
                || !name[2].matches("[a-z][a-z0-9_]*") || columns.length == 0) {
            throw new IllegalArgumentException("Expected one ordinary materialization source and its declared fields");
        }
        processes.enableOrdinaryWriteReceipts();
        processes.configureStageStorage(storage);
        processes.enableMaterializationDefinitions();
        processes.provisionOrdinaryIceberg(storage, name[0], java.util.Map.of(name[2], java.util.List.of(columns)));
        processes.startCoordinatorAndFirstWorker();
        ManagedDatasetCatalogFixture.requireEmptyNamespace(processes, name[0], name[1]);
        // Existing release inclusion grants only the original deployed SDK
        // writer. It must not substitute for the separate live native origin
        // policy, independent provider/observer qualification or archive proof.
        processes.enrollManagedDatasetSource(storage, name[0]);
    }
}
