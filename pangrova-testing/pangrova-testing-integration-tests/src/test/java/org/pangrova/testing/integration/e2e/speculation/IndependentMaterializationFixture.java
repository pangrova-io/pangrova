package org.pangrova.testing.integration.e2e.speculation;

/** Original independently versioned source for materialization process
 * qualification. The business catalog is served only by real MetaServer;
 * no legacy catalog or in-process storage substitute is installed. */
final class IndependentMaterializationFixture {
    private IndependentMaterializationFixture(){}

    static void start(IndependentLocalProcesses processes,IndependentStageStorage storage)throws Exception{
        processes.enableOrdinaryWriteReceipts();
        processes.configureStageStorage(storage);
        processes.enableMaterializationDefinitions();
        processes.startCoordinatorAndFirstWorker();
        ManagedDatasetCatalogFixture.declare(processes,storage,"spec_catalog",storage.sourceBucket(),"warehouse");
        // Existing release inclusion grants only the original deployed SDK
        // writer. It must not substitute for the separate live native origin
        // policy, independent provider/observer qualification or archive proof.
        processes.enrollManagedDatasetSource(storage,"spec_catalog");
    }
}
