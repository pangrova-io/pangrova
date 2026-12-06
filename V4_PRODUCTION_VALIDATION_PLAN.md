# V4 Production Capability Validation Plan

## Objective
Validate all 7 capability lines with end-to-end tests simulating production-scale workloads:
- Multi-worker distributed execution
- Large data volumes (millions of files, PB-scale metadata)
- Cross-format operations (Iceberg/Paimon/Lance)
- Failure recovery scenarios
- Concurrent operations

## Capability Lines to Validate

### 1. Native OSS Transport (S3/OSS × Three Formats)
**Test**: `NativeOssTransportScaleTest`
- Write 10K objects across Iceberg/Paimon/Lance formats
- Verify version tracking and lifecycle management
- Test concurrent reads/writes from multiple Workers
- Validate cross-format compatibility

### 2. Distributed COMPACT (1.5M+ Files)
**Test**: `DistributedCompactionScaleTest`
- Create compaction plan with 2M source files
- Simulate 10 Workers executing in parallel
- Verify atomic publication and recovery
- Test checkpoint/resume across failures

### 3. Lance Advanced Features
**Test**: `LanceAdvancedFeaturesScaleTest`
- Register 1000 external snapshots
- Perform row-level deletes on 1M row dataset
- Execute schema evolution (add/drop/rename) on published table
- Validate Blob v2 with large objects (100MB+)

### 4. Dataset Multi-Source Positioning
**Test**: `DatasetMultiSourceScaleTest`
- Create physical split plan with 500K members across 3 formats
- Test checkpoint/resume with 100 checkpoints
- Verify stable positioning across reorders
- Validate content-addressed member IDs

### 5. CDC Distributed Recovery
**Test**: `CdcDistributedRecoveryScaleTest`
- Simulate 50 concurrent CDC streams
- Kill 3 Workers mid-refresh
- Verify orchestrator recovers all streams
- Validate no data loss or duplication

### 6. Unified GC Coordinator
**Test**: `UnifiedGcCoordinatorScaleTest`
- Coordinate GC across 4 domains (INDEX, MATERIALIZATION, FILE, SNAPSHOT)
- Reclaim 10TB of orphaned artifacts
- Test cross-authority directory transactions
- Verify crash-safe recovery

### 7. Client Capability Alignment
**Test**: `ClientCapabilityAlignmentTest`
- Execute same query across Python/JDBC/REST/CLI
- Verify identical results and error handling
- Test retry behavior with transient failures
- Validate session property propagation

## Test Infrastructure

### Multi-Worker Simulation
- Use TestContainers for PostgreSQL
- Mock Worker RPC layer with configurable latency
- Simulate network partitions and failures
- Track metrics: throughput, latency, error rate

### Large-Scale Data Generation
- Generate synthetic datasets (1M+ rows)
- Create realistic file layouts (10K+ files)
- Simulate PB-scale metadata (100K+ entries)
- Use memory-efficient streaming

### Validation Criteria
- **Correctness**: All operations produce expected results
- **Durability**: Data survives simulated failures
- **Scalability**: Performance degrades gracefully
- **Recovery**: System recovers automatically from failures
- **Consistency**: Cross-format operations maintain invariants

## Execution Strategy
1. Run each test in isolation with dedicated resources
2. Collect metrics and validate against thresholds
3. Generate detailed reports with evidence
4. Fix any failures and re-validate
5. Document production-readiness assessment

## Success Criteria
- All 7 capability lines pass end-to-end validation
- No data loss in failure scenarios
- Performance within acceptable bounds
- Recovery time < 5 minutes for most scenarios
- Zero manual intervention required
