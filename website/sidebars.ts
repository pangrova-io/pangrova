import type {SidebarsConfig} from '@docusaurus/plugin-content-docs';

/**
 * Readers navigate by task in Guides and switch to Reference, Architecture,
 * or Contribute when they need implementation detail. Each published page
 * belongs to exactly one sidebar; use a ref to cross-link from another.
 *
 * Documents live in the project-root docs/ directory. The sidebar titles and
 * order are independent of stable document IDs and URLs.
 */
const sidebars: SidebarsConfig = {
  docs: [
    {type: 'doc', id: 'introduction', label: 'Overview'},
    {type: 'doc', id: 'getting-started/quickstart', label: 'Quickstart'},
    {
      type: 'category',
      label: 'Deploy & Run',
      link: {type: 'doc', id: 'deployment/index'},
      items: [
        {type: 'doc', id: 'deployment/docker', label: 'Docker'},
        {type: 'doc', id: 'deployment/helm-kubernetes', label: 'Helm / Kubernetes'},
        {type: 'doc', id: 'deployment/planning', label: 'Planning'},
        {type: 'doc', id: 'deployment/distributed', label: 'Distributed'},
        {type: 'doc', id: 'deployment/meta-server-bare-metal', label: 'MetaServer on Bare Metal'},
        {type: 'doc', id: 'deployment/meta-server-release', label: 'MetaServer Release Verification'},
        {type: 'doc', id: 'deployment/meta-server-kubernetes', label: 'MetaServer on Kubernetes'},
        {type: 'doc', id: 'deployment/production-checklist', label: 'Production Checklist'},
      ],
    },
    {
      type: 'category',
      label: 'Connect to Pangrova',
      items: [
        {type: 'doc', id: 'getting-started/clients/cli', label: 'CLI'},
        {type: 'doc', id: 'getting-started/clients/cli-demo', label: 'CLI Demo'},
        {type: 'doc', id: 'getting-started/clients/jdbc', label: 'JDBC'},
        {type: 'doc', id: 'getting-started/clients/python', label: 'Python SDK'},
        {type: 'doc', id: 'getting-started/clients/rest-api', label: 'REST API'},
        {type: 'doc', id: 'getting-started/clients/rest-catalog-api', label: 'REST Catalog API'},
        {type: 'doc', id: 'getting-started/clients/client-capability-matrix', label: 'Client Capability Matrix'},
      ],
    },
    {
      type: 'category',
      label: 'Catalogs & Storage',
      items: [
        {type: 'doc', id: 'getting-started/catalogs/catalog-management', label: 'Catalog Management'},
        {type: 'doc', id: 'getting-started/catalogs/storage-backends', label: 'Storage Backends'},
        {
          type: 'category',
          label: 'Table Formats',
          link: {type: 'doc', id: 'getting-started/connectors/index'},
          items: [
            {type: 'doc', id: 'getting-started/connectors/iceberg', label: 'Iceberg'},
            {type: 'doc', id: 'getting-started/connectors/paimon', label: 'Paimon'},
            {type: 'doc', id: 'getting-started/connectors/lance', label: 'Lance'},
            {type: 'doc', id: 'getting-started/connectors/lance-compatibility', label: 'Lance Compatibility'},
          ],
        },
        {type: 'doc', id: 'getting-started/catalogs/multi-catalog-example', label: 'Multi-Catalog Example'},
      ],
    },
    {
      type: 'category',
      label: 'Load & Manage Data',
      link: {type: 'doc', id: 'guides/data-management'},
      items: [
        {type: 'doc', id: 'getting-started/catalogs/volumes-stages-files', label: 'Volumes, Stages & Files'},
        {type: 'doc', id: 'getting-started/clients/python-training', label: 'Python Dataset Reader'},
        {type: 'doc', id: 'getting-started/clients/python-ecosystem', label: 'Python Ecosystem Integrations'},
        {type: 'ref', id: 'sql-reference/ddl', label: 'Create & Manage Tables'},
        {type: 'ref', id: 'sql-reference/dml', label: 'Load & Modify Data'},
        {type: 'ref', id: 'sql-reference/versioning', label: 'Snapshots & Versioning'},
        {type: 'ref', id: 'sql-reference/maintenance', label: 'Table Maintenance'},
        {type: 'ref', id: 'sql-reference/streaming', label: 'Streaming & Refresh'},
      ],
    },
    {
      type: 'category',
      label: 'Analytics & Multimodal Data',
      link: {type: 'doc', id: 'guides/analytics-and-retrieval'},
      items: [
        {type: 'doc', id: 'getting-started/clients/multimodal-pilot', label: 'Multimodal Storage with Python'},
        {type: 'ref', id: 'sql-reference/queries', label: 'Relational Queries'},
        {type: 'ref', id: 'data-types/ai-native/file', label: 'Governed FILE References'},
        {type: 'ref', id: 'data-types/ai-native/vector', label: 'VECTOR'},
        {type: 'ref', id: 'sql-reference/functions/vector-search', label: 'Vector Search'},
        {type: 'ref', id: 'indexing/full-text', label: 'Full-Text Search'},
      ],
    },
    {
      type: 'category',
      label: 'Performance Optimization',
      link: {type: 'doc', id: 'guides/performance'},
      items: [
        {
          type: 'category',
          label: 'Indexing',
          link: {type: 'doc', id: 'indexing/index'},
          items: [
            {type: 'doc', id: 'indexing/index-ddl', label: 'Index DDL'},
            {
              type: 'category',
              label: 'Data-Skipping',
              items: [
                {type: 'doc', id: 'indexing/data-skipping/bloom-filter', label: 'BLOOM_FILTER'},
                {type: 'doc', id: 'indexing/data-skipping/ngram-bloom-filter', label: 'NGRAM_BLOOM_FILTER'},
                {type: 'doc', id: 'indexing/data-skipping/bitmap', label: 'BITMAP'},
                {type: 'doc', id: 'indexing/data-skipping/sparse', label: 'SPARSE'},
              ],
            },
            {
              type: 'category',
              label: 'Lookup',
              items: [
                {type: 'doc', id: 'indexing/lookup/btree', label: 'BTREE'},
                {type: 'doc', id: 'indexing/lookup/hash', label: 'HASH'},
                {type: 'doc', id: 'indexing/lookup/prefix', label: 'PREFIX'},
              ],
            },
            {type: 'doc', id: 'indexing/full-text', label: 'Full-Text'},
            {type: 'doc', id: 'indexing/containment', label: 'Containment'},
            {type: 'doc', id: 'indexing/spatial', label: 'Spatial (R_TREE)'},
            {type: 'doc', id: 'indexing/vector', label: 'Vector Index'},
          ],
        },
        {type: 'ref', id: 'architecture/query-optimization', label: 'Query Optimization Design'},
        {type: 'ref', id: 'configuration/resources', label: 'Resource Configuration'},
        {type: 'ref', id: 'testing/tpc-benchmark-methodology', label: 'Benchmark Methodology'},
      ],
    },
    {
      type: 'category',
      label: 'Security & Reliability',
      items: [
        {type: 'ref', id: 'configuration/security', label: 'Security Configuration'},
        {type: 'ref', id: 'architecture/security', label: 'Security Model'},
        {type: 'ref', id: 'architecture/multi-tenancy', label: 'Multi-Tenancy'},
        {type: 'ref', id: 'architecture/data-governance', label: 'Data Governance'},
        {type: 'ref', id: 'architecture/resilience', label: 'Resilience'},
      ],
    },
    {
      type: 'category',
      label: 'Operations & Troubleshooting',
      link: {type: 'doc', id: 'operations/index'},
      items: [
        {type: 'doc', id: 'operations/day-2', label: 'Day-2 Operations & SOPs'},
        {type: 'doc', id: 'operations/meta-server-runbook', label: 'MetaServer Operations Runbook'},
        {
          type: 'category',
          label: 'Failure Recovery Runbooks',
          link: {type: 'doc', id: 'operations/game-day/index'},
          items: [
            {type: 'doc', id: 'operations/game-day/runbooks/coordinator-failover-runbook', label: 'Coordinator Failover'},
            {type: 'doc', id: 'operations/game-day/runbooks/worker-crash-runbook', label: 'Worker Crash'},
            {type: 'doc', id: 'operations/game-day/runbooks/metadata-partition-runbook', label: 'Metadata Partition'},
            {type: 'doc', id: 'operations/game-day/runbooks/network-partition-runbook', label: 'Network Partition'},
            {type: 'doc', id: 'operations/game-day/runbooks/disk-full-runbook', label: 'Disk Full'},
            {type: 'doc', id: 'operations/game-day/runbooks/clock-skew-runbook', label: 'Clock Skew'},
          ],
        },
      ],
    },
    {type: 'doc', id: 'getting-started/project-positioning', label: 'Project Positioning'},
  ],
  reference: [
    {
      type: 'category',
      label: 'SQL Reference',
      collapsed: true,
      link: {type: 'doc', id: 'sql-reference/index'},
      items: [
        {type: 'doc', id: 'sql-reference/queries', label: 'Queries'},
        {type: 'doc', id: 'sql-reference/dml', label: 'DML'},
        {type: 'doc', id: 'sql-reference/ddl', label: 'DDL'},
        {type: 'doc', id: 'sql-reference/maintenance', label: 'Maintenance'},
        {type: 'doc', id: 'sql-reference/streaming', label: 'Streaming'},
        {type: 'doc', id: 'sql-reference/versioning', label: 'Versioning'},
        {type: 'doc', id: 'sql-reference/session', label: 'Session'},
        {type: 'doc', id: 'sql-reference/feature-views', label: 'Feature Views'},
        {
          type: 'category',
          label: 'Functions',
          link: {type: 'doc', id: 'sql-reference/functions/index'},
          items: [
            {type: 'doc', id: 'sql-reference/functions/math', label: 'Math'},
            {type: 'doc', id: 'sql-reference/functions/string', label: 'String'},
            {type: 'doc', id: 'sql-reference/functions/date-time', label: 'Date & Time'},
            {type: 'doc', id: 'sql-reference/functions/aggregate', label: 'Aggregate'},
            {type: 'doc', id: 'sql-reference/functions/window', label: 'Window'},
            {type: 'doc', id: 'sql-reference/functions/conditional', label: 'Conditional'},
            {type: 'doc', id: 'sql-reference/functions/array', label: 'Array'},
            {type: 'doc', id: 'sql-reference/functions/map', label: 'Map'},
            {type: 'doc', id: 'sql-reference/functions/struct', label: 'Struct'},
            {type: 'doc', id: 'sql-reference/functions/table-functions', label: 'Table Functions'},
            {type: 'doc', id: 'sql-reference/functions/spatial', label: 'Spatial Functions'},
            {type: 'doc', id: 'sql-reference/functions/vector', label: 'Vector Functions'},
            {type: 'doc', id: 'sql-reference/functions/vector-search', label: 'Vector Search'},
            {type: 'doc', id: 'sql-reference/functions/ai-functions', label: 'AI Functions'},
          ],
        },
      ],
    },
    {
      type: 'category',
      label: 'Data Types',
      link: {type: 'doc', id: 'data-types/index'},
      items: [
        {
          type: 'category',
          label: 'Numeric',
          items: [
            {type: 'doc', id: 'data-types/numeric/boolean', label: 'BOOLEAN'},
            {type: 'doc', id: 'data-types/numeric/tinyint', label: 'TINYINT'},
            {type: 'doc', id: 'data-types/numeric/smallint', label: 'SMALLINT'},
            {type: 'doc', id: 'data-types/numeric/integer', label: 'INT / INTEGER'},
            {type: 'doc', id: 'data-types/numeric/bigint', label: 'BIGINT'},
            {type: 'doc', id: 'data-types/numeric/float', label: 'FLOAT'},
            {type: 'doc', id: 'data-types/numeric/double', label: 'DOUBLE'},
            {type: 'doc', id: 'data-types/numeric/decimal', label: 'DECIMAL'},
          ],
        },
        {
          type: 'category',
          label: 'String',
          items: [
            {type: 'doc', id: 'data-types/string/varchar', label: 'VARCHAR'},
          ],
        },
        {
          type: 'category',
          label: 'Date & Time',
          items: [
            {type: 'doc', id: 'data-types/date-time/date', label: 'DATE'},
            {type: 'doc', id: 'data-types/date-time/timestamp', label: 'TIMESTAMP'},
            {type: 'doc', id: 'data-types/date-time/timestamp-ns', label: 'TIMESTAMP_NS'},
            {type: 'doc', id: 'data-types/date-time/literal-only-types', label: 'Literal-Only Types'},
          ],
        },
        {
          type: 'category',
          label: 'Complex',
          items: [
            {type: 'doc', id: 'data-types/complex/array', label: 'ARRAY'},
            {type: 'doc', id: 'data-types/complex/map', label: 'MAP'},
            {type: 'doc', id: 'data-types/complex/struct', label: 'STRUCT'},
          ],
        },
        {
          type: 'category',
          label: 'AI-Native',
          items: [
            {type: 'doc', id: 'data-types/ai-native/vector', label: 'VECTOR'},
            {type: 'doc', id: 'data-types/ai-native/file', label: 'FILE'},
          ],
        },
        {
          type: 'category',
          label: 'Semi-Structured',
          items: [
            {type: 'doc', id: 'data-types/semi-structured/variant', label: 'VARIANT'},
          ],
        },
        {
          type: 'category',
          label: 'Spatial',
          items: [
            {type: 'doc', id: 'data-types/spatial/geometry', label: 'GEOMETRY'},
            {type: 'doc', id: 'data-types/spatial/geography', label: 'GEOGRAPHY'},
          ],
        },
        {type: 'doc', id: 'data-types/binary', label: 'Binary'},
        {type: 'doc', id: 'data-types/type-casting', label: 'Type Casting'},
      ],
    },
    {
      type: 'category',
      label: 'Configuration',
      link: {type: 'doc', id: 'configuration/index'},
      items: [
        {type: 'doc', id: 'configuration/coordinator', label: 'Coordinator'},
        {type: 'doc', id: 'configuration/worker', label: 'Worker'},
        {type: 'doc', id: 'configuration/connectors', label: 'Connectors'},
        {type: 'doc', id: 'configuration/resources', label: 'Resources'},
        {type: 'doc', id: 'configuration/security', label: 'Security'},
        {type: 'doc', id: 'configuration/observability', label: 'Observability'},
        {type: 'doc', id: 'configuration/operations', label: 'Operations'},
        {type: 'doc', id: 'configuration/shuffle-service', label: 'External Shuffle Service'},
        {type: 'doc', id: 'configuration/reference', label: 'Key Reference'},
      ],
    },
  ],
  architecture: [
    {
      type: 'category',
      label: 'System Architecture',
      link: {type: 'doc', id: 'architecture/index'},
      items: [
        {
          type: 'category',
          label: 'Core Engine',
          collapsed: true,
          items: [
            {type: 'doc', id: 'architecture/overview', label: 'System Overview'},
            {type: 'doc', id: 'architecture/distributed', label: 'Distributed Architecture'},
            {type: 'doc', id: 'architecture/query-execution', label: 'Query Execution'},
            {type: 'doc', id: 'architecture/query-optimization', label: 'Query Optimization'},
            {type: 'doc', id: 'architecture/native-execution', label: 'Native Execution Layer'},
            {type: 'doc', id: 'architecture/dynamic-table-manual-full-refresh', label: 'Dynamic Table Refresh'},
          ],
        },
        {
          type: 'category',
          label: 'Data & Storage',
          items: [
            {type: 'doc', id: 'architecture/connectors', label: 'Connector Design'},
            {type: 'doc', id: 'architecture/metadata', label: 'Metadata Management'},
            {type: 'doc', id: 'architecture/indexing', label: 'Indexing'},
            {type: 'doc', id: 'architecture/streaming', label: 'Streaming & CDC'},
            {type: 'doc', id: 'architecture/distributed-writes', label: 'Distributed Write'},
            {type: 'doc', id: 'architecture/file-storage', label: 'File & Blob Storage'},
            {type: 'doc', id: 'architecture/large-object-streaming', label: 'Large-Object Streaming'},
            {type: 'doc', id: 'architecture/training-dataset-read-adr', label: 'Dataset Read Strategy'},
            {type: 'doc', id: 'architecture/iceberg-exact-jdbc-publication-adr', label: 'Exact Iceberg JDBC Publication'},
          ],
        },
        {
          type: 'category',
          label: 'Platform Services',
          items: [
            {type: 'doc', id: 'architecture/resource-management', label: 'Resource Management'},
            {type: 'doc', id: 'architecture/resilience', label: 'Resilience'},
            {type: 'doc', id: 'architecture/caching', label: 'Caching (Target)'},
            {type: 'doc', id: 'architecture/storage-acceleration-qualification', label: 'Storage Acceleration Qualification'},
            {type: 'doc', id: 'architecture/observability', label: 'Observability'},
            {type: 'doc', id: 'architecture/security', label: 'Security'},
            {type: 'doc', id: 'architecture/multi-tenancy', label: 'Multi-Tenancy'},
            {type: 'doc', id: 'architecture/data-governance', label: 'Data Governance'},
            {type: 'doc', id: 'architecture/query-lineage', label: 'Query Lineage'},
          ],
        },
        {
          type: 'category',
          label: 'Retrieval & Derived Data',
          items: [
            {type: 'doc', id: 'architecture/ai-native', label: 'Retrieval & Derived Data (Current & Target)'},
            {type: 'doc', id: 'architecture/product-boundary', label: 'Product Boundary'},
          ],
        },
        {
          type: 'category',
          label: 'Internals & Reference',
          items: [
            {type: 'doc', id: 'architecture/jni-runtime', label: 'JNI Runtime'},
            {type: 'doc', id: 'architecture/dynamic-filtering', label: 'Dynamic Filter Lifecycle'},
          ],
        },
      ],
    },
  ],
  contributing: [
    {
      type: 'category',
      label: 'Project Development',
      items: [
        {type: 'doc', id: 'contributing/developer-guide', label: 'Developer Guide'},
        {type: 'doc', id: 'contributing/testing', label: 'Testing Framework'},
        {type: 'doc', id: 'contributing/documentation', label: 'Documentation Guide'},
        {type: 'doc', id: 'contributing/repository-guide', label: 'Repository & Scripts'},
        {type: 'doc', id: 'testing/tpc-benchmark-methodology', label: 'TPC Benchmark Methodology'},
        {type: 'doc', id: 'testing/storage-performance-benchmark-methodology', label: 'Storage Benchmark Methodology'},
        {type: 'doc', id: 'getting-started/clients/python-acceptance', label: 'Live Python SDK Acceptance'},
        {type: 'doc', id: 'testing/production-acceptance', label: 'Production Acceptance Campaigns'},
        {type: 'doc', id: 'getting-started/roadmap', label: 'Roadmap'},
      ],
    },
  ],
};

export default sidebars;
