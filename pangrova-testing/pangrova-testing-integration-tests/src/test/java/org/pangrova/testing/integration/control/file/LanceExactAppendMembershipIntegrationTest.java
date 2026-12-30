package org.pangrova.testing.integration.control.file;

import com.lancedb.lance.Dataset;
import com.lancedb.lance.FragmentMetadata;
import com.lancedb.lance.ReadOptions;
import com.lancedb.lance.operation.Append;
import org.apache.arrow.memory.RootAllocator;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.file.api.importing.StageImportManifest;
import org.pangrova.file.api.importing.StageImportRows;
import org.pangrova.filesystem.api.blob.BlobObjectId;
import org.pangrova.filesystem.api.blob.ManagedFileCapabilityKeyring;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.metadata.file.StageExactOssFixture;
import org.pangrova.persistence.file.api.importing.StageImportStore;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.file.api.importing.StageExactRowInventory;

import java.io.ByteArrayInputStream;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Actual local SDK immutable append row membership; never a Pangrova accepted source or Native child. */
class LanceExactAppendMembershipIntegrationTest {
    private static final UserIdentity USER = new UserIdentity("alice", Set.of(), Map.of("tenant_id", "tenant"),
            Instant.EPOCH);
    @TempDir Path directory;

    @Test
    void selectedAppendFragmentsContainExactlyFrozenDuplicateRowsAndHistoricalMembershipSurvivesLaterAppend()
            throws Exception {
        verifyExactAppendMembership(directory);
    }

    private static void verifyExactAppendMembership(Path directory) throws Exception {
        try (var http = new StageExactOssFixture(directory); var uploader = http.provider()) {
            var incoming = http.location("incoming");
            var destination = StageExactJoinedTaskIntegrationTest.exactDestination(incoming.profile().endpoint());
            var generations = StageExactIntentFixture.generations(directory.resolve("membership-keys"));
            try (var allocator = new RootAllocator(64L * 1024 * 1024); var keys = generations.first();
                    var db = new MetaExactIssuer(directory, destination)) {
                var accessor = uploader.accessor(incoming.profile());
                var base = freeze(db, directory, http, incoming, destination, accessor, keys,
                        List.of(new Input("base.bin", new byte[]{7, 19, 31})));
                Path path = directory.resolve("exact-file-membership.lance");
                String column = base.target().fileColumn();
                // The signed Meta fixture selected version two. Align the independent SDK dataset by
                // creating its empty schema first and committing the single inherited fragment.
                try (var empty = LanceExactManagedRowOracle.create(allocator, path, column, List.of());
                        var selectedBase = append(empty, empty.version(),
                                LanceExactManagedRowOracle.prepareAppend(allocator, path, column, base.plan().rows()))) {
                    assertThat(selectedBase.version()).isEqualTo(base.intent().write().baseVersion());
                    var append = freeze(db, directory, http, incoming, destination, accessor, keys, List.of(
                            new Input("a.bin", new byte[]{11, 23, 37}), new Input("b.bin", new byte[]{11, 23, 37}),
                            new Input("c.bin", new byte[]{41, 53, 67})));
                    assertDuplicateRows(base, append);
                    assertThat(append.intent().write().baseVersion()).isEqualTo(selectedBase.version());
                    keys.close();
                    int requests = http.requestCount();
                    verifyRotated(generations, allocator, path, selectedBase, base, append);
                    // Row membership verification must not load or copy the media payload.
                    assertThat(http.requestCount()).isEqualTo(requests);
                }
            }
        }
    }

    private static void verifyRotated(StageExactIntentFixture.ExternalGenerations generations, RootAllocator allocator,
            Path path, Dataset selectedBase, FrozenJob base, FrozenJob append) throws Exception {
        try (var rotated = generations.second()) {
            assertThat(rotated.activeGeneration()).isNotEqualTo(append.intent().rows().keyGeneration());
            verifyLocalLance(allocator, path, selectedBase, base, append, rotated);
        }
    }

    private static void assertDuplicateRows(FrozenJob base, FrozenJob append) {
        assertThat(append.plan().rows()).hasSize(3);
        var a = append.plan().rows().get(0);
        var b = append.plan().rows().get(1);
        assertThat(a.sourceSha256()).isNotEqualTo(b.sourceSha256());
        assertThat(a.uri()).isEqualTo(b.uri());
        assertThat(a.createdAt()).isEqualTo(b.createdAt());
        assertThat(base.plan().rows().get(0).uri()).isNotEqualTo(a.uri());
    }

    private record Input(String path, byte[] content) {
        private Input { content = content.clone(); }
        @Override public byte[] content() { return content.clone(); }
    }

    private record FrozenJob(StageImportManifest manifest, List<StageImportManifest.JoinedExactCopy> joined,
            StageImportRows.Target target, StageImportRows.Plan plan, StageImportStore.FrozenExactIntent intent) {
        private FrozenJob { joined = List.copyOf(joined); }
        @Override public List<StageImportManifest.JoinedExactCopy> joined() { return List.copyOf(joined); }

        StageExactRowInventory inventory(ManagedFileCapabilityKeyring keys) {
            return StageExactRowInventory.open(manifest, joined, intent.rows(), keys, target,
                    intent.write().rowManifestSha256(), intent.write().sqlSha256());
        }
    }

    private static FrozenJob freeze(MetaExactIssuer db, Path directory, StageExactOssFixture http,
            ObjectLocation incoming,
            ObjectLocation destination, ObjectStoreAccessor accessor, ManagedFileCapabilityKeyring keys,
            List<Input> inputs) throws Exception {
        var sources = new ArrayList<StageImportManifest.Source>();
        var content = new HashMap<String, BlobObjectId>();
        for (var input : inputs) {
            byte[] bytes = input.content();
            var revision = accessor.putReservedRevision(incoming, input.path(), new ByteArrayInputStream(bytes),
                    bytes.length, null);
            var source = new StageImportManifest.Source(input.path(), revision.versionId(),
                    accessor.statRevision(incoming, revision).etag(), bytes.length);
            sources.add(source);
            content.put(source.sha256(), new BlobObjectId(Sha256Digests.sha256Hex("tenant"),
                    Sha256Digests.sha256Hex(bytes), bytes.length));
        }
        var opened = db.open(incoming.profile().name(), sources);
        var selectedContent = new HashMap<BlobObjectId, UUID>();
        MetaExactIssuer.Attempt last = null;
        for (var source : opened.manifest().sources()) {
            var object = content.get(source.sha256());
            var issued = db.issue(opened.manifest(), opened.owner(), source, object, 120_000, false);
            UUID winner = StageExactJoinedTaskIntegrationTest.runActualJoinedSource(directory, db, http, incoming,
                    issued, object, selectedContent.get(object));
            selectedContent.put(object, winner);
            last = issued.attempt();
        }
        var joined = db.role.publication().requireJoinedExactFiles(opened.manifest().importId(), opened.manifest().sha256(),
                USER, opened.owner());
        var target = db.role.jobs().owned(opened.manifest().importId(), opened.owner()).submission().destination();
        var plan = StageImportRows.exactPlan(opened.manifest(), joined, keys, target.target());
        var intent = StageExactIntentFixture.freeze(db, destination, java.util.Objects.requireNonNull(last),
                keys, target, plan);
        return new FrozenJob(opened.manifest(), joined, target.target(), plan, intent);
    }

    private static void verifyLocalLance(RootAllocator allocator, Path path, Dataset selectedBase,
            FrozenJob base, FrozenJob append, ManagedFileCapabilityKeyring keys) throws Exception {
        String column = append.target().fileColumn();
        assertThat(base.target().fileColumn()).isEqualTo(column);
        long baseVersion = selectedBase.version();
        var inherited = physical(selectedBase);
        assertThat(selectedBase.countRows()).isEqualTo(base.plan().expectedRows());
        var prepared = new ArrayList<FragmentMetadata>();
        for (var row : append.plan().rows()) {
            // Separate real SDK fragment preparation, as with independent physical writers.
            prepared.addAll(LanceExactManagedRowOracle.prepareAppend(allocator, path, column, List.of(row)));
        }
        assertThat(prepared).hasSize(3).allMatch(fragment -> fragment.getRowIdMeta() == null);
        assertThat(selectedBase.version()).isEqualTo(baseVersion);
        try (var committedAppend = append(selectedBase, baseVersion, prepared)) {
            long selectedVersion = committedAppend.version();
            assertThat(selectedVersion).isEqualTo(baseVersion + 1);
            var originalIds = appendedIds(inherited, prepared, committedAppend);
            verifySelected(committedAppend, column, base, append, keys, inherited.keySet(), originalIds);
            var selectedPhysical = physical(committedAppend);
            var later = LanceExactManagedRowOracle.prepareAppend(allocator, path, column, base.plan().rows());
            try (var latest = append(committedAppend, selectedVersion, later)) {
                assertThat(latest.version()).isEqualTo(selectedVersion + 1);
                var latestRows = new ArrayList<>(base.plan().rows());
                latestRows.addAll(append.plan().rows());
                latestRows.addAll(base.plan().rows());
                LanceExactManagedRowOracle.verifySnapshot(latest, column, latestRows);
                assertThat(latest.countRows()).isEqualTo(latestRows.size());
            }
            // Reopen explicitly selected immutable format version after the current head has advanced.
            try (var historical = Dataset.open(allocator, path.toString(),
                    new ReadOptions.Builder().setVersion(Math.toIntExact(selectedVersion)).build())) {
                assertThat(historical.version()).isEqualTo(selectedVersion);
                assertThat(physical(historical)).isEqualTo(selectedPhysical);
                verifySelected(historical, column, base, append, keys, inherited.keySet(), originalIds);
                rejectIncompleteOrWrongSnapshot(historical, column, append, keys, inherited.keySet(), originalIds);
            }
        }
    }

    private static Dataset append(Dataset selected, long version, List<FragmentMetadata> fragments) {
        return selected.commitTransaction(selected.newTransactionBuilder().readVersion(version)
                .operation(Append.builder().fragments(fragments).build()).build());
    }

    private static Set<Integer> appendedIds(Map<Integer, PhysicalFragment> inherited, List<FragmentMetadata> prepared,
            Dataset selected) {
        var actual = new TreeMap<>(physical(selected));
        for (var base : inherited.entrySet()) {
            assertThat(actual.remove(base.getKey())).isEqualTo(base.getValue());
        }
        assertThat(actual.values()).containsExactlyInAnyOrderElementsOf(prepared.stream()
                .map(PhysicalFragment::from).toList());
        return Set.copyOf(actual.keySet());
    }

    private static void verifySelected(Dataset sdk, String column, FrozenJob base, FrozenJob append,
            ManagedFileCapabilityKeyring keys, Set<Integer> inherited, Set<Integer> appended) throws Exception {
        verifyFragments(sdk, column, inherited, base.inventory(keys));
        verifyFragments(sdk, column, appended, append.inventory(keys));
        var all = new ArrayList<>(base.plan().rows());
        all.addAll(append.plan().rows());
        assertThat(sdk.countRows()).isEqualTo(all.size());
        LanceExactManagedRowOracle.verifySnapshot(sdk, column, all);
    }

    private static void verifyFragments(Dataset sdk, String column, Set<Integer> ids, StageExactRowInventory inventory)
            throws Exception {
        long physicalRows = 0;
        for (int id : ids.stream().sorted().toList()) {
            var fragment = sdk.getFragment(id);
            assertThat(fragment.getId()).isEqualTo(id);
            long expected = fragment.metadata().getNumRows();
            long actual = LanceExactManagedRowOracle.observe(fragment, column, inventory);
            assertThat(actual).isEqualTo(expected);
            physicalRows = Math.addExact(physicalRows, expected);
        }
        inventory.verifyComplete(physicalRows);
    }

    private static void rejectIncompleteOrWrongSnapshot(Dataset sdk, String column, FrozenJob append,
            ManagedFileCapabilityKeyring keys, Set<Integer> inherited, Set<Integer> appended) throws Exception {
        long physicalRows = appended.stream().map(sdk::getFragment)
                .mapToLong(fragment -> fragment.metadata().getNumRows()).sum();
        var incomplete = append.inventory(keys);
        // One actual fragment cannot complete the three-row original intent.
        LanceExactManagedRowOracle.observe(sdk.getFragment(appended.iterator().next()), column, incomplete);
        assertThatThrownBy(() -> incomplete.verifyComplete(physicalRows))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> incomplete.verifyComplete(physicalRows))
                .isInstanceOf(IllegalStateException.class);
        var wrong = append.inventory(keys);
        assertThatThrownBy(() -> LanceExactManagedRowOracle.observe(sdk.getFragment(inherited.iterator().next()),
                column, wrong)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> wrong.verifyComplete(physicalRows)).isInstanceOf(IllegalStateException.class);
    }

    private static Map<Integer, PhysicalFragment> physical(Dataset sdk) {
        var values = new TreeMap<Integer, PhysicalFragment>();
        var actualPaths = new java.util.HashSet<String>();
        for (var fragment : sdk.getFragments()) {
            assertThat(fragment.metadata().getRowIdMeta()).isNotNull();
            var physical = PhysicalFragment.from(fragment.metadata());
            for (var file : physical.files()) assertThat(actualPaths.add(file.path())).isTrue();
            assertThat(values.put(fragment.getId(), physical)).isNull();
        }
        return Map.copyOf(values);
    }

    /** Compare actual prepared and selected physical data-file identities, not unassigned draft fragment IDs. */
    private record PhysicalFragment(List<PhysicalFile> files, long rows) {
        static PhysicalFragment from(FragmentMetadata fragment) {
            assertThat(fragment.getDeletionFile()).isNull();
            assertThat(fragment.getNumRows()).isEqualTo(fragment.getPhysicalRows());
            return new PhysicalFragment(fragment.getFiles().stream().map(file -> new PhysicalFile(file.getPath(),
                    file.getFileSizeBytes(), file.getFileMajorVersion(), file.getFileMinorVersion(),
                    Arrays.stream(file.getFields()).boxed().toList(), Arrays.stream(file.getColumnIndices()).boxed().toList()))
                    .sorted(java.util.Comparator.comparing(PhysicalFile::path)).toList(), fragment.getPhysicalRows());
        }
    }

    private record PhysicalFile(String path, Long bytes, int major, int minor, List<Integer> fields,
            List<Integer> columnIndices) {}
}
