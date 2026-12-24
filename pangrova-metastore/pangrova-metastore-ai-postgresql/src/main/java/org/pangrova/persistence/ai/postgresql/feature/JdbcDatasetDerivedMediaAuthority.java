package org.pangrova.persistence.ai.postgresql.feature;

import com.fasterxml.jackson.databind.JsonNode;
import org.pangrova.ai.control.enums.TrainingDatasetPinState;
import org.pangrova.ai.control.enums.TrainingDatasetState;
import org.pangrova.ai.control.feature.DatasetDerivedMediaAuthority;
import org.pangrova.ai.control.feature.DatasetDerivedMediaAuthority.Cursor;
import org.pangrova.ai.control.feature.DatasetDerivedMediaAuthority.Role;
import org.pangrova.ai.control.feature.DatasetExternalMediaManifest;
import org.pangrova.ai.control.feature.DatasetExternalMediaSourceAssociation;
import org.pangrova.ai.control.feature.DatasetSourceHold;
import org.pangrova.ai.control.feature.DatasetMediaPageDeclaration;
import org.pangrova.ai.control.feature.FeatureCatalogStore.TrainingDatasetId;
import org.pangrova.ai.control.feature.FeatureCatalogStore.TrainingDatasetVersion;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Key;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Version;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.json.CanonicalJsonMapper;

import java.sql.Connection;
import java.sql.SQLException;
import java.time.Instant;
import java.util.Set;
import java.util.stream.Collectors;

import static org.pangrova.persistence.ai.postgresql.feature.JdbcTrainingDatasetLifecycleStore.WHERE_KEY;
import static org.pangrova.persistence.ai.postgresql.feature.JdbcTrainingDatasetLifecycleStore.bindKey;
import static org.pangrova.persistence.ai.postgresql.feature.JdbcTrainingDatasetLifecycleStore.one;
import static org.pangrova.persistence.ai.postgresql.feature.JdbcTrainingDatasetLifecycleStore.requireShared;
import static org.pangrova.persistence.ai.postgresql.feature.JdbcTrainingDatasetLifecycleStore.requireUnexpired;

/** Bounded checks of the original immutable derivation recipe, under the target's existing lifecycle owner. */
final class JdbcDatasetDerivedMediaAuthority {
    private static final int MAX_DATA_ANCESTORS = 16;

    private JdbcDatasetDerivedMediaAuthority() {}

    private record Original(Key key, Version version, DatasetMediaPageDeclaration.Header header,
            String definition, String root, Set<String> originalSourceOwners) {
        int count() { return header == null ? 0 : header.pageCount(); }
    }

    private record Roster(Original input, Original predecessor) {
        int inputCount() { return input.count(); }
        int predecessorCount() { return predecessor == null ? 0 : predecessor.count(); }
        boolean required() { return inputCount() > 0 || predecessorCount() > 0; }
        Original selected(Cursor cursor) {
            return cursor.role() == Role.INPUT ? input : java.util.Objects.requireNonNull(predecessor);
        }
    }

    static DatasetMediaPageDeclaration.DerivedProgress progress(Connection connection, Key target)
            throws SQLException {
        try (var query = connection.prepareStatement("""
                SELECT l.derived_media_authority_generation,
                    dataset_derived_paged_count(v.tenant_id,v.definition_json->'external_media_derivation'->'original'),
                    dataset_derived_paged_count(v.tenant_id,
                        v.definition_json->'external_media_derivation'->'supersedes'),
                    l.derived_media_input_checked_pages,l.derived_media_predecessor_checked_pages
                FROM training_dataset_lifecycle l JOIN training_dataset_versions v
                    USING(tenant_id,catalog_name,schema_name,dataset_name,version)
                WHERE (l.tenant_id,l.catalog_name,l.schema_name,l.dataset_name,l.version)=(?,?,?,?,?)
                """)) {
            bindKey(query, target, 1);
            try (var rows = query.executeQuery()) {
                if (!rows.next()) throw unavailable();
                return new DatasetMediaPageDeclaration.DerivedProgress(rows.getLong(1), rows.getInt(2), rows.getInt(3),
                        rows.getInt(4), rows.getInt(5));
            }
        }
    }

    static boolean requires(Connection connection, Key target) throws SQLException {
        // This selects the new required witness only. Existing V395 exact original and predecessor
        // identities remain the authority for both legacy and paged recipes, including missing sources.
        try (var query = connection.prepareStatement("""
                SELECT EXISTS(SELECT 1 FROM training_dataset_versions v
                CROSS JOIN LATERAL (VALUES (v.definition_json->'external_media_derivation'->'original'),
                    (v.definition_json->'external_media_derivation'->'supersedes')) member(ref)
                JOIN training_dataset_external_media_roots r ON r.tenant_id=v.tenant_id
                    AND r.catalog_name=member.ref->>'catalog' AND r.schema_name=member.ref->>'schema'
                    AND r.dataset_name=member.ref->>'dataset' AND r.version::text=member.ref->>'version'
                WHERE (v.tenant_id,v.catalog_name,v.schema_name,v.dataset_name,v.version)=(?,?,?,?,?)
                    AND r.page_merkle_sha256 IS NOT NULL)
                """)) {
            bindKey(query, target, 1);
            try (var rows = query.executeQuery()) {
                return rows.next() && rows.getBoolean(1);
            }
        }
    }

    /** The ordinary read binding is only required when the original data input is paged. */
    static boolean requiresReadBinding(Connection connection, Key target) throws SQLException {
        try (var query = connection.prepareStatement("""
                SELECT EXISTS(SELECT 1 FROM training_dataset_versions v
                JOIN training_dataset_external_media_roots r ON r.tenant_id=v.tenant_id
                    AND r.catalog_name=v.definition_json->'external_media_derivation'->'original'->>'catalog'
                    AND r.schema_name=v.definition_json->'external_media_derivation'->'original'->>'schema'
                    AND r.dataset_name=v.definition_json->'external_media_derivation'->'original'->>'dataset'
                    AND r.version::text=v.definition_json->'external_media_derivation'->'original'->>'version'
                WHERE (v.tenant_id,v.catalog_name,v.schema_name,v.dataset_name,v.version)=(?,?,?,?,?)
                    AND r.page_merkle_sha256 IS NOT NULL)
                """)) {
            bindKey(query, target, 1);
            try (var rows = query.executeQuery()) {
                return rows.next() && rows.getBoolean(1);
            }
        }
    }

    static DatasetDerivedMediaAuthority begin(Connection connection, Key target, Version version,
            String subject, Instant now) throws SQLException {
        Sha256Digests.requireSha256(subject, "derived media authority subject");
        var roster = roster(connection, target, version, now);
        if (!roster.required()) throw unavailable();
        long revision = revision(connection);
        var prior = find(connection, target, roster);
        if (prior == null || prior.revision() != revision || !prior.subjectSha256().equals(subject)) {
            mark(connection, "pangrova.derived_media_authority_begin", revision + ":" + subject);
            try (var update = connection.prepareStatement("""
                    UPDATE training_dataset_lifecycle SET derived_media_authority_revision=?,
                        derived_media_authority_subject_sha256=?,derived_media_authority_generation=
                        derived_media_authority_generation+1,derived_media_input_checked_pages=0,
                        derived_media_predecessor_checked_pages=0,derived_media_managed_input_page=-1
                    """ + WHERE_KEY + " AND state IN ('PUBLISHING','PUBLISHED')")) {
                update.setLong(1, revision);
                update.setString(2, subject);
                bindKey(update, target, 3);
                one(update, "capture original derived media Stage authorization");
            }
        }
        return java.util.Objects.requireNonNull(find(connection, target, roster));
    }

    static DatasetDerivedMediaAuthority record(Connection connection, Key target, Version version,
            DatasetDerivedMediaAuthority expected, Cursor cursor, Instant now) throws SQLException {
        var roster = roster(connection, target, version, now);
        var current = require(connection, target, roster, expected);
        int checked = cursor.role() == Role.INPUT ? current.inputChecked() : current.predecessorChecked();
        if (cursor.ordinal() < checked) return current;
        if (current.complete() || !current.next().equals(cursor)) throw unavailable();
        var source = roster.selected(cursor);
        var page = proveOriginalPage(connection, source, cursor.ordinal(), cursor.role() == Role.INPUT);
        int managed = current.managedInputPage();
        if (cursor.role() == Role.INPUT && managed < 0 && !page.managedPublications().isEmpty()) {
            managed = cursor.ordinal();
        }
        mark(connection, "pangrova.derived_media_authority_ack", marker(current) + ":"
                + cursor.role().name() + ":" + cursor.ordinal());
        try (var update = connection.prepareStatement("""
                UPDATE training_dataset_lifecycle SET derived_media_input_checked_pages=?,
                    derived_media_predecessor_checked_pages=?,derived_media_managed_input_page=?
                """ + WHERE_KEY + " AND state IN ('PUBLISHING','PUBLISHED')")) {
            update.setInt(1, current.inputChecked() + (cursor.role() == Role.INPUT ? 1 : 0));
            update.setInt(2, current.predecessorChecked() + (cursor.role() == Role.PREDECESSOR ? 1 : 0));
            update.setInt(3, managed);
            bindKey(update, target, 4);
            one(update, "record current original derived media Stage page");
        }
        return java.util.Objects.requireNonNull(find(connection, target, roster));
    }

    /** Final check under the same V416 lock and original ancestry locks. No complete in-memory roster. */
    static boolean requireSeal(Connection connection, Key target, Version version,
            DatasetDerivedMediaAuthority expected, Instant now) throws SQLException {
        var roster = roster(connection, target, version, now);
        if (!roster.required()) {
            if (expected != null) throw unavailable();
            return false;
        }
        var current = require(connection, target, roster, expected);
        requireComplete(connection, roster, current);
        if (ordinaryRecursiveRecipe(connection, target, roster)) {
            requireOrdinaryPagedDelivery(connection, target, version, roster, current, true, false);
            requireCurrentPublishedAncestor(connection, roster.input(), current, now);
        } else if (ordinarySingletonRecipe(connection, target, roster, version)
                || ordinarySupersedesRecipe(connection, target, roster, version)) {
            requireOrdinaryPagedDelivery(connection, target, version, roster, current, false, true);
        }
        mark(connection, "pangrova.derived_media_authority_seal", marker(current));
        return true;
    }

    static void requirePublished(Connection connection, Key target, Version version, String subject, Instant now)
            throws SQLException {
        if (version.state() != TrainingDatasetState.PUBLISHED) throw unavailable();
        var roster = roster(connection, target, version, now);
        if (!roster.required()) return;
        var expected = find(connection, target, roster);
        if (expected == null || !expected.subjectSha256().equals(subject)) throw unavailable();
        requireComplete(connection, roster, require(connection, target, roster, expected));
        if (!JdbcDatasetMediaApprovalChain.available(connection, target,
                version.readManifestSha256().orElseThrow(), now)) {
            throw unavailable();
        }
    }

    /**
     * Same original ancestry witness, but require the exact complete generation selected by
     * the authenticated reader. Recursive ordinary paged inputs require their own complete Stage proof
     * at every original data ancestor.
     */
    static void requireReadAncestry(Connection connection, Key target, Version version,
            String authenticatedSubject, DatasetDerivedMediaAuthority expected, Instant now) throws SQLException {
        if (version.state() != TrainingDatasetState.PUBLISHED || expected == null
                || !expected.subjectSha256().equals(authenticatedSubject) || !expected.complete()
                || version.definition().publicSnapshotVector()) {
            throw unavailable();
        }
        var current = requireReadBinding(connection, target, version,
                DatasetDerivedMediaAuthority.DerivedMediaReadIdentity.of(expected), now);
        if (!current.equals(expected)) throw unavailable();
    }

    /** Reconfirm the same read lease's current original witness; never adopt a newer generation. */
    static DatasetDerivedMediaAuthority requireReadBinding(Connection connection, Key target, Version version,
            DatasetDerivedMediaAuthority.DerivedMediaReadIdentity expected, Instant now) throws SQLException {
        if (version.state() != TrainingDatasetState.PUBLISHED || expected == null
                || version.pinState() != TrainingDatasetPinState.PINNED
                || version.definition().publicSnapshotVector()) throw unavailable();
        var roster = roster(connection, target, version, now);
        if (roster.input().header() == null) throw unavailable();
        boolean recursive = JdbcDatasetMediaApprovalChain.hasDerivation(connection, roster.input().key());
        if (recursive && !ordinaryRecursiveRecipe(connection, target, roster)) throw unavailable();
        var current = requireCurrentDataChain(connection, target, version, roster, expected, now, recursive);
        if (!recursive) requireOrdinaryPagedDelivery(connection, target, version, roster, current, false, true);
        return current;
    }

    /**
     * Metadata-only prequalification of the existing recursive data chain. The original target/activity
     * and canonical ancestor locks must already be held. This does not admit recursive public delivery.
     * Every derived data ancestor must carry its own complete current Stage witness for this same
     * authenticated subject and global authorization revision; the audit predecessor is not byte lineage.
     */
    static DatasetDerivedMediaAuthority requireCurrentDataChain(Connection connection, Key target, Version version,
            DatasetDerivedMediaAuthority.DerivedMediaReadIdentity expected, Instant now) throws SQLException {
        return requireCurrentDataChain(connection, target, version, roster(connection, target, version, now),
                expected, now, false);
    }

    private static DatasetDerivedMediaAuthority requireCurrentDataChain(Connection connection, Key target,
            Version version, Roster first, DatasetDerivedMediaAuthority.DerivedMediaReadIdentity expected,
            Instant now, boolean ordinaryRecursiveDelivery) throws SQLException {
        if (version.state() != TrainingDatasetState.PUBLISHED || expected == null
                || version.pinState() != TrainingDatasetPinState.PINNED || version.definition().publicSnapshotVector()
                || expected.revision() != revision(connection)) {
            throw unavailable();
        }
        var seen = new java.util.HashSet<Key>();
        var node = target;
        var nodeVersion = version;
        var nodeRoster = first;
        DatasetDerivedMediaAuthority root = null;
        for (int depth = 0; depth < MAX_DATA_ANCESTORS; depth++) {
            if (!seen.add(node)) throw unavailable();
            var current = requireCurrentDataNode(connection, node, nodeVersion, nodeRoster, expected, now);
            if (depth == 0) {
                if (!DatasetDerivedMediaAuthority.DerivedMediaReadIdentity.of(current).equals(expected)) {
                    throw unavailable();
                }
                root = current;
            }
            var input = nodeRoster.input();
            boolean nested = JdbcDatasetMediaApprovalChain.hasDerivation(connection, input.key());
            if (ordinaryRecursiveDelivery) {
                if (!recipe(connection, node).has("outputDeclaration")) throw unavailable();
                requireOrdinaryPagedDelivery(connection, node, nodeVersion, nodeRoster, current, nested, false);
            }
            if (!nested) {
                if (expected.revision() != revision(connection)) throw unavailable();
                return java.util.Objects.requireNonNull(root);
            }
            node = input.key();
            nodeVersion = input.version();
            nodeRoster = roster(connection, node, nodeVersion, now);
        }
        throw unavailable();
    }

    private static DatasetDerivedMediaAuthority requireCurrentDataNode(Connection connection, Key node,
            Version nodeVersion, Roster nodeRoster, DatasetDerivedMediaAuthority.DerivedMediaReadIdentity expected,
            Instant now) throws SQLException {
        if (nodeRoster.input().header() == null || !nodeRoster.required()) throw unavailable();
        var current = find(connection, node, nodeRoster);
        if (current == null || !current.complete() || current.revision() != expected.revision()
                || !current.subjectSha256().equals(expected.subjectSha256())) {
            throw unavailable();
        }
        requireComplete(connection, nodeRoster, current);
        if (!JdbcDatasetMediaApprovalChain.available(connection, node,
                nodeVersion.readManifestSha256().orElseThrow(), now)) {
            throw unavailable();
        }
        return current;
    }

    /** Ordinary independent paged output only; the audit predecessor and native/managed routes stay private. */
    private static boolean ordinaryRecursiveRecipe(Connection connection, Key target, Roster roster)
            throws SQLException {
        var recipe = recipe(connection, target);
        return recipe.has("outputDeclaration") && roster.predecessor() == null && !recipe.has("nativeGeneratedValue")
                && JdbcDatasetMediaApprovalChain.hasDerivation(connection, roster.input().key());
    }

    private static JsonNode recipe(Connection connection, Key target) throws SQLException {
        return CanonicalJsonMapper.readValueUnchecked(
                JdbcDatasetDefinitions.requireLogical(connection, target).definitionJson(), JsonNode.class)
                .required("external_media_derivation");
    }

    private static void requireCurrentPublishedAncestor(Connection connection, Original ancestor,
            DatasetDerivedMediaAuthority target, Instant now) throws SQLException {
        var roster = roster(connection, ancestor.key(), ancestor.version(), now);
        var proof = find(connection, ancestor.key(), roster);
        if (proof == null || !proof.complete() || proof.revision() != target.revision()
                || !proof.subjectSha256().equals(target.subjectSha256())) throw unavailable();
        requireCurrentDataChain(connection, ancestor.key(), ancestor.version(), roster,
                DatasetDerivedMediaAuthority.DerivedMediaReadIdentity.of(proof), now, true);
    }

    private static boolean ordinarySupersedesRecipe(Connection connection, Key target, Roster roster,
            Version version) throws SQLException {
        var recipe = recipe(connection, target);
        return recipe.has("outputDeclaration") && roster.predecessor() != null && !recipe.has("nativeGeneratedValue")
                && "ICEBERG".equals(version.definition().source().format())
                && (!roster.input().originalSourceOwners().isEmpty()
                        || singletonOriginalShape(connection, roster.input()))
                && !JdbcDatasetMediaApprovalChain.hasDerivation(connection, roster.input().key());
    }

    /** Audit predecessor is an independently retained prior output, never a substitute for data ancestry. */
    private static void requireOrdinaryAuditPredecessor(Connection connection, Roster roster) throws SQLException {
        var predecessor = roster.predecessor();
        if (predecessor == null) return;
        var priorRecipe = recipe(connection, predecessor.key());
        if (predecessor.header() == null || !predecessor.originalSourceOwners().isEmpty()
                || predecessor.version().definition().publicSnapshotVector()
                || !"ICEBERG".equals(predecessor.version().definition().source().format())
                || !priorRecipe.has("outputDeclaration") || priorRecipe.has("nativeGeneratedValue")
                || JdbcDatasetSourceHolds.requireSingle(connection, predecessor.version()).state()
                        != TrainingDatasetPinState.PINNED) {
            throw unavailable();
        }
    }

    private static boolean ordinarySingletonRecipe(Connection connection, Key target, Roster roster, Version version)
            throws SQLException {
        var recipe = recipe(connection, target);
        return recipe.has("outputDeclaration") && roster.predecessor() == null && !recipe.has("nativeGeneratedValue")
                && "ICEBERG".equals(version.definition().source().format())
                && singletonOriginalShape(connection, roster.input());
    }

    private static boolean singletonOriginalShape(Connection connection, Original input) throws SQLException {
        return input.header() != null && input.originalSourceOwners().isEmpty()
                && !input.version().definition().publicSnapshotVector()
                && Set.of("ICEBERG", "PAIMON", "LANCE").contains(input.version().definition().source().format())
                && !JdbcDatasetMediaApprovalChain.hasDerivation(connection, input.key());
    }

    private static void requireOrdinaryPagedDelivery(Connection connection, Key target, Version version,
            Roster roster, DatasetDerivedMediaAuthority current, boolean nested, boolean allowStandaloneExtension)
            throws SQLException {
        var definition = CanonicalJsonMapper.readValueUnchecked(
                JdbcDatasetDefinitions.requireLogical(connection, target).definitionJson(), JsonNode.class);
        var recipe = definition.required("external_media_derivation");
        if (!recipe.has("outputDeclaration")) {
            if (nested) throw unavailable();
            return;
        }
        if (recipe.has("nativeGeneratedValue") || !DatasetMediaPageDeclaration.isPaged(definition.get("external_media"))
                || !"ICEBERG".equals(version.definition().source().format())
                || version.definition().publicSnapshotVector()) {
            throw unavailable();
        }
        // Every ordinary derived output, including an intermediate recursive input, has its own exact pin.
        if (JdbcDatasetSourceHolds.requireSingle(connection, version).state() != TrainingDatasetPinState.PINNED) {
            throw unavailable();
        }
        if (roster.predecessor() != null) {
            // A direct ordinary input may separately carry only this selected earlier audit output.
            // Do not walk that earlier output's audit chain or treat it as data ancestry.
            if (!allowStandaloneExtension || nested || current.managedInputPage() >= 0) throw unavailable();
            requireOrdinaryAuditPredecessor(connection, roster);
        }
        if (nested) {
            if (current.managedInputPage() >= 0) throw unavailable();
            var input = roster.input();
            if (!input.originalSourceOwners().isEmpty() || input.version().definition().publicSnapshotVector()
                    || !"ICEBERG".equals(input.version().definition().source().format())
                    || JdbcDatasetSourceHolds.requireSingle(connection, input.version()).state()
                            != TrainingDatasetPinState.PINNED) {
                throw unavailable();
            }
            var inputRecipe = recipe(connection, input.key());
            if (!inputRecipe.has("outputDeclaration")) throw unavailable();
        } else if (roster.input().originalSourceOwners().isEmpty()) {
            // V420 derives the managed-page marker from every immutable declaration acknowledgement;
            // -1 is an ordinary complete Stage roster, never permission for an unproved managed FILE.
            if (!allowStandaloneExtension || !singletonOriginalShape(connection, roster.input())
                    || JdbcDatasetSourceHolds.requireSingle(connection, roster.input().version()).state()
                            != TrainingDatasetPinState.PINNED) {
                throw unavailable();
            }
            if (current.managedInputPage() >= 0) {
                if (!"LANCE".equals(roster.input().version().definition().source().format())) throw unavailable();
                requireComplete(connection, roster, current);
            }
        } else if (current.managedInputPage() >= 0) {
            throw unavailable();
        }
    }

    private static void requireComplete(Connection connection, Roster roster, DatasetDerivedMediaAuthority current)
            throws SQLException {
        if (!current.complete()) throw unavailable();
        if (current.managedInputPage() >= 0) {
            // All managed pages use the same accepted FILE snapshot and pin owner. Recheck one actual
            // managed member and hold that original irreversible pin through the final transaction.
            // Original per-page exact references and positive roots are immutable (V171/V195).
            proveOriginalPage(connection, roster.input(), current.managedInputPage(), true);
        }
    }

    private static DatasetExternalMediaManifest.Declaration proveOriginalPage(Connection connection,
            Original source, int ordinal, boolean input) throws SQLException {
        if (source.header() == null || ordinal < 0 || ordinal >= source.count()) throw unavailable();
        var declared = JdbcDatasetExternalMediaRoots.pagedDeclaration(connection, source.key(), source.header(),
                ordinal).orElseThrow(JdbcDatasetDerivedMediaAuthority::unavailable);
        declared.require(source.header());
        DatasetExternalMediaSourceAssociation.requirePage(source.originalSourceOwners(), declared.declaration());
        var proof = JdbcDatasetExternalMediaRoots.findPage(connection, source.key(), ordinal)
                .orElseThrow(JdbcDatasetDerivedMediaAuthority::unavailable);
        if (!proof.rootSha256().equals(source.root()) || !proof.definitionSha256().equals(source.definition())
                || !proof.retainThrough().equals(source.version().definition().retentionUntil())) {
            throw unavailable();
        }
        declared.declaration().require(new DatasetExternalMediaManifest(
                source.definition(), proof.retainThrough(), proof.members()));
        if (input) {
            JdbcDatasetExternalMediaRoots.requireOriginalManagedCopies(connection, source.key(),
                    source.version().definition().source(), source.version().definition().pinOwner(),
                    declared.declaration());
        }
        return declared.declaration();
    }

    private static Roster roster(Connection connection, Key target, Version version, Instant now) throws SQLException {
        var definition = JdbcDatasetDefinitions.requireLogical(connection, target);
        var recipe = CanonicalJsonMapper.readValueUnchecked(definition.definitionJson(), JsonNode.class)
                .required("external_media_derivation");
        var input = original(connection, target, recipe.required("original"), now);
        if (input.version().definition().retentionUntil().isBefore(version.definition().retentionUntil())
                || !JdbcDatasetMediaApprovalChain.available(connection, input.key(),
                        recipe.required("original").required("manifestSha256").asText(), now)) {
            throw unavailable();
        }
        var previous = recipe.get("supersedes");
        var predecessor = previous == null || previous.isNull() ? null : original(connection, target, previous, now);
        if (predecessor != null && (!predecessor.key().id().equals(target.id())
                || predecessor.key().version() >= target.version()
                || JdbcDatasetExternalMediaRoots.derivation(connection, predecessor.key()).isEmpty())) {
            throw unavailable();
        }
        return new Roster(input, predecessor);
    }

    private static Original original(Connection connection, Key target, JsonNode ref, Instant now) throws SQLException {
        var ordinal = ref.required("version");
        if (!ordinal.isIntegralNumber() || !ordinal.canConvertToLong()) throw unavailable();
        var key = new Key(new TrainingDatasetId(target.id().tenantId(), ref.required("catalog").asText(),
                ref.required("schema").asText(), ref.required("dataset").asText()), ordinal.longValue());
        if (key.equals(target)) throw unavailable();
        var version = requireShared(connection, key);
        requireUnexpired(version, now);
        if (version.state() != TrainingDatasetState.PUBLISHED || version.pinState() != TrainingDatasetPinState.PINNED
                || version.readManifestSha256().filter(ref.required("manifestSha256").asText()::equals).isEmpty()) {
            throw unavailable();
        }
        var logical = JdbcDatasetDefinitions.requireLogical(connection, key);
        var definition = CanonicalJsonMapper.readValueUnchecked(logical.definitionJson(), JsonNode.class);
        var media = definition.required("external_media");
        var owners = requireOriginalSourceOwners(connection, version, logical, definition);
        var page0 = JdbcDatasetExternalMediaRoots.findPage(connection, key, 0)
                .orElseThrow(JdbcDatasetDerivedMediaAuthority::unavailable);
        String root = ref.required("mediaRootSha256").asText();
        if (!page0.rootSha256().equals(root) || !page0.definitionSha256().equals(logical.definitionSha256())
                || !page0.retainThrough().equals(version.definition().retentionUntil())) throw unavailable();
        var header = DatasetMediaPageDeclaration.isPaged(media) ? DatasetMediaPageDeclaration.readHeader(media) : null;
        return new Original(key, version, header, logical.definitionSha256(), root, owners);
    }

    /**
     * All enrolled sources, including label-only sources, are part of the immutable original
     * authority. The caller holds the source lifecycle lock; child transitions acquire it
     * first. Never turn the media association into a substitute for this complete vector.
     * This is the durable metadata witness, not current caller Stage or connector admission.
     */
    private static Set<String> requireOriginalSourceOwners(Connection connection, Version version,
            TrainingDatasetVersion logical, JsonNode definition) throws SQLException {
        var association = DatasetExternalMediaSourceAssociation.require(definition);
        if (!DatasetExternalMediaSourceAssociation.multi(definition)) return Set.of();
        if (!version.definition().publicSnapshotVector()) throw unavailable();
        var members = JdbcDatasetSourceHolds.find(connection, version.definition().key());
        var holds = members.stream().map(member -> member.hold()).toList();
        var canonical = DatasetSourceHold.validate(holds, version.definition(), logical.sourceSnapshots());
        DatasetSourceHold.requireAuthority(canonical, version.definition(), version.intent().orElseThrow());
        var owners = canonical.stream().map(member -> member.source().id()).collect(Collectors.toUnmodifiableSet());
        if (!holds.equals(canonical)
                || members.stream().anyMatch(member -> member.state() != TrainingDatasetPinState.PINNED)
                || !owners.equals(logical.sourceSnapshots().keySet()) || !owners.containsAll(association.values())) {
            throw unavailable();
        }
        return owners;
    }

    private static DatasetDerivedMediaAuthority require(Connection connection, Key target, Roster roster,
            DatasetDerivedMediaAuthority expected) throws SQLException {
        var current = find(connection, target, roster);
        if (current == null || expected == null || current.revision() != revision(connection)
                || current.revision() != expected.revision() || current.generation() != expected.generation()
                || !current.subjectSha256().equals(expected.subjectSha256())
                || current.inputPages() != expected.inputPages()
                || current.predecessorPages() != expected.predecessorPages()) throw unavailable();
        return current;
    }

    private static DatasetDerivedMediaAuthority find(Connection connection, Key key, Roster roster)
            throws SQLException {
        try (var query = connection.prepareStatement("""
                SELECT derived_media_authority_revision,derived_media_authority_subject_sha256,
                       derived_media_authority_generation,derived_media_input_checked_pages,
                       derived_media_predecessor_checked_pages,derived_media_managed_input_page
                  FROM training_dataset_lifecycle
                """ + WHERE_KEY)) {
            bindKey(query, key, 1);
            try (var rows = query.executeQuery()) {
                if (!rows.next()) throw unavailable();
                long revision = rows.getLong(1);
                if (rows.wasNull()) return null;
                return new DatasetDerivedMediaAuthority(revision, rows.getString(2), rows.getLong(3),
                        roster.inputCount(), roster.predecessorCount(), rows.getInt(4), rows.getInt(5), rows.getInt(6));
            }
        }
    }

    private static String marker(DatasetDerivedMediaAuthority current) {
        return current.revision() + ":" + current.subjectSha256() + ":" + current.generation();
    }

    private static long revision(Connection connection) throws SQLException {
        try (var query = connection.createStatement();
                var rows = query.executeQuery("SELECT revision FROM pangrova_authorization_revision WHERE singleton")) {
            if (!rows.next()) throw unavailable();
            return rows.getLong(1);
        }
    }

    private static void mark(Connection connection, String name, String value) throws SQLException {
        try (var query = connection.prepareStatement("SELECT set_config(?,?,TRUE)")) {
            query.setString(1, name);
            query.setString(2, value);
            query.execute();
        }
    }

    static final class AuthorityUnavailable extends IllegalStateException {
        private AuthorityUnavailable() {
            super("Derived media requires all original current paged source authorities");
        }
    }

    private static AuthorityUnavailable unavailable() {
        return new AuthorityUnavailable();
    }
}
