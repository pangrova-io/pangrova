package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.ai.control.feature.DatasetDerivedMediaAuthority;
import org.pangrova.ai.control.feature.DatasetDerivedMediaAuthority.Cursor;
import org.pangrova.ai.control.feature.DatasetDerivedMediaAuthority.Role;
import org.pangrova.ai.control.feature.DatasetDerivedMediaOutput;
import org.pangrova.ai.control.feature.DatasetExternalMediaManifest;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.ReadRequest;
import org.pangrova.metastore.client.TrainingMediaRelease.Input;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.server.coordinator.bootstrap.MetaDatasetLifecycle.Edit;

import java.time.Instant;
import java.util.List;
import java.util.Optional;

import static org.pangrova.server.coordinator.bootstrap.MetaDatasetLifecycle.definition;
import static org.pangrova.server.coordinator.bootstrap.MetaDatasetLifecycle.require;

/** All paged witnesses are scoped to one subject, authority revision and immutable recipe. */
final class DatasetDerivedSources {
    private DatasetDerivedSources() {}

    private static List<Input> inputs(Edit edit) {
        var result = DatasetMediaLineage.inputs(edit.tenant(), definition(edit));
        require(!result.isEmpty());
        return result;
    }

    private static Edit original(Edit target, Input edge, boolean data, Instant now) {
        var call = target.call();
        var observed = call.client().find(edge.key(), call.deadline(), call.workflow()).orElseThrow();
        var release = observed.row().control().publication().orElseThrow();
        var result = Edit.of(call, observed);
        require(!edge.key().equals(target.before().row().key()) && result.ledger().phase == DatasetLedger.Phase.SNAPSHOT
                && observed.authorizationRevision() == target.before().authorizationRevision()
                && release.release().equals(edge.release()) && release.approved().containsAll(edge.required())
                && java.util.Collections.disjoint(release.withdrawn(), edge.required())
                && result.definition().retentionUntil().isAfter(now)
                && (!data || observed.lineageAvailable()
                && !result.definition().retentionUntil().isBefore(target.definition().retentionUntil())));
        return result;
    }

    static DatasetDerivedMediaAuthority begin(Edit edit, String subject, Instant now) {
        var edges = inputs(edit);
        int input = original(edit, edges.get(0), true, now).ledger().paged.proofs.size();
        int prior = edges.size() == 1 ? 0 : original(edit, edges.get(1), false, now).ledger().paged.proofs.size();
        require(input + prior > 0);
        var old = edit.ledger().derived;
        long revision = edit.before().authorizationRevision();
        if (old != null && old.revision() == revision && old.subjectSha256().equals(subject)) {
            require(old.inputPages() == input && old.predecessorPages() == prior);
            return old;
        }
        edit.ledger().derived = new DatasetDerivedMediaAuthority(revision, subject,
                old == null ? 1 : Math.incrementExact(old.generation()), input, prior, 0, 0, -1);
        edit.commit();
        return edit.ledger().derived;
    }

    static DatasetDerivedMediaAuthority record(Edit edit, DatasetDerivedMediaAuthority witness, Cursor cursor,
            Instant now) {
        require(witness.equals(edit.ledger().derived) && witness.next().equals(cursor)
                && witness.revision() == edit.before().authorizationRevision());
        boolean input = cursor.role() == Role.INPUT;
        var parent = original(edit, inputs(edit).get(input ? 0 : 1), input, now);
        var pages = parent.ledger().paged;
        require(pages.root != null && pages.proofs.size() == (input ? witness.inputPages() : witness.predecessorPages()));
        MetaDatasetLifecycle.checkPage(parent, cursor.ordinal());
        edit.ledger().derived = new DatasetDerivedMediaAuthority(witness.revision(), witness.subjectSha256(),
                witness.generation(), witness.inputPages(), witness.predecessorPages(),
                witness.inputChecked() + (input ? 1 : 0), witness.predecessorChecked() + (input ? 0 : 1),
                witness.managedInputPage());
        edit.commit();
        return edit.ledger().derived;
    }

    static void complete(Edit edit, DatasetDerivedMediaAuthority witness) {
        require(witness.complete() && witness.equals(edit.ledger().derived)
                && witness.revision() == edit.before().authorizationRevision());
    }

    static void published(Edit edit, String subject, DatasetDerivedMediaAuthority witness, Instant now) {
        complete(edit, witness);
        require(witness.subjectSha256().equals(subject) && edit.before().lineageAvailable()
                && edit.ledger().phase == DatasetLedger.Phase.SNAPSHOT && edit.definition().retentionUntil().isAfter(now));
    }

    static void requireAuthority(Edit edit, boolean authorized) {
        if (!authorized && definition(edit).has("external_media_derivation")) {
            throw new org.pangrova.security.api.exception.AuthorizationDeniedException(
                    "Derived Dataset access requires its original retained media lineage and approvals");
        }
    }

    static boolean bound(Edit edit, ReadRequest request) {
        var witness = edit.ledger().derived;
        if (witness == null) return request.derivedReadBinding().isEmpty();
        return witness.complete() && witness.revision() == edit.before().authorizationRevision()
                && request.derivedReadBinding().filter(DatasetDerivedMediaAuthority.DerivedMediaReadIdentity.of(witness)::equals)
                .isPresent();
    }

    static void qualify(Edit edit, ReadRequest request, UserIdentity subject, DatasetDerivedMediaAuthority witness,
            Instant now) {
        published(edit, DatasetDerivedMediaAuthority.subjectSha256(subject), witness, now);
        require(request.principal().equals(subject.principal()) && bound(edit, request)
                && request.expiresAt().isAfter(now) && !request.expiresAt().isAfter(edit.definition().retentionUntil())
                && request.columns().equals(edit.definition().columns())
                && request.manifestSha256().equals(edit.ledger().snapshot.manifestSha256()));
    }

    static void inline(Edit edit, DatasetExternalMediaManifest proof, Optional<DatasetDerivedMediaAuthority> witness,
            Instant now) {
        var recipe = definition(edit).get("external_media_derivation");
        require(witness.equals(Optional.ofNullable(edit.ledger().derived)));
        if (recipe == null) {
            require(witness.isEmpty());
            return;
        }
        var edges = inputs(edit);
        var input = original(edit, edges.get(0), true, now);
        boolean paged = input.ledger().paged.root != null;
        if (edges.size() > 1) paged |= original(edit, edges.get(1), false, now).ledger().paged.root != null;
        require(paged == witness.isPresent());
        witness.ifPresent(value -> complete(edit, value));
        DatasetDerivedMediaOutput.requireProofPage(proof);
        DatasetDerivedMediaOutput.requireSchema(recipe, edit.definition().outputSchemaSha256());
        var members = recipe.required("outputMembers");
        require(members.isObject() && members.size() == proof.members().size());
        for (var member : proof.members()) {
            require(member.objectSha256().equals(members.required(member.memberId()).textValue()));
        }
    }
}
