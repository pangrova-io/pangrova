package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.ai.control.feature.DatasetPhysicalBundle;
import org.pangrova.ai.control.feature.DatasetPhysicalManifest;
import org.pangrova.ai.control.feature.DatasetPhysicalManifest.Header;
import org.pangrova.ai.control.feature.DatasetPhysicalManifest.LocatedPage;
import org.pangrova.ai.control.feature.DatasetPhysicalManifest.Members;
import org.pangrova.ai.control.feature.DatasetPhysicalManifest.Pages;
import org.pangrova.ai.control.feature.DatasetPhysicalManifest.Store;
import org.pangrova.ai.control.feature.DatasetPhysicalSourceVector;
import org.pangrova.ai.control.feature.DatasetRealtimeHistorySelector;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Intent;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Key;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.filesystem.api.object.ReservedObjectTransfer;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.security.codec.authorization.DeferredAuthorizationScopeCodec;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Supplier;

import static org.pangrova.server.coordinator.bootstrap.MetaDatasetLifecycle.require;

/** The one published Dataset revision owns physical admission. Provider bytes are never a standalone authority. */
record MetaDatasetPhysicalStore(MetaDatasetLifecycle lifecycle, Supplier<MetaSourceObjects> objects,
        Optional<DatasetPhysicalSourceVector> vector) implements Store {
    @Override public Store forSourceVector(DatasetPhysicalSourceVector selected) {
        if (vector.isPresent()) throw new IllegalArgumentException("Nested physical source vector");
        return new MetaDatasetPhysicalStore(lifecycle, objects, Optional.of(selected));
    }

    private MetaDatasetLifecycle.Edit select(Key key, Intent owner, Instant now) {
        var call = lifecycle.operation();
        var physical = call.client().findPhysical(MetaTrainingDatasets.wireKey(key), call.deadline(), call.workflow())
                .orElseThrow(() -> new IllegalStateException("Physical Dataset version does not exist"));
        var edit = MetaDatasetLifecycle.Edit.of(call, physical);
        require(edit.before().physicalReadAuthorized() && edit.ledger().phase == DatasetLedger.Phase.SNAPSHOT
                && edit.document().logical().ownerPrincipal().equals(owner.principal()));
        edit.live(owner, now);
        if (vector.isPresent()) {
            var supplied = vector.orElseThrow();
            var actual = DatasetPhysicalSourceVector.from(edit.current(), edit.document().logical(),
                    MetaTrainingDatasets.sourceHolds(edit.before().row()), supplied.scopes(),
                    DeferredAuthorizationScopeCodec.sha256(owner.authorizationScope()));
            require(actual.equals(supplied));
        } else {
            require(!edit.definition().publicSnapshotVector());
        }
        return edit;
    }

    private static DatasetPhysicalManifest.MemberVerifier verifier(MetaDatasetLifecycle.Edit edit, String scope,
            Optional<DatasetPhysicalSourceVector> vector) {
        if (vector.isPresent()) {
            require(vector.orElseThrow().sha256().equals(scope));
            return new DatasetPhysicalManifest.MemberVerifier(edit.current(), vector.orElseThrow());
        }
        var history = DatasetRealtimeHistorySelector.fromDefinition(edit.document().logical());
        if (history.isPresent()) {
            require(edit.document().holds().size() == 1 && history.orElseThrow().exactScopeSha256().equals(scope));
            return new DatasetPhysicalManifest.MemberVerifier(edit.current(), scope, history.orElseThrow(),
                    edit.document().holds().get(0));
        }
        return new DatasetPhysicalManifest.MemberVerifier(edit.current(), scope);
    }

    private MetaDatasetPhysicalReceipt receipt(MetaDatasetLifecycle.Edit edit) {
        var value = edit.ledger().physical;
        if (value != null) {
            require(value.vector() == vector.isPresent() && value.root().header().logicalManifestSha256()
                    .equals(edit.current().snapshot().orElseThrow().manifestSha256()));
            verifier(edit, value.root().header().storageScopeSha256(), vector);
        }
        return value;
    }

    @Override public Optional<Header> find(Key key, Intent intent, Instant now) {
        var value = receipt(select(key, intent, now));
        if (value == null || value.state() != MetaDatasetPhysicalReceipt.State.SEALED) return Optional.empty();
        value.committed(key);
        return Optional.of(value.root().header());
    }

    private MetaSourceObjects route() {
        var value = objects.get();
        if (value == null) throw new IllegalStateException("Physical Dataset requires an exact object storage route");
        return value;
    }

    @Override public Header seal(Key key, Intent intent, Header header, Pages pages, Instant now) {
        var initial = select(key, intent, now);
        var current = receipt(initial);
        if (current != null) {
            require(current.root().header().equals(header) && current.state() == MetaDatasetPhysicalReceipt.State.SEALED);
        }
        var verified = vector.map(v -> new DatasetPhysicalManifest.Verification(header, initial.current(), v))
                .orElseGet(() -> new DatasetPhysicalManifest.Verification(header, initial.current(),
                        initial.document().logical().normalizedPlanSha256()));
        return build(key, intent, header.storageScopeSha256(), clockAt(now), members -> {
            pages.visit(page -> {
                verified.accept(page);
                page.members().forEach(members);
            });
            verified.finish();
        }, Optional.of(header));
    }

    private static Clock clockAt(Instant cut) {
        return Clock.offset(Clock.systemUTC(), Duration.between(Instant.now(), cut));
    }

    @Override public Header sealMembers(Key key, Intent intent, String scope, Members members, Clock clock) {
        return build(key, intent, scope, clock, members, Optional.empty());
    }

    private Header build(Key key, Intent intent, String scope, Clock clock, Members members, Optional<Header> expected) {
        var initial = select(key, intent, clock.instant());
        var active = receipt(initial);
        if (active != null && expected.isEmpty()) return resumePrepared(key, intent, scope, clock).orElseThrow();
        var route = route();
        var access = route.provider().accessor(route.location().profile());
        var checker = verifier(initial, scope, vector);
        boolean originalTensor = active == null && vector.isEmpty()
                && org.pangrova.coordinator.feature.TrainingDatasetStatementService.ossTensorSnapshot(
                        initial.definition(), initial.document().logical());
        var tensor = originalTensor ? MetaLanceDatasetOriginal.open(initial, scope) : null;
        try (var bundle = new DatasetPhysicalBundle(initial.current(), initial.document().logical().normalizedPlanSha256(),
                scope, vector.isPresent(), checker)) {
            members.visit(member -> {
                var locator = bundle.addVerified(member);
                if (tensor != null) tensor.accept(locator);
            });
            var root = bundle.freeze();
            if (tensor != null) tensor.finish(root.header());
            require(expected.map(root.header()::equals).orElse(true));
            var edit = select(key, intent, clock.instant());
            require(edit.before().authorizationRevision() == initial.before().authorizationRevision());
            var existing = receipt(edit);
            if (existing != null) {
                require(root.equals(existing.root()));
                return resumePrepared(key, intent, scope, clock).orElseThrow();
            }
            UUID id = UUID.randomUUID();
            String path = "dataset-physical/" + Sha256Digests.sha256Hex(edit.tenant()) + "/" + id + ".bundle";
            var original = ReservedObjectTransfer.preflight(access, route.location(), path, root.bytes(), root.checksum());
            var started = new MetaDatasetPhysicalReceipt(MetaDatasetPhysicalReceipt.State.STARTED, id, path,
                    original.target(), root, null, vector.isPresent());
            edit.ledger().physical = started;
            edit.commit();
            try (var body = bundle.open()) {
                var issued = select(key, intent, clock.instant());
                require(started.equals(receipt(issued)));
                var revision = ReservedObjectTransfer.putOriginal(access, route.location(), path,
                        original.target(), body, "application/octet-stream",
                        Duration.ofNanos(issued.call().workflow().remainingNanos()));
                var ack = started.acknowledge(revision);
                // ACK is an observation of the actual returned version, never a latest-location guess.
                var owner = select(key, intent, clock.instant());
                require(started.equals(receipt(owner)));
                owner.ledger().physical = ack;
                owner.commit();
            }
            return resumePrepared(key, intent, scope, clock).orElseThrow();
        } catch (IOException failure) {
            throw new UncheckedIOException(failure);
        }
    }

    @Override public Optional<Header> resumePrepared(Key key, Intent intent, String scope, Clock clock) {
        var initial = select(key, intent, clock.instant());
        var value = receipt(initial);
        if (value == null) return Optional.empty();
        require(value.root().header().storageScopeSha256().equals(scope));
        if (value.state() == MetaDatasetPhysicalReceipt.State.STARTED) {
            throw new IllegalStateException("Dataset upload started without a durable original ACK; cannot repeat PUT");
        }
        if (value.state() == MetaDatasetPhysicalReceipt.State.ACKNOWLEDGED) {
            var limit = Duration.ofMinutes(5);
            var deadline = MetaCallDeadline.absoluteAfter(limit);
            Runnable current = () -> {
                var cut = select(key, intent, clock.instant());
                require(cut.before().authorizationRevision() == initial.before().authorizationRevision()
                        && value.equals(receipt(cut)));
            };
            try (var reads = new MetaDatasetPhysicalReads(route(), value, current, MetaCallDeadline.start(deadline, limit))) {
                reads.verify();
            } catch (IOException failure) {
                throw new UncheckedIOException(failure);
            }
            var edit = select(key, intent, clock.instant());
            var observed = receipt(edit);
            if (value.equals(observed)) {
                edit.ledger().physical = value.seal();
                edit.commit();
            } else {
                require(value.seal().equals(observed));
            }
        }
        return find(key, intent, clock.instant());
    }

    @Override public Optional<LocatedPage> page(Key key, Intent intent, String plan, String after, Instant now) {
        return locate(key, intent, plan, after, true, now);
    }

    @Override public Optional<LocatedPage> pageContaining(Key key, Intent intent, String plan, String member,
            Instant now) {
        return locate(key, intent, plan, member, false, now);
    }

    private Optional<LocatedPage> locate(Key key, Intent intent, String plan, String member, boolean successor,
            Instant now) {
        var clock = clockAt(now);
        var initial = select(key, intent, clock.instant());
        var value = receipt(initial);
        if (value == null || value.state() != MetaDatasetPhysicalReceipt.State.SEALED
                || !value.root().header().planSha256().equals(plan)) return Optional.empty();
        value.committed(key);
        Runnable current = () -> {
            var checked = select(key, intent, clock.instant());
            require(checked.before().authorizationRevision() == initial.before().authorizationRevision()
                    && value.equals(receipt(checked)));
            initial.call().workflow().requireLive();
        };
        try (var reads = new MetaDatasetPhysicalReads(route(), value, current, initial.call().workflow())) {
            var selected = DatasetPhysicalBundle.locate(value.root(), member, successor, reads::range);
            var verifier = verifier(initial, value.root().header().storageScopeSha256(), vector);
            selected.ifPresent(page -> page.page().members().forEach(verifier::verify));
            current.run();
            return selected;
        } catch (IOException failure) {
            throw new UncheckedIOException(failure);
        }
    }
}
