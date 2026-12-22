package org.pangrova.ai.control.feature;

import com.fasterxml.jackson.annotation.JsonInclude;
import org.pangrova.common.crypto.Sha256Digests;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

/** Append-only human annotation review metadata. Labels remain in the independently authorized source. */
public final class DatasetExternalMediaAnnotation {
    private static final int MAX_MEMBER_ID_BYTES = 128;

    private DatasetExternalMediaAnnotation() {}

    /** An explicit human action, never an inference or automatic approval. */
    public enum Action {
        SUBMIT,
        APPROVE,
        REJECT,
        WITHDRAW
    }

    /** The exact sample and taxonomy to which a single review revision applies. */
    public record Target(String manifestSha256, String mediaRootSha256, String memberId, long offset,
            long length, String taxonomySha256) {
        public Target {
            Sha256Digests.requireSha256(manifestSha256, "annotation Dataset release");
            Sha256Digests.requireSha256(mediaRootSha256, "annotation media root");
            Sha256Digests.requireSha256(taxonomySha256, "annotation taxonomy version");
            if (memberId == null || memberId.isBlank() || memberId.indexOf(0) >= 0
                    || !StandardCharsets.UTF_8.newEncoder().canEncode(memberId)
                    || memberId.getBytes(StandardCharsets.UTF_8).length > MAX_MEMBER_ID_BYTES
                    || offset < 0 || length <= 0 || length > Long.MAX_VALUE - offset) {
                throw new IllegalArgumentException("Invalid exact annotation target");
            }
        }

        /** Reconciles the absolute byte range with the authorized original sample extent. */
        public void requireMember(DatasetExternalMediaManifest.Member member) {
            if (!memberId.equals(member.memberId()) || offset < member.offset() || length > member.length()
                    || offset - member.offset() > member.length() - length) {
                throw new IllegalArgumentException("Annotation target is outside the exact published sample");
            }
        }
    }

    /** Global replay ID within one release, one original annotation ID and an exact optimistic predecessor. */
    public record Command(UUID eventId, UUID annotationId, UUID predecessor, Action action, Target target,
            String annotationSha256, @JsonInclude(JsonInclude.Include.NON_NULL) UUID withdrawalOf) {
        public Command(UUID eventId, UUID annotationId, UUID predecessor, Action action, Target target,
                String annotationSha256) {
            this(eventId, annotationId, predecessor, action, target, annotationSha256, null);
        }

        public Command {
            Objects.requireNonNull(eventId, "annotation event ID is required");
            Objects.requireNonNull(annotationId, "annotation ID is required");
            Objects.requireNonNull(action, "annotation action is required");
            Objects.requireNonNull(target, "annotation target is required");
            Sha256Digests.requireSha256(annotationSha256, "annotation revision checksum");
            if (withdrawalOf != null && (action != Action.WITHDRAW || withdrawalOf.equals(eventId)
                    || withdrawalOf.equals(predecessor))) {
                throw new IllegalArgumentException("An explicit withdrawal must name a historical approval");
            }
            if (eventId.equals(predecessor) || (predecessor == null && action != Action.SUBMIT)) {
                throw new IllegalArgumentException("Annotation transition requires a different exact predecessor");
            }
        }

        /** Validates a transition against its serialized current predecessor and authenticated human actor. */
        public void requireTransition(Event previous, String actor) {
            requireActor(actor);
            if (previous == null) {
                if (predecessor != null || action != Action.SUBMIT) {
                    throw new IllegalArgumentException("An initial annotation action must submit a revision");
                }
                return;
            }
            var prior = previous.command();
            if (!prior.eventId().equals(predecessor) || !prior.annotationId().equals(annotationId)
                    || !prior.target().equals(target)) {
                throw new IllegalArgumentException("Annotation transition differs from its original review target");
            }
            // The serialized store separately resolves and checks any historical target.
            if (withdrawalOf == null) {
                requireLinearTransition(previous, actor, prior);
            }
        }

        private void requireLinearTransition(Event previous, String actor, Command prior) {
            if (action == Action.SUBMIT) {
                if (prior.action() != Action.REJECT && prior.action() != Action.WITHDRAW
                        && prior.action() != Action.APPROVE) {
                    throw new IllegalArgumentException("A pending annotation revision must first be decided");
                }
                if (annotationSha256.equals(prior.annotationSha256())) {
                    throw new IllegalArgumentException("A new annotation revision requires distinct content");
                }
            } else {
                if (!annotationSha256.equals(prior.annotationSha256())) {
                    throw new IllegalArgumentException("Review decision differs from the exact annotation revision");
                }
                boolean valid = switch (action) {
                    case APPROVE, REJECT -> prior.action() == Action.SUBMIT && !actor.equals(previous.actor());
                    case WITHDRAW -> prior.action() == Action.APPROVE;
                    case SUBMIT -> false;
                };
                if (!valid) {
                    throw new IllegalArgumentException("Invalid or non-independent annotation review transition");
                }
            }
        }

        /** Verifies that targeted withdrawal concerns one exact historical approval in this review. */
        public void requireHistoricalApproval(Event approval) {
            var approved = Objects.requireNonNull(approval).command();
            if (withdrawalOf == null || !withdrawalOf.equals(approved.eventId())
                    || approved.action() != Action.APPROVE || !annotationId.equals(approved.annotationId())
                    || !target.equals(approved.target()) || !annotationSha256.equals(approved.annotationSha256())) {
                throw new IllegalArgumentException("Withdrawal does not name this exact historical approval");
            }
        }
    }

    /** The store supplies the authenticated principal and records the immutable decision time. */
    public record Event(Command command, String actor, Instant recordedAt) {
        public Event {
            Objects.requireNonNull(command, "annotation command is required");
            requireActor(actor);
            Objects.requireNonNull(recordedAt, "annotation recording time is required");
        }
    }

    private static void requireActor(String actor) {
        if (actor == null || actor.isBlank() || actor.length() > 512 || actor.indexOf('\0') >= 0) {
            throw new IllegalArgumentException("Authenticated annotation principal is required");
        }
    }
}
