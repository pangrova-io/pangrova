package org.pangrova.testing.integration.e2e.speculation;

import java.io.DataInputStream;
import java.io.IOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

/** The declaration and its verified capture selected at one authorized Meta revision. */
record ProcessPublication(UUID incarnation, long epoch, boolean suspended, long revision,
        String definitionDigest, Optional<Capture> active) {
    record Source(String catalog,String schema,String table,UUID uuid,long headRevision,UUID logicalIncarnation) {
        Source(String catalog,String schema,String table,UUID uuid,long headRevision){this(catalog,schema,table,uuid,headRevision,null);}
        Source {if((uuid==null)==(logicalIncarnation==null))throw new IllegalArgumentException("Ambiguous original source identity");}
    }

    record Capture(UUID id, String fingerprint, UUID tableUuid, String metadataLocationSha256,
            long revision, Instant publishedAt, List<Source> sources) {
        Capture {
            sources = List.copyOf(sources);
        }
    }

    Optional<UUID> generation() {
        return active.map(Capture::id);
    }

    String publishedDigest() {
        return active.orElseThrow().fingerprint();
    }

    static Optional<ProcessPublication> read(DataInputStream input) throws IOException {
        if (!input.readBoolean()) return Optional.empty();
        UUID original = UUID.fromString(input.readUTF());
        long epoch = input.readLong();
        boolean suspended = input.readBoolean();
        long revision = input.readLong();
        String generation = input.readUTF();
        String declaration = input.readUTF();
        Optional<Capture> publication = Optional.empty();
        if (!generation.isEmpty()) {
            String digest = input.readUTF();
            UUID table = UUID.fromString(input.readUTF());
            String metadata = input.readUTF();
            long published = input.readLong();
            Instant at = Instant.parse(input.readUTF());
            int count = input.readInt();
            if (count < 1 || count > 512 || published <= 0 || published > revision) {
                throw new IOException("Invalid generation capture");
            }
            var sources = new ArrayList<Source>();
            for (int i = 0; i < count; i++) {
                String catalog=input.readUTF(),schema=input.readUTF(),source=input.readUTF();
                boolean logical=input.readBoolean();var identity=UUID.fromString(input.readUTF());long head=input.readLong();
                sources.add(new Source(catalog,schema,source,logical?null:identity,head,logical?identity:null));
            }
            publication = Optional.of(new Capture(UUID.fromString(generation), digest, table, metadata,
                    published, at, sources));
        }
        return Optional.of(new ProcessPublication(original, epoch, suspended, revision, declaration, publication));
    }
}
