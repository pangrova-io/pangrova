package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.metastore.client.TrainingDatasetClient.Key;
import org.pangrova.metastore.client.codec.MetaWireCodec;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

import static org.pangrova.metastore.client.SourceAuthorityChecks.invalid;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.text;
import static org.pangrova.metastore.client.TrainingDatasetClient.string;

/** The publication and its exact review witnesses are part of the same version CAS as the media pins. */
@Internal
public record TrainingMediaRelease(ByteString release, List<ByteString> approved, List<ByteString> withdrawn,
        List<Input> inputs) {
    private static final String INVALID = "Invalid Dataset media lineage";

    public record Input(Key key, ByteString release, List<ByteString> required) {
        public Input {
            java.util.Objects.requireNonNull(key);
            release = digest(release);
            required = TrainingDatasetClient.Control.revisions(required);
        }
    }

    public TrainingMediaRelease {
        release = digest(release);
        approved = TrainingDatasetClient.Control.revisions(approved);
        withdrawn = TrainingDatasetClient.Control.revisions(withdrawn);
        inputs = List.copyOf(inputs);
        if (!approved.containsAll(withdrawn) || inputs.size() > 2
                || inputs.size() == 2 && !inputs.get(1).required().isEmpty()) throw invalid(INVALID);
    }

    private static ByteString digest(ByteString value) {
        var copy = MetaWireCodec.snapshot(value);
        SourceAuthorityChecks.requireNonzeroDigest(copy.toByteArray(), INVALID);
        return copy;
    }

    void write(DataOutputStream out) throws IOException {
        release.writeTo(out);
        write(out, approved);
        write(out, withdrawn);
        out.writeByte(inputs.size());
        for (var item : inputs) {
            var key = item.key();
            for (var part : List.of(key.tenant(), key.catalog(), key.schema(), key.dataset())) {
                text(out, part, 1024);
            }
            out.writeLong(key.version());
            item.release().writeTo(out);
            write(out, item.required());
        }
    }

    private static void write(DataOutputStream out, List<ByteString> hashes) throws IOException {
        out.writeShort(hashes.size());
        for (var hash : hashes) hash.writeTo(out);
    }

    static TrainingMediaRelease read(DataInputStream in) throws IOException {
        var release = ByteString.copyFrom(in.readNBytes(32));
        var approved = hashes(in);
        var withdrawn = hashes(in);
        int count = in.readUnsignedByte();
        if (count > 2) throw invalid(INVALID);
        var inputs = new ArrayList<Input>();
        for (int i = 0; i < count; i++) {
            var key = new Key(string(in), string(in), string(in), string(in), in.readLong());
            inputs.add(new Input(key, ByteString.copyFrom(in.readNBytes(32)), hashes(in)));
        }
        return new TrainingMediaRelease(release, approved, withdrawn, inputs);
    }

    private static List<ByteString> hashes(DataInputStream in) throws IOException {
        int size = in.readUnsignedShort();
        if (size > 1024) throw invalid(INVALID);
        var values = new ArrayList<ByteString>();
        for (int i = 0; i < size; i++) values.add(ByteString.copyFrom(in.readNBytes(32)));
        return values;
    }
}
