// Repository tooling only. The pinned official protobuf runtime owns descriptor decoding.
import com.google.protobuf.DescriptorProtos.FileDescriptorSet;
import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.Message;
import com.google.protobuf.TextFormat;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.List;
import java.util.Map;

/** Lossless, deterministic human-reviewable text of the exact descriptor closure. */
public final class ProtoDescriptorManifest {
    private static final TextFormat.Printer TEXT = TextFormat.printer().escapingNonAscii(false);
    private static final TextFormat.Printer COMPACT = TEXT.emittingSingleLine(true);

    private ProtoDescriptorManifest() {}

    public static void main(String[] args) throws IOException {
        if (args.length != 2) {
            throw new IllegalArgumentException("Expected the generated descriptor and output manifest paths");
        }
        var descriptor = FileDescriptorSet.parseFrom(Files.readAllBytes(Path.of(args[0])));
        if (descriptor.getFileCount() == 0) {
            throw new IllegalArgumentException("Empty file descriptor set");
        }
        requireKnownFields(descriptor);
        // The official TextFormat printer uses field-number order and preserves repeated-field
        // order, explicit presence, nested definitions, oneofs, options and import closure.
        // Do not sort declarations or drop options, even if currently unused.
        StringBuilder rendered = new StringBuilder();
        render(descriptor, "", rendered);
        String text = rendered.toString();
        // Validate that the human-reviewable form represents the entire typed descriptor.
        var roundTrip = FileDescriptorSet.newBuilder();
        TextFormat.getParser().merge(text, roundTrip);
        if (!descriptor.equals(roundTrip.build())) {
            throw new IllegalArgumentException("Descriptor text does not preserve the exact semantic contract");
        }
        Files.writeString(Path.of(args[1]), "# Canonical FileDescriptorSet text format v1\n" + text,
                StandardCharsets.UTF_8);
    }

    /**
     * Keep descriptor hierarchy and declaration order, but print leaf declarations
     * on one line. Each field/enum value stays individually reviewable. Official
     * TextFormat handles values and the round-trip above proves losslessness.
     */
    private static void render(Message message, String indent, StringBuilder output) {
        var fields = message.getAllFields().entrySet().stream()
                .sorted(Comparator.comparingInt(entry -> entry.getKey().getNumber())).toList();
        for (Map.Entry<FieldDescriptor, Object> entry : fields) {
            var field = entry.getKey();
            if (field.getJavaType() != FieldDescriptor.JavaType.MESSAGE) {
                TEXT.printFieldToString(field, entry.getValue()).lines()
                        .forEach(line -> output.append(indent).append(line).append('\n'));
                continue;
            }
            var values = field.isRepeated() ? (List<?>) entry.getValue() : List.of(entry.getValue());
            for (Object value : values) {
                Message nested = (Message) value;
                boolean container = nested.getAllFields().keySet().stream().anyMatch(key ->
                        key.isRepeated() && key.getJavaType() == FieldDescriptor.JavaType.MESSAGE);
                output.append(indent).append(field.getName()).append(" {");
                if (container) {
                    output.append('\n');
                    render(nested, indent + "  ", output);
                    output.append(indent);
                } else if (!nested.getAllFields().isEmpty()) {
                    output.append(' ').append(COMPACT.printToString(nested).strip()).append(' ');
                }
                output.append("}\n");
            }
        }
    }

    private static void requireKnownFields(Message message) {
        if (!message.getUnknownFields().asMap().isEmpty()) {
            throw new IllegalArgumentException("Unrecognized descriptor metadata in "
                    + message.getDescriptorForType().getFullName());
        }
        for (Object value : message.getAllFields().values()) {
            if (value instanceof Message nested) {
                requireKnownFields(nested);
            } else if (value instanceof List<?> repeated) {
                for (Object item : repeated) {
                    if (item instanceof Message nested) {
                        requireKnownFields(nested);
                    }
                }
            }
        }
    }
}
