package org.pangrova.connector.iceberg;

import com.google.protobuf.ByteString;
import org.pangrova.common.text.Utf8Order;
import org.pangrova.protocol.storage.ObjectRevisionCodec;
import org.pangrova.protocol.v2.DeleteFileDetail;
import org.pangrova.protocol.v2.DeleteFileType;
import org.pangrova.protocol.v2.IcebergEqualityDependency;
import org.pangrova.protocol.v2.IcebergEqualityPhysicalField;

import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;

/** Encodes already verified private candidates. This never issues a split or qualifies a storage route. */
final class IcebergRetainedEqualityWire {
    private IcebergRetainedEqualityWire() {}

    static List<DeleteFileDetail> dependencies(IcebergRetainedEqualityInputs candidate) {
        var base = candidate.data().revision();
        var names = new HashSet<String>();
        return candidate.deletes().stream()
                .sorted((left, right) -> Utf8Order.compareUnsigned(left.receipt().uri(), right.receipt().uri()))
                .map(delete -> {
                    var receipt = delete.receipt();
                    var revision = receipt.revision();
                    if (revision.provider() != base.provider()
                            || !revision.scopeSha256().equals(base.scopeSha256())
                            || receipt.uri().equals(candidate.data().uri()) || !names.add(receipt.uri())) {
                        throw new IllegalArgumentException("Iceberg delete dependency differs from its retained scope");
                    }
                    return detail(delete);
                })
                .toList();
    }

    private static DeleteFileDetail detail(IcebergRetainedEqualityInputs.DeleteInput delete) {
        var receipt = delete.receipt();
        var revision = receipt.revision();
        var witness = IcebergEqualityDependency.newBuilder()
                .setOriginalRevision(ObjectRevisionCodec.encode(revision))
                .setContentSha256(ByteString.copyFrom(HexFormat.of().parseHex(receipt.sha256())));
        var detail = DeleteFileDetail.newBuilder().setOpaqueLocation(receipt.uri())
                .setDeleteType(DeleteFileType.DELETE_FILE_TYPE_EQUALITY)
                .setRecordCount(delete.records()).setFileSize(revision.sizeBytes())
                .setDataSequenceNumber(delete.dataSequence());
        for (var field : delete.fields()) {
            detail.addEqualityFieldIds(field.id()).addEqualityFields(field.dataColumn());
            witness.addFields(IcebergEqualityPhysicalField.newBuilder().setFieldId(field.id())
                    .setDataColumn(field.dataColumn()).setDeleteColumn(field.deleteColumn()));
        }
        return detail.setEqualityDependency(witness).build();
    }
}
