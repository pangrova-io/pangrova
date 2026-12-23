package org.pangrova.streaming.worker;

import org.pangrova.protocol.v2.CdcEventTime;
import org.pangrova.protocol.v2.CdcEventTimeReport;
import org.pangrova.protocol.v2.CdcRangeEventTime;
import org.pangrova.protocol.v2.CdcSourceRange;
import org.pangrova.streaming.cdc.CdcRangeIngestResult;

import java.time.Instant;

/** Encodes exactly the fully staged CDC result observed by the actual Worker reader. */
final class CdcWorkerEventTimeReport {
    private CdcWorkerEventTimeReport() {}

    static CdcEventTimeReport from(CdcRangeIngestResult result) {
        var observation = result.eventTimeEvidence();
        var source = result.observedPhysicalSource();
        var report = CdcEventTimeReport.newBuilder().setSourceProvider(source.provider())
                .setSourceIncarnation(source.incarnation()).setFormatId(observation.sourceFormat());
        for (var evidence : observation.ranges()) {
            var range = evidence.range();
            var entry = CdcRangeEventTime.newBuilder()
                    .setRange(CdcSourceRange.newBuilder().setTopic(range.topic()).setPartition(range.partition())
                            .setStartOffset(range.startOffset()).setEndOffset(range.endOffset()))
                    .setConsumedRecords(evidence.consumedRecords()).setControlRecords(evidence.controlRecords())
                    .setDecodedEnvelopes(evidence.decodedEnvelopes())
                    .setMissingEventTimes(evidence.missingEventTimes());
            evidence.earliest().map(CdcWorkerEventTimeReport::timestamp).ifPresent(entry::setEarliest);
            evidence.latest().map(CdcWorkerEventTimeReport::timestamp).ifPresent(entry::setLatest);
            report.addRanges(entry);
        }
        return report.build();
    }

    private static CdcEventTime timestamp(Instant time) {
        return CdcEventTime.newBuilder().setEpochSeconds(time.getEpochSecond()).setNano(time.getNano()).build();
    }
}
