package com.example.kafkagateway.service;

import com.example.kafkagateway.model.GatewayMessage;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

@Service
public class FlowReportService {

    private final int partitionCount;
    private volatile RunMetrics latestRun;

    public FlowReportService(@Value("${app.partition-count}") int partitionCount) {
        this.partitionCount = partitionCount;
        this.latestRun = RunMetrics.empty(partitionCount);
    }

    public synchronized String startRun(int expectedCount) {
        String runId = UUID.randomUUID().toString();
        this.latestRun = new RunMetrics(runId, nowIso(), expectedCount, partitionCount);
        return runId;
    }

    public void recordGatewayToShortmade(GatewayMessage message, int partition) {
        withActiveRun(message, run -> {
            run.gatewayToShortmadeTotal++;
            run.gatewayToShortmadeByPartition[partition]++;
        });
    }

    public void recordGatewayToLongdo(GatewayMessage message, int partition) {
        withActiveRun(message, run -> {
            run.gatewayToLongdoTotal++;
            run.gatewayToLongdoByPartition[partition]++;
        });
    }

    public void recordShortmadeToLongdo(GatewayMessage message, int partition) {
        withActiveRun(message, run -> {
            run.shortmadeToLongdoTotal++;
            run.shortmadeToLongdoByPartition[partition]++;
        });
    }

    public void recordLongdoConsumed(GatewayMessage message, int partition) {
        withActiveRun(message, run -> {
            run.longdoConsumedTotal++;
            run.longdoConsumedByPartition[partition]++;
            if (run.completedAt == null && run.longdoConsumedTotal >= run.expectedCount) {
                run.completedAt = nowIso();
            }
        });
    }

    public ReportSnapshot latestSnapshot() {
        RunMetrics run = latestRun;
        synchronized (run) {
            List<PartitionRow> partitionRows = new ArrayList<>();
            for (int i = 0; i < run.partitionCount; i++) {
                partitionRows.add(new PartitionRow(
                        i + 1,
                        run.gatewayToShortmadeByPartition[i],
                        run.shortmadeToLongdoByPartition[i],
                        run.gatewayToLongdoByPartition[i],
                        run.longdoConsumedByPartition[i]
                ));
            }

            return new ReportSnapshot(
                    run.runId,
                    run.startedAt,
                    run.completedAt,
                    run.expectedCount,
                    new Totals(
                            run.gatewayToShortmadeTotal,
                            run.shortmadeToLongdoTotal,
                            run.gatewayToLongdoTotal,
                            run.longdoConsumedTotal
                    ),
                    partitionRows,
                    run.completedAt == null ? "IN_PROGRESS" : "COMPLETED"
            );
        }
    }

    private void withActiveRun(GatewayMessage message, RunUpdater updater) {
        if (message.getRunId() == null) {
            return;
        }

        RunMetrics run = latestRun;
        if (!message.getRunId().equals(run.runId)) {
            return;
        }

        synchronized (run) {
            updater.update(run);
        }
    }

    private static String nowIso() {
        return java.time.Instant.now().toString();
    }

    private interface RunUpdater {
        void update(RunMetrics run);
    }

    public record Totals(
            int gatewayToShortmade,
            int shortmadeToLongdo,
            int gatewayToLongdo,
            int longdoConsumed) {
    }

    public record PartitionRow(
            int partitionId,
            int gatewayToShortmade,
            int shortmadeToLongdo,
            int gatewayToLongdo,
            int longdoConsumed) {
    }

    public record ReportSnapshot(
            String runId,
            String startedAt,
            String completedAt,
            int expectedCount,
            Totals totals,
            List<PartitionRow> partitions,
            String status) {
    }

    private static final class RunMetrics {
        private final String runId;
        private final String startedAt;
        private String completedAt;
        private final int expectedCount;
        private final int partitionCount;

        private int gatewayToShortmadeTotal;
        private int shortmadeToLongdoTotal;
        private int gatewayToLongdoTotal;
        private int longdoConsumedTotal;

        private final int[] gatewayToShortmadeByPartition;
        private final int[] shortmadeToLongdoByPartition;
        private final int[] gatewayToLongdoByPartition;
        private final int[] longdoConsumedByPartition;

        private RunMetrics(String runId, String startedAt, int expectedCount, int partitionCount) {
            this.runId = runId;
            this.startedAt = startedAt;
            this.expectedCount = expectedCount;
            this.partitionCount = partitionCount;
            this.gatewayToShortmadeByPartition = new int[partitionCount];
            this.shortmadeToLongdoByPartition = new int[partitionCount];
            this.gatewayToLongdoByPartition = new int[partitionCount];
            this.longdoConsumedByPartition = new int[partitionCount];
        }

        static RunMetrics empty(int partitionCount) {
            return new RunMetrics("N/A", nowIso(), 0, partitionCount);
        }
    }
}
