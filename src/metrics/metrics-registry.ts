import { monitorEventLoopDelay, type IntervalHistogram } from "node:perf_hooks";
import type { UploadRegistry } from "../uploads/upload-registry.js";

export class MetricsRegistry {
  private readonly eventLoopDelay: IntervalHistogram;
  private readonly startedAt = Date.now();

  constructor(private readonly uploads: UploadRegistry) {
    this.eventLoopDelay = monitorEventLoopDelay({ resolution: 20 });
    this.eventLoopDelay.enable();
  }

  snapshot(): Record<string, unknown> {
    const uploads = this.uploads.list();
    const memory = process.memoryUsage();
    const delayMean = this.eventLoopDelay.mean / 1_000_000;

    return {
      uptimeSeconds: (Date.now() - this.startedAt) / 1000,
      eventLoopLagMs: Number.isFinite(delayMean) ? delayMean : 0,
      memory: {
        rssBytes: memory.rss,
        heapUsedBytes: memory.heapUsed,
        externalBytes: memory.external,
      },
      uploads: {
        active: uploads.filter(({ status }) => status === "receiving").length,
        completed: uploads.filter(({ status }) => status === "completed").length,
        failed: uploads.filter(({ status }) => status === "failed").length,
        cancelled: uploads.filter(({ status }) => status === "cancelled").length,
        bytesReceived: uploads.reduce((total, upload) => total + upload.bytesReceived, 0),
      },
    };
  }

  prometheus(): string {
    const snapshot = this.snapshot() as {
      uptimeSeconds: number;
      eventLoopLagMs: number;
      memory: Record<string, number>;
      uploads: Record<string, number>;
    };

    return [
      "# TYPE byteflow_uptime_seconds gauge",
      `byteflow_uptime_seconds ${snapshot.uptimeSeconds}`,
      "# TYPE byteflow_event_loop_lag_milliseconds gauge",
      `byteflow_event_loop_lag_milliseconds ${snapshot.eventLoopLagMs}`,
      "# TYPE byteflow_memory_bytes gauge",
      `byteflow_memory_bytes{kind=\"rss\"} ${snapshot.memory.rssBytes}`,
      `byteflow_memory_bytes{kind=\"heap_used\"} ${snapshot.memory.heapUsedBytes}`,
      `byteflow_memory_bytes{kind=\"external\"} ${snapshot.memory.externalBytes}`,
      "# TYPE byteflow_uploads gauge",
      `byteflow_uploads{status=\"active\"} ${snapshot.uploads.active}`,
      `byteflow_uploads{status=\"completed\"} ${snapshot.uploads.completed}`,
      `byteflow_uploads{status=\"failed\"} ${snapshot.uploads.failed}`,
      `byteflow_uploads{status=\"cancelled\"} ${snapshot.uploads.cancelled}`,
      "# TYPE byteflow_uploaded_bytes_total counter",
      `byteflow_uploaded_bytes_total ${snapshot.uploads.bytesReceived}`,
      "",
    ].join("\n");
  }

  close(): void {
    this.eventLoopDelay.disable();
  }
}
