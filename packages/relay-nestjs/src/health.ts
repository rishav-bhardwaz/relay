import { Inject, Injectable } from "@nestjs/common";
import type { OutboxStats, RelayWorker } from "@rishav-bhardwaz/relay-core";
import type { RelayModuleOptions } from "./options.js";
import { RELAY_OPTIONS, RELAY_WORKER } from "./tokens.js";

export type RelayHealthStatus = "up" | "degraded" | "down";

export interface RelayHealthReport {
  status: RelayHealthStatus;
  outbox: OutboxStats | null;
  worker: { id: string; running: boolean } | null;
  reason?: string;
}

/**
 * For a readiness or status endpoint. Lag - how long the oldest deliverable
 * message has waited - is the signal: it rises when transports fail, workers
 * die or throughput falls behind, whatever the cause.
 */
@Injectable()
export class RelayHealth {
  constructor(
    @Inject(RELAY_OPTIONS) private readonly options: RelayModuleOptions,
    @Inject(RELAY_WORKER) private readonly worker: RelayWorker | null,
  ) {}

  async check(): Promise<RelayHealthReport> {
    const worker = this.worker ? { id: this.worker.id, running: this.worker.running } : null;
    let outbox: OutboxStats;
    try {
      outbox = await this.options.store.stats();
    } catch (error) {
      return {
        status: "down",
        outbox: null,
        worker,
        reason: `outbox unreachable: ${String(error)}`,
      };
    }
    const degraded = this.options.health?.degradedLagSeconds ?? 60;
    const down = this.options.health?.downLagSeconds ?? 600;
    const lag = outbox.oldestPendingSeconds;
    if (worker && !worker.running)
      return { status: "down", outbox, worker, reason: "worker stopped" };
    if (lag >= down)
      return { status: "down", outbox, worker, reason: `outbox lag ${Math.round(lag)}s` };
    if (lag >= degraded)
      return { status: "degraded", outbox, worker, reason: `outbox lag ${Math.round(lag)}s` };
    return { status: "up", outbox, worker };
  }
}
