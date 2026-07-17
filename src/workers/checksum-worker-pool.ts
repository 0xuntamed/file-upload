import { availableParallelism } from "node:os";
import { Worker } from "node:worker_threads";

interface WorkerJob {
  id: number;
  filePath: string;
  resolve: (checksum: string) => void;
  reject: (error: Error) => void;
}

interface WorkerState {
  worker: Worker;
  activeJob?: WorkerJob;
}

interface WorkerMessage {
  id: number;
  checksum?: string;
  error?: string;
}

export class ChecksumWorkerPool {
  private readonly workers: WorkerState[] = [];
  private readonly queue: WorkerJob[] = [];
  private nextJobId = 1;
  private closed = false;

  constructor(size = Math.max(1, Math.min(4, availableParallelism() - 1))) {
    for (let index = 0; index < size; index += 1) this.addWorker();
  }

  run(filePath: string): Promise<string> {
    if (this.closed) return Promise.reject(new Error("Worker pool is closed."));

    return new Promise<string>((resolve, reject) => {
      this.queue.push({
        id: this.nextJobId++,
        filePath,
        resolve,
        reject,
      });
      this.dispatch();
    });
  }

  snapshot(): { size: number; busy: number; queued: number } {
    return {
      size: this.workers.length,
      busy: this.workers.filter(({ activeJob }) => activeJob !== undefined).length,
      queued: this.queue.length,
    };
  }

  async close(): Promise<void> {
    this.closed = true;
    const error = new Error("Worker pool closed before the job ran.");
    for (const job of this.queue.splice(0)) job.reject(error);
    await Promise.all(this.workers.map(({ worker }) => worker.terminate()));
    this.workers.length = 0;
  }

  private addWorker(): void {
    const state: WorkerState = {
      worker: new Worker(new URL("./checksum-worker.mjs", import.meta.url)),
    };

    state.worker.on("message", (message: WorkerMessage) => {
      const job = state.activeJob;
      if (!job || job.id !== message.id) return;

      state.activeJob = undefined;
      if (message.error) job.reject(new Error(message.error));
      else if (message.checksum) job.resolve(message.checksum);
      else job.reject(new Error("Worker returned an invalid response."));
      this.dispatch();
    });

    state.worker.on("error", (error) => {
      const workerError = error instanceof Error ? error : new Error(String(error));
      state.activeJob?.reject(workerError);
      state.activeJob = undefined;
    });

    state.worker.on("exit", (code) => {
      if (state.activeJob) {
        state.activeJob.reject(new Error(`Checksum worker exited with code ${code}.`));
        state.activeJob = undefined;
      }

      const index = this.workers.indexOf(state);
      if (index >= 0) this.workers.splice(index, 1);
      if (!this.closed) {
        this.addWorker();
        this.dispatch();
      }
    });

    this.workers.push(state);
  }

  private dispatch(): void {
    for (const state of this.workers) {
      if (state.activeJob || this.queue.length === 0) continue;

      const job = this.queue.shift();
      if (!job) return;
      state.activeJob = job;
      state.worker.postMessage({ id: job.id, filePath: job.filePath });
    }
  }
}
