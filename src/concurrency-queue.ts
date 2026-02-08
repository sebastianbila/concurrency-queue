import { Mutex } from "async-mutex";
import CircuitBreaker from "opossum";
import { CircuitState } from "./enums.js";
import { CircuitBreakerError } from "./errors.js";
import type { EnqueueOptions, QueueItem, QueueOptions } from "./types.js";

export { CircuitState } from "./enums.js";
export { CircuitBreakerError } from "./errors.js";
export type {
  CircuitBreakerOptions,
  EnqueueOptions,
  QueueOptions,
} from "./types.js";

export class ConcurrencyQueue {
  private readonly concurrency: number;
  private readonly maxQueueSize: number;
  private readonly mutex = new Mutex();
  private readonly breaker: CircuitBreaker<
    [() => Promise<unknown>],
    unknown
  > | null;
  private readonly breakerResetTimeout: number;

  private readonly queue: QueueItem[] = []; // sorted: priority desc, sequence asc
  private running = 0;
  private seq = 0;

  private readonly bpWaiters: Array<() => void> = [];
  private readonly idleWaiters: Array<() => void> = [];
  private retryTimer: ReturnType<typeof setTimeout> | null = null;

  constructor(opts: QueueOptions) {
    if (opts.concurrency < 1 || !Number.isInteger(opts.concurrency)) {
      throw new Error("concurrency must be a positive integer");
    }
    this.concurrency = opts.concurrency;
    this.maxQueueSize = opts.maxQueueSize ?? 0;
    this.breakerResetTimeout = opts.circuitBreaker?.resetTimeout ?? 30_000;

    this.breaker = opts.circuitBreaker
      ? new CircuitBreaker(async (fn: () => Promise<unknown>) => fn(), {
          errorThresholdPercentage:
            opts.circuitBreaker.errorThresholdPercentage ?? 50,
          resetTimeout: this.breakerResetTimeout,
          timeout: opts.circuitBreaker.timeout ?? 10_000,
          volumeThreshold: opts.circuitBreaker.volumeThreshold ?? 10,
        })
      : null;
  }

  get pending() { return this.queue.length; }
  get active() { return this.running; }
  get size() { return this.queue.length + this.running; }

  get circuitState(): CircuitState | null {
    if (!this.breaker) return null;
    if (this.breaker.opened) return CircuitState.OPEN;
    if (this.breaker.halfOpen) return CircuitState.HALF_OPEN;
    return CircuitState.CLOSED;
  }

  enqueue<T>(task: () => Promise<T>, opts?: EnqueueOptions): Promise<T> {
    if (this.breaker?.opened) {
      return Promise.reject(new CircuitBreakerError());
    }
    if (opts?.signal?.aborted) {
      return Promise.reject(
        new DOMException("The operation was aborted.", "AbortError"),
      );
    }

    if (this.maxQueueSize > 0 && this.queue.length >= this.maxQueueSize) {
      return new Promise<void>((r) => this.bpWaiters.push(r)).then(() =>
        this.push(task, opts),
      );
    }

    return this.push(task, opts);
  }

  waitForIdle(): Promise<void> {
    if (this.running === 0 && this.queue.length === 0) {
      return Promise.resolve();
    }
    return new Promise<void>((r) => this.idleWaiters.push(r));
  }

  clear(): void {
    for (const item of this.queue.splice(0)) {
      item.reject(new Error("Queue was cleared"));
    }
    for (const w of this.bpWaiters.splice(0)) w();
    this.checkIdle();
  }

  /** Clears queue and cancels timers. Active tasks finish naturally. */
  dispose(): void {
    if (this.retryTimer) clearTimeout(this.retryTimer);
    this.retryTimer = null;
    this.clear();
  }

  private push<T>(
    task: () => Promise<T>,
    opts: EnqueueOptions | undefined,
  ): Promise<T> {
    return new Promise<T>((resolve, reject) => {
      const item: QueueItem<T> = {
        task,
        priority: opts?.priority ?? 0,
        sequence: this.seq++,
        resolve,
        reject,
        signal: opts?.signal,
      };

      if (opts?.signal) {
        opts.signal.addEventListener(
          "abort",
          () => {
            const idx = this.queue.indexOf(item as QueueItem);
            if (idx !== -1) {
              this.queue.splice(idx, 1);
              reject(
                new DOMException("The operation was aborted.", "AbortError"),
              );
              this.releaseBp();
            }
          },
          { once: true },
        );
      }

      this.insertSorted(item as QueueItem);
      void this.drain();
    });
  }

  /** Binary search insert — priority desc, FIFO within same priority. */
  private insertSorted(item: QueueItem): void {
    let lo = 0;
    let hi = this.queue.length;
    while (lo < hi) {
      const mid = (lo + hi) >>> 1;
      const cur = this.queue[mid]!;
      if (
        cur.priority > item.priority ||
        (cur.priority === item.priority && cur.sequence < item.sequence)
      ) {
        lo = mid + 1;
      } else {
        hi = mid;
      }
    }
    this.queue.splice(lo, 0, item);
  }

  private async drain(): Promise<void> {
    await this.mutex.runExclusive(async () => {
      while (this.running < this.concurrency && this.queue.length > 0) {
        if (this.breaker?.opened) {
          this.scheduleRetry();
          break;
        }

        const item = this.queue.shift()!;

        if (item.signal?.aborted) {
          item.reject(
            new DOMException("The operation was aborted.", "AbortError"),
          );
          this.releaseBp();
          continue;
        }

        this.running++;
        void this.execute(item); // fire-and-forget; re-enters drain on completion
      }
    });
  }

  private async execute(item: QueueItem): Promise<void> {
    try {
      const result = this.breaker
        ? await this.breaker.fire(item.task)
        : await item.task();

      if (this.retryTimer) {
        clearTimeout(this.retryTimer);
        this.retryTimer = null;
      }

      item.resolve(result);
    } catch (err) {
      item.reject(err);
    } finally {
      this.running--;
      this.releaseBp();
      void this.drain();
      this.checkIdle();
    }
  }

  private releaseBp(): void {
    if (this.maxQueueSize > 0 && this.queue.length < this.maxQueueSize) {
      this.bpWaiters.shift()?.();
    }
  }

  private checkIdle(): void {
    if (this.running === 0 && this.queue.length === 0) {
      for (const w of this.idleWaiters.splice(0)) w();
    }
  }

  /** Re-drain when circuit transitions to HALF_OPEN so queued items aren't stranded. */
  private scheduleRetry(): void {
    if (this.retryTimer || !this.breaker || this.queue.length === 0) return;

    const onHalfOpen = (): void => {
      this.retryTimer = null;
      if (this.queue.length > 0) void this.drain();
    };

    this.breaker.once("halfOpen", onHalfOpen);
    this.retryTimer = setTimeout(() => {
      this.breaker?.off("halfOpen", onHalfOpen);
      this.retryTimer = null;
    }, this.breakerResetTimeout + 1000);
  }
}
