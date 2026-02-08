export interface CircuitBreakerOptions {
  /** percentage of failures that triggers the circuit to open */
  errorThresholdPercentage?: number;

  /** milliseconds to wait in OPEN state before transitioning to HALF_OPEN */
  resetTimeout?: number;

  /** time window for calculating error rate, in ms. */
  timeout?: number;

  /** minimum number of requests in rolling window before error percentage is calculated. */
  volumeThreshold?: number;
}

export interface QueueOptions {
  /** max number of tasks that may execute in parallel */
  concurrency: number;

  /**
   * Maximum number of tasks allowed to wait in the queue.
   * When the limit is reached, `enqueue` blocks (back-pressure) until a
   * slot opens
   *
   * 0 (default) = unlimited.
   */
  maxQueueSize?: number | undefined;

  /** optional circuit-breaker configuration. */
  circuitBreaker?: CircuitBreakerOptions | undefined;
}

export interface EnqueueOptions {
  /**
   * Higher number = higher priority (which menas processed sooner).
   * FIFO ordering is preserved within the same priority level.
   * Default: 0.
   */
  priority?: number | undefined;

  /** AbortSignal to cancel the request while it is still queued. */
  signal?: AbortSignal | undefined;
}

export interface QueueItem<T = unknown> {
  task: () => Promise<T>;
  priority: number;
  /** Monotonic counter to guarantees FIFO within same priority. */
  sequence: number;
  resolve: (value: T) => void;
  reject: (reason: unknown) => void;
  signal: AbortSignal | undefined;
}
