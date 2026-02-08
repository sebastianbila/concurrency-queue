# ConcurrencyQueue

A concurrency-limited async task queue with priority scheduling, backpressure, and circuit breaker support.

## Install

```bash
npm install
```

## Quick start

```ts
import { ConcurrencyQueue } from "./src/concurrency-queue.js";

const queue = new ConcurrencyQueue({ concurrency: 5 });

// enqueue returns a promise that resolves with the task's result
const data = await queue.enqueue(async () => {
  const res = await fetch("https://api.example.com/data");
  return res.json();
});
```

## Priority

Higher number = higher priority. Tasks with the same priority run in FIFO order.

```ts
queue.enqueue(() => fetchLow(), { priority: 0 });
queue.enqueue(() => fetchHigh(), { priority: 10 }); // runs first
```

## Backpressure

Set `maxQueueSize` to block `enqueue()` when the queue is full. It unblocks automatically as tasks complete.

```ts
const queue = new ConcurrencyQueue({
  concurrency: 5,
  maxQueueSize: 100,
});
```

## Cancellation

Pass an `AbortSignal` to cancel a queued task before it starts executing.

```ts
const ac = new AbortController();
const task = queue.enqueue(() => fetch("/slow"), { signal: ac.signal });

ac.abort(); // rejects with AbortError if still pending
```

## Circuit breaker

Wraps [opossum](https://github.com/nodeshift/opossum) to stop sending requests when failures spike.

```ts
const queue = new ConcurrencyQueue({
  concurrency: 5,
  circuitBreaker: {
    errorThresholdPercentage: 50, // open after 50% failures
    volumeThreshold: 10,          // min requests before checking
    resetTimeout: 30000,          // ms before trying again (HALF_OPEN)
    timeout: 10000,               // per-task timeout in ms
  },
});

// check circuit state
queue.circuitState; // 'closed' | 'open' | 'halfOpen' | null
```

## API

| Property / Method | Description |
|---|---|
| `queue.enqueue(fn, opts?)` | Add a task. Returns a promise with the result. |
| `queue.pending` | Number of tasks waiting in the queue. |
| `queue.active` | Number of tasks currently running. |
| `queue.size` | `pending + active`. |
| `queue.circuitState` | Current circuit breaker state, or `null` if disabled. |
| `queue.waitForIdle()` | Resolves when both `pending` and `active` hit 0. |
| `queue.clear()` | Rejects all pending tasks with `"Queue was cleared"`. |
| `queue.dispose()` | Clears the queue and cancels internal timers. |

## Tests

Tests run against [JSONPlaceholder](https://jsonplaceholder.typicode.com) with real HTTP calls.

```bash
npm test
```
