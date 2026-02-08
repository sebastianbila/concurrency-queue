import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { CircuitBreakerError, ConcurrencyQueue } from "../concurrency-queue.js";

const API = "https://jsonplaceholder.typicode.com";

const wait = (ms: number) => new Promise<void>((r) => setTimeout(r, ms));

async function get(path: string) {
  const res = await fetch(`${API}${path}`);
  if (!res.ok) throw new Error(`HTTP ${res.status}`);
  return res.json();
}

describe("ConcurrencyQueue", () => {
  it("respects concurrency limit", async () => {
    const queue = new ConcurrencyQueue({ concurrency: 5 });

    let inflight = 0;
    let peak = 0;

    const tasks = [];
    for (let i = 1; i <= 10; i++) {
      tasks.push(
        queue.enqueue(async () => {
          inflight++;
          peak = Math.max(peak, inflight);
          const data = await get(`/posts/${i}`);
          inflight--;
          return data;
        }),
      );
    }

    await Promise.all(tasks);

    assert.equal(peak, 5);
    assert.equal(queue.active, 0);
    assert.equal(queue.pending, 0);
  });

  it("higher priority runs first, FIFO within same level", async () => {
    const queue = new ConcurrencyQueue({ concurrency: 1 });
    const order: string[] = [];

    let unblock!: () => void;
    const blocker = queue.enqueue(() => new Promise<void>((r) => { unblock = r; }));
    await wait(10);

    // queue tasks with mixed priorities while slot is occupied
    const a = queue.enqueue(async () => { await get("/posts/1"); order.push("p0-a"); }, { priority: 0 });
    const b = queue.enqueue(async () => { await get("/posts/2"); order.push("p10"); }, { priority: 10 });
    const c = queue.enqueue(async () => { await get("/posts/3"); order.push("p0-b"); }, { priority: 0 });
    const d = queue.enqueue(async () => { await get("/posts/4"); order.push("p5"); }, { priority: 5 });

    unblock();
    await Promise.all([blocker, a, b, c, d]);

    assert.deepStrictEqual(order, ["p10", "p5", "p0-a", "p0-b"]);
  });

  it("circuit breaker opens after failures and recovers", async () => {
    const queue = new ConcurrencyQueue({
      concurrency: 1,
      circuitBreaker: {
        errorThresholdPercentage: 50,
        resetTimeout: 100,
        timeout: 5000,
        volumeThreshold: 2,
      },
    });

    // trip the breaker with 2 failures
    for (let i = 0; i < 2; i++) {
      await queue
        .enqueue(async () => { await get("/posts/1"); throw new Error("fail"); })
        .catch(() => {});
    }

    // should be open now
    await assert.rejects(
      () => queue.enqueue(() => get("/posts/2")),
      (err: unknown) => err instanceof CircuitBreakerError,
    );

    await wait(150);

    // should accept requests again
    const result = await queue.enqueue(() => get("/posts/3"));
    assert.ok(result);
  });

  it("serial execution with concurrency=1", async () => {
    const queue = new ConcurrencyQueue({ concurrency: 1 });
    const log: string[] = [];

    const tasks = [1, 2, 3, 4].map((i) =>
      queue.enqueue(async () => {
        log.push(`start-${i}`);
        await get(`/posts/${i}`);
        log.push(`end-${i}`);
      }),
    );

    await Promise.all(tasks);

    // every "end" must come before the next "start"
    for (let i = 1; i < log.length; i += 2) {
      assert.match(log[i]!, /^end-/);
      if (log[i + 1]) assert.match(log[i + 1]!, /^start-/);
    }
  });

  it("FIFO when all priorities are equal", async () => {
    const queue = new ConcurrencyQueue({ concurrency: 1 });
    const order: number[] = [];

    let unblock!: () => void;
    const blocker = queue.enqueue(() => new Promise<void>((r) => { unblock = r; }));
    await wait(10);

    const tasks = [0, 1, 2, 3, 4, 5].map((i) =>
      queue.enqueue(async () => {
        await get(`/todos/${i + 1}`);
        order.push(i);
      }),
    );

    unblock();
    await Promise.all([blocker, ...tasks]);

    assert.deepStrictEqual(order, [0, 1, 2, 3, 4, 5]);
  });

  it("keeps going after a task throws", async () => {
    const queue = new ConcurrencyQueue({ concurrency: 2 });

    const failing = queue
      .enqueue(async () => { await get("/posts/1"); throw new Error("boom"); })
      .catch((e: Error) => e.message);

    const ok1 = queue.enqueue(() => get("/posts/2"));
    const ok2 = queue.enqueue(() => get("/posts/3"));

    assert.equal(await failing, "boom");
    assert.ok(await ok1);
    assert.ok(await ok2);
    assert.equal(queue.active, 0);
  });

  it("times out slow tasks via circuit breaker", async () => {
    const queue = new ConcurrencyQueue({
      concurrency: 1,
      circuitBreaker: {
        timeout: 5, // any real fetch will bust this
        errorThresholdPercentage: 100,
        resetTimeout: 5000,
        volumeThreshold: 100,
      },
    });

    await assert.rejects(
      () => queue.enqueue(() => get("/posts/1")),
      (err: Error) => err.message.includes("Timed out"),
    );
  });

  it("clear() dumps pending tasks but queue still works after", async () => {
    const queue = new ConcurrencyQueue({ concurrency: 1 });

    let unblock!: () => void;
    const blocker = queue.enqueue(() => new Promise<void>((r) => { unblock = r; }));
    await wait(10);

    const p1 = queue.enqueue(() => get("/posts/1"));
    const p2 = queue.enqueue(() => get("/posts/2"));
    const p3 = queue.enqueue(() => get("/posts/3"));

    assert.equal(queue.pending, 3);
    queue.clear();
    assert.equal(queue.pending, 0);

    for (const p of [p1, p2, p3]) {
      await assert.rejects(() => p, (e: Error) => e.message === "Queue was cleared");
    }

    unblock();
    await blocker;

    // queue should still work
    assert.ok(await queue.enqueue(() => get("/users/1")));
  });
});
