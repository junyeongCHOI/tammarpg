// Shards per lane. Event pools may span many lanes.
const SHARDS = 16;

function bounds(min: number, max: number) {
  if (!Number.isInteger(min) || !Number.isInteger(max) || min < 1 || max > 256 || min > max) {
    throw new RangeError('Expected 1 <= min <= max <= 256');
  }
}

export function workersForCapacity(capacity: number, workersPerUnit = 1, min = 1, max = SHARDS): number {
  bounds(min, max);
  if (!Number.isFinite(capacity) || capacity < 0 || !Number.isFinite(workersPerUnit) || workersPerUnit <= 0) {
    throw new RangeError('Expected nonnegative capacity and positive workersPerUnit');
  }
  return Math.min(max, Math.max(min, Math.floor(capacity * workersPerUnit)));
}

/** Static shard ownership; use the same `workers` count in every process. */
export function workerShards(workerId: number, workers: number): number[] {
  bounds(workers, SHARDS);
  if (!Number.isInteger(workerId) || workerId < 0 || workerId >= workers) {
    throw new RangeError('Worker ID must be in [0, workers)');
  }
  const result: number[] = [];
  for (let shard = workerId; shard < SHARDS; shard += workers) result.push(shard);
  return result;
}

export interface WorkerOptions {
  min?: number;
  max?: number;
  initial?: number;
  /** Calibrate for the chosen signal. There is no fixed ACU to vCPU conversion. */
  workersPerUnit?: number;
  /** Target mean duration of a nonempty callback, including its ACK. */
  targetLatencyMs?: number;
}

export interface WorkerLoad {
  /** Latest writer capacity or configured CPU budget for this pool. */
  capacity?: number;
  /** Currently eligible backlog, excluding future reservations. */
  backlog?: number;
}

export interface WorkerSample extends WorkerLoad {
  elapsedMs: number;
  completed: number;
  /** Fraction of polls that returned work, in [0, 1]. */
  hitRatio: number;
  meanLatencyMs: number;
}

export class AdaptiveWorkers {
  readonly #min: number;
  readonly #max: number;
  readonly #factor: number;
  readonly #target: number;
  #width: number;
  #limit: number;
  #ceiling: number;
  #busy = 0;
  #idle = 0;
  #slow = 0;
  #settle = 0;
  #retry = 0;
  #probe?: { from: number; baseline: number; rate: number; samples: number };

  constructor(options: WorkerOptions = {}) {
    const {min = 1, max = SHARDS, initial = min, workersPerUnit = 1, targetLatencyMs = 25} = options;
    bounds(min, max);
    bounds(min, initial);
    bounds(initial, max);
    workersForCapacity(1, workersPerUnit);
    if (!Number.isFinite(targetLatencyMs) || targetLatencyMs <= 0) throw new RangeError('Invalid target latency');
    this.#min = min;
    this.#max = this.#limit = this.#ceiling = max;
    this.#width = initial;
    this.#factor = workersPerUnit;
    this.#target = targetLatencyMs;
  }

  get concurrency(): number { return this.#width; }

  #resize(next: number) {
    this.#busy = this.#idle = this.#slow = 0;
    this.#settle = 1;
    this.#probe = undefined;
    return this.#width = next;
  }

  /** Call once per complete window; decreases apply to new polls only. */
  update(sample: WorkerSample): number {
    const {elapsedMs, completed, hitRatio, meanLatencyMs, capacity, backlog} = sample;
    if (!Number.isFinite(elapsedMs) || elapsedMs <= 0 || !Number.isSafeInteger(completed) || completed < 0 ||
        !Number.isFinite(hitRatio) || hitRatio < 0 || hitRatio > 1 ||
        !Number.isFinite(meanLatencyMs) || meanLatencyMs < 0 ||
        (backlog !== undefined && (!Number.isSafeInteger(backlog) || backlog < 0))) {
      throw new RangeError('Invalid worker sample');
    }
    if (capacity !== undefined) {
      const limit = workersForCapacity(capacity, this.#factor, this.#min, this.#max);
      if (this.#limit !== limit) {
        this.#limit = this.#ceiling = limit;
        this.#retry = 0;
        this.#probe = undefined;
        this.#busy = 0;
        if (this.#width > limit) return this.#resize(limit);
      }
    }
    if (this.#settle > 0) {
      this.#settle--;
      return this.#width;
    }
    const rate = completed * 1000 / elapsedMs;
    const busy = completed > 0 && (backlog === undefined ? hitRatio >= 0.7 : backlog > this.#width);
    const idle = backlog === undefined ? hitRatio < 0.1 : backlog === 0 && hitRatio < 0.4;
    this.#idle = idle ? this.#idle + 1 : 0;
    this.#slow = meanLatencyMs > this.#target * 1.25 ? this.#slow + 1 : 0;
    if (this.#idle >= 3) {
      this.#ceiling = this.#limit;
      return this.#resize(Math.max(this.#min, Math.floor(this.#width / 2)));
    }
    if (this.#slow >= 2 && this.#width > this.#min) {
      this.#ceiling = this.#width - 1;
      this.#retry = 0;
      return this.#resize(Math.max(this.#min, Math.floor(this.#width * 0.75)));
    }
    // A short spike must not permanently cap a continuously busy writer.
    if (busy && this.#ceiling < this.#limit && ++this.#retry >= 30) {
      this.#ceiling = this.#limit;
      this.#retry = 0;
    }
    // Only keep added concurrency if two busy samples show a measurable gain.
    if (this.#probe && busy) {
      const probe = this.#probe;
      probe.rate += rate;
      if (++probe.samples === 2) {
        this.#probe = undefined;
        if (probe.rate / 2 < probe.baseline * 1.05) {
          this.#ceiling = probe.from;
          this.#retry = 0;
          return this.#resize(probe.from);
        }
      }
      return this.#width;
    }
    if (!busy) this.#probe = undefined;
    this.#busy = busy && meanLatencyMs <= this.#target ? this.#busy + 1 : 0;
    if (this.#busy >= 2 && this.#width < this.#ceiling) {
      const from = this.#width;
      this.#resize(Math.min(this.#ceiling, from + Math.ceil(from / 2)));
      this.#probe = {from, baseline: rate, rate: 0, samples: 0};
    }
    return this.#width;
  }
}

export interface WorkerPoolOptions extends WorkerOptions {
  signal?: AbortSignal;
  intervalMs?: number;
  /** Delay after a poll that finds nothing. Default 25. */
  idleMs?: number;
  /** Consecutive empty polls double the delay up to this. Defaults to idleMs, a fixed delay. */
  maxIdleMs?: number;
  /** Supply cached measurements. Called once per interval, outside the polling path. */
  readLoad?: () => WorkerLoad | Promise<WorkerLoad>;
  onSample?: (sample: WorkerSample, concurrency: number) => void | Promise<void>;
}

/**
 * `handle` polls one shard and returns the number completed (0 if empty). Failed callbacks
 * are not replayed; abort or error stops admissions, then waits for in-flight work.
 */
export async function runWorkers(
  handle: (shard: number) => Promise<number>, options: WorkerPoolOptions = {}
): Promise<void> {
  bounds(options.max ?? SHARDS, SHARDS);
  return runPool(shard => handle(shard), options, SHARDS);
}

export interface PoolControl {
  stopped(): boolean;
  /** Poll the idle slots now. */
  wake(): void;
}

/** `idleWait` replaces the per-slot delay for handlers that share one source of work. */
export async function runPool(
  handle: (slot: number, pool: PoolControl) => Promise<number>, options: WorkerPoolOptions, slots: number,
  idleWait?: () => number,
): Promise<void> {
  const {signal, intervalMs = 1000, idleMs = 25, maxIdleMs = idleMs, readLoad, onSample} = options;
  for (const delay of [intervalMs, idleMs, maxIdleMs]) {
    if (!Number.isInteger(delay) || delay < 1 || delay > 2147483647) throw new RangeError('Invalid worker timer');
  }
  if (maxIdleMs < idleMs) throw new RangeError('Expected maxIdleMs of at least idleMs');
  const controller = new AdaptiveWorkers(options);
  if (signal?.aborted) return;
  const ready = new Float64Array(slots);
  const waits = new Float64Array(slots).fill(idleMs);
  let cursor = 0, inFlight = 0, measuring = false, stopped = false;
  let polls = 0, hits = 0, latency = 0, completed = 0, start = performance.now();
  let idleTimer: NodeJS.Timeout | undefined, tickTimer: NodeJS.Timeout | undefined;
  let pumpQueued = false, wakes = 0;
  const errors: unknown[] = [];
  await new Promise<void>(resolve => {
    const pool: PoolControl = {
      stopped: () => stopped,
      wake() {
        wakes++;
        for (let i = 0; i < slots; i++) if (ready[i] !== Infinity) ready[i] = 0;
        if (inFlight < controller.concurrency) queuePump();
      },
    };
    function finish() {
      if (stopped && !inFlight && !measuring) resolve();
    }
    function stop() {
      stopped = true;
      clearTimeout(idleTimer);
      clearTimeout(tickTimer);
      signal?.removeEventListener('abort', stop);
      finish();
    }
    function fail(error: unknown) {
      errors.push(error);
      stop();
    }
    async function tick() {
      measuring = true;
      try {
        const load = await readLoad?.();
        if (stopped) return;
        const now = performance.now();
        const sample: WorkerSample = {
          capacity: load?.capacity, backlog: load?.backlog,
          elapsedMs: Math.max(0.001, now - start), completed,
          hitRatio: polls ? hits / polls : 0, meanLatencyMs: hits ? latency / hits : 0,
        };
        start = now;
        polls = hits = latency = completed = 0;
        const concurrency = controller.update(sample);
        await onSample?.(sample, concurrency);
        if (!stopped) {
          tickTimer = setTimeout(tick, intervalMs);
          pump();
        }
      } catch (error) { fail(error); }
      finally { measuring = false; finish(); }
    }
    async function poll(shard: number, since: number) {
      const seen = wakes;
      try {
        const n = await handle(shard, pool);
        if (!Number.isSafeInteger(n) || n < 0) throw new RangeError('Expected a nonnegative completion count');
        const now = performance.now();
        polls++;
        if (n > 0) {
          completed += n;
          hits++;
          latency += now - since;
        }
        if (n) {
          ready[shard] = 0;
          if (maxIdleMs > idleMs) for (let i = 0; i < slots; i++) {
            waits[i] = idleMs;
            if (ready[i] !== Infinity) ready[i] = Math.min(ready[i], now + idleMs);
          }
        } else {
          // A wake during this poll may announce work it missed.
          ready[shard] = wakes === seen ? now + (idleWait?.() ?? waits[shard]) : 0;
          waits[shard] = Math.min(maxIdleMs, waits[shard] * 2);
        }
      } catch (error) { fail(error); }
      finally {
        inFlight--;
        queuePump();
        finish();
      }
    }
    function queuePump() {
      if (stopped || pumpQueued) return;
      // Yield to timers, including when user code resolves synchronously.
      pumpQueued = true;
      setImmediate(pump);
    }
    function pump() {
      pumpQueued = false;
      if (stopped) return;
      clearTimeout(idleTimer);
      const now = performance.now();
      let wake = Infinity;
      // Round robin over unlocked shards. A slow callback holds only its own shard.
      for (let i = 0; i < slots && inFlight < controller.concurrency && !stopped; i++) {
        const shard = cursor;
        cursor = (cursor + 1) % slots;
        if (ready[shard] > now) {
          wake = Math.min(wake, ready[shard]);
          continue;
        }
        ready[shard] = Infinity;
        inFlight++;
        void poll(shard, now);
      }
      if (!stopped && inFlight < controller.concurrency && Number.isFinite(wake)) {
        idleTimer = setTimeout(pump, Math.min(2147483647, Math.max(1, Math.ceil(wake - now))));
      }
    }
    signal?.addEventListener('abort', stop, {once:true});
    tickTimer = setTimeout(tick, intervalMs);
    pump();
  });
  if (errors.length === 1) throw errors[0];
  if (errors.length > 1) throw new AggregateError(errors, 'Worker pool stopped');
}
