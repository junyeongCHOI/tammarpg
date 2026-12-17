import { readId, type Block } from './arrays.js';
import type { PublicationBudget } from './auto-batch.js';

export interface BufferedOptions {
  maxItems?: number;
  maxWaitMs?: number;
  maxPending?: number;
  maxPendingBytes?: number;
  ttlMs?: number;
  timeoutMs?: number;
}

export type Handler = (eventId: string, payload: Buffer) => void | PromiseLike<void>;

interface Transport {
  send(ids: string[], bodies: Buffer[]): Promise<number[]>;
  receive(limit: number): Promise<Block | null>;
  ackBlock(block: Block): Promise<boolean>;
  ackItem(block: Block, index: number): Promise<boolean>;
  failItem(block: Block, index: number, reason: string): Promise<boolean>;
  decode?(body: Buffer): Buffer;
  detach(): void;
  attach?(): void;
  budget?: PublicationBudget;
}

interface Pending {
  resolve: (inserted: boolean) => void;
  reject: (error: unknown) => void;
}

function errorText(error: unknown): string {
  const text = error instanceof Error ? error.message : typeof error === 'string' ? error : '';
  return text.slice(0, 1024).replaceAll('\0', '').trim() || 'Worker handler failed';
}

function positive(value: number, name: string): number {
  if (!Number.isSafeInteger(value) || value < 1) throw new RangeError(name + ' must be a positive integer');
  return value;
}

/** Bounded grouping of individual producer calls for a single lane. */
export class BufferedLane {
  private readonly maxItems: number;
  private readonly maxWaitMs: number;
  private readonly maxPending: number;
  private readonly maxPendingBytes: number;
  private ids: string[] = [];
  private bodies: Buffer[] = [];
  private callbacks: Pending[] = [];
  private queuedBytes = 0;
  private pending = 0;
  private pendingBytes = 0;
  private readonly sends = new Set<Promise<void>>();
  private timer?: NodeJS.Timeout;
  private active?: Promise<number>;
  private closing?: Promise<void>;

  constructor(private readonly transport: Transport, options: BufferedOptions) {
    this.maxItems = positive(options.maxItems ?? 256, 'maxItems');
    this.maxWaitMs = positive(options.maxWaitMs ?? 2, 'maxWaitMs');
    this.maxPending = positive(options.maxPending ?? this.maxItems * 4, 'maxPending');
    this.maxPendingBytes = positive(options.maxPendingBytes ?? 64 * 1024 * 1024, 'maxPendingBytes');
    if (this.maxItems > 1000 || this.maxWaitMs > 2147483647 || this.maxPending < this.maxItems) {
      throw new RangeError('Expected maxItems <= 1000, maxPending >= maxItems and a valid timer interval');
    }
  }

  /** Resolves after commit. Full queues reject before accepting another item. */
  enqueue(eventId: string, payload: Buffer): Promise<boolean> {
    if (this.closing) return Promise.reject(new Error('Buffered lane closed'));
    if (!Buffer.isBuffer(payload)) return Promise.reject(new TypeError('Expected a Buffer payload'));
    if (this.pending >= this.maxPending || this.pendingBytes + payload.length > this.maxPendingBytes) {
      return Promise.reject(new RangeError('Buffered lane capacity exceeded'));
    }
    const charge = payload.length + 24;
    let copy: Buffer;
    try {
      this.transport.budget?.admit(1, charge);
    } catch (error) {
      return Promise.reject(error);
    }
    try {
      copy = Buffer.from(payload);
    } catch (error) {
      this.transport.budget?.release(1, charge);
      return Promise.reject(error);
    }
    if (this.pending === 0) this.transport.attach?.();
    this.pending++;
    this.pendingBytes += copy.length;
    this.queuedBytes += copy.length;
    this.ids.push(eventId);
    this.bodies.push(copy);
    return new Promise((resolve, reject) => {
      this.callbacks.push({ resolve, reject });
      if (this.callbacks.length === this.maxItems) this.dispatch();
      else if (!this.timer) this.timer = setTimeout(() => this.dispatch(), this.maxWaitMs);
    });
  }

  private dispatch(): void {
    if (!this.callbacks.length) return;
    clearTimeout(this.timer);
    this.timer = undefined;
    const {ids, bodies, callbacks, queuedBytes} = this;
    this.ids = [];
    this.bodies = [];
    this.callbacks = [];
    this.queuedBytes = 0;
    const send = this.commit(callbacks, queuedBytes, this.submit(ids, bodies));
    this.sends.add(send);
    const remove = () => { this.sends.delete(send); };
    void send.then(remove, remove);
  }

  private submit(ids: string[], bodies: Buffer[]): Promise<number[]> {
    try {
      return this.transport.send(ids, bodies);
    } catch (error) {
      return Promise.reject(error);
    }
  }

  private async commit(entries: Pending[], bytes: number, sent: Promise<number[]>): Promise<void> {
    try {
      // DB returns original 1-based positions, including only newly inserted IDs.
      const positions = await sent;
      const inserted = new Uint8Array(entries.length);
      for (const position of positions) {
        if (!Number.isInteger(position) || position < 1 || position > entries.length || inserted[position - 1]) {
          throw new Error('Invalid insert positions returned by queue');
        }
        inserted[position - 1] = 1;
      }
      entries.forEach((entry, i) => entry.resolve(inserted[i] === 1));
    } catch (error) {
      for (const entry of entries) entry.reject(error);
      throw error;
    } finally {
      this.pending -= entries.length;
      this.pendingBytes -= bytes;
      this.transport.budget?.release(entries.length, bytes + 24 * entries.length);
      if (this.transport.attach && !this.pending && !this.active) this.transport.detach();
    }
  }

  /** Flush pending sends and wait for every group already submitted. */
  async flush(): Promise<void> {
    this.dispatch();
    const results = await Promise.allSettled(this.sends);
    const rejected = results.filter(r => r.status === 'rejected');
    if (rejected.length) throw new AggregateError(rejected.map(r => r.reason), 'Buffered send failed');
  }

  /** Pull at most one committed range. Runs the handler once for each item. */
  async process(handler: Handler): Promise<number> {
    if (this.closing) throw new Error('Buffered lane closed');
    if (this.active) throw new Error('A receive is already in progress on this lane');
    if (typeof handler !== 'function') throw new TypeError('Expected a message handler');
    this.transport.attach?.();
    this.active = this.handleRange(handler);
    try {
      return await this.active;
    } finally {
      this.active = undefined;
      if (this.transport.attach && !this.pending) this.transport.detach();
    }
  }

  private async handleRange(handler: Handler): Promise<number> {
    const block = await this.transport.receive(this.maxItems);
    if (!block) return 0;
    const failures = new Map<number, Error>();
    for (let i = 0; i < block.count; i++) {
      const body = block.body(i);
      const id = readId(body);
      try {
        const payload = body.subarray(16);
        const work = handler(id, this.transport.decode ? this.transport.decode(payload) : payload);
        if (work) await work;
      } catch (error) {
        failures.set(i, new Error('Handler failed for ' + id, { cause: error }));
      }
    }
    if (failures.size === 0) {
      if (!await this.transport.ackBlock(block)) throw new Error('Buffered range ACK rejected');
      return block.count;
    }
    // Avoid overwriting a failure with a whole-range ACK. Settle the remaining
    // items even if an earlier individual confirmation loses its response.
    const errors = Array.from(failures.values());
    for (let i = 0; i < block.count; i++) {
      const failure = failures.get(i);
      try {
        const ok = failure
          ? await this.transport.failItem(block, i, errorText(failure.cause))
          : await this.transport.ackItem(block, i);
        if (!ok) throw new Error('Buffered item confirmation rejected');
      } catch (error) {
        errors.push(new Error('Confirmation failed at offset ' + (block.first + i), { cause: error }));
      }
    }
    throw new AggregateError(errors, 'Buffered processing failed');
  }

  /** Stop accepting new work and settle all accepted operations. */
  close(): Promise<void> {
    this.closing ??= this.drain();
    return this.closing;
  }

  private async drain(): Promise<void> {
    const results = await Promise.allSettled([this.flush(), this.active]);
    this.transport.detach();
    for (const result of results) {
      if (result.status === 'rejected') throw result.reason;
    }
  }
}
