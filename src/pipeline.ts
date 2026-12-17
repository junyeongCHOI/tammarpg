// The producer owns each checked-out client until all Sync replies arrive.
// Only the version-pinned pg.Query transport is used for framing and decoding.
import { createRequire } from 'node:module';
import pg from 'pg';

type WireClient = pg.PoolClient & {
  binary: boolean;
  connection: pg.Connection & { parsedStatements: Record<string, string> };
  getTransactionStatus(): string;
};

interface Request {
  name: string;
  text: string;
  values: unknown[];
  resolve(rows: unknown[][]): void;
  reject(reason: unknown): void;
}
interface Sent {
  resolve: Request['resolve'];
  reject: Request['reject'];
  query: pg.Query & {values?: unknown[]};
  error?: Error;
  rows?: unknown[][];
}

const MAX_WAITING = 1024;
const submitted = () => {};

class Publisher {
  private client?: WireClient;
  private waiting: Request[] = [];
  private sent: Sent[] = [];
  private timer?: NodeJS.Timeout;
  private idle?: () => void;
  private acquiring = false;

  constructor(private readonly pool: pg.Pool, private readonly depth: number) {}

  get load() { return this.waiting.length + this.sent.length; }

  push(request: Request, snapshotIndex?: number) {
    if (this.waiting.length >= MAX_WAITING) {
      request.reject(new Error('Publisher backpressure: too many outstanding requests'));
      return;
    }
    // Snapshot caller-owned bytes only when Bind must wait.
    if (snapshotIndex !== undefined && (!this.client || this.waiting.length || this.sent.length >= this.depth)) {
      request.values[snapshotIndex] = Buffer.from(request.values[snapshotIndex] as Buffer);
    }
    this.waiting.push(request);
    if (this.client) this.pump();
    else if (!this.acquiring) this.acquire();
  }

  private acquire() {
    this.acquiring = true;
    // Guard a saturated pool as well as a failed authentication handshake.
    const timeout = setTimeout(() => this.fail(new Error('Publisher connection timeout')),
      this.pool.options.connectionTimeoutMillis || 30000);
    this.pool.connect().then(raw => {
      if (this.timer !== timeout) { raw.release(true); return; }
      clearTimeout(timeout);
      this.timer = undefined;
      this.acquiring = false;
      const c = this.client = raw as WireClient;
      c.on('error', this.fail);
      c.on('end', this.ended);
      if (!c.connection?.parsedStatements || c.binary || c.getTransactionStatus?.() !== 'I') {
        this.fail(new Error('Expected idle pg 8.22.0 client using text results'));
        return;
      }
      // pg finishes the active query before this listener advances the queue.
      c.connection.on('readyForQuery', this.ready);
      this.pump();
    }, error => {
      if (this.timer === timeout) this.fail(error);
    });
    this.timer = timeout;
  }

  private pump() {
    const c = this.client;
    if (!c) return;
    try {
      while (this.waiting.length && this.sent.length < this.depth) {
        if (!c.connection.stream.writable) throw new Error('Publisher stream closed');
        const request = this.waiting.shift()!;
        const {name, text, values} = request;
        // Use an unnamed statement until the first ParseComplete.
        const prepared = this.sent.length === 0 || c.connection.parsedStatements[name];
        const config = {name: prepared ? name : undefined, text, values, rowMode: 'array',
          queryMode: 'extended'};
        const entry: Sent = {resolve: request.resolve, reject: request.reject, query: new pg.Query(config, (error, result) => {
          if (error) entry.error = error;
          else entry.rows = result.rows;
        })};
        this.sent.push(entry);
        // Each submission has its own Sync boundary.
        const rejected = entry.query.submit(c.connection) as unknown;
        if (rejected || entry.error) throw rejected ?? entry.error;
        entry.query.submit = submitted;
        // Bind has copied the parameters. Keep only the decoder and callbacks
        // while PostgreSQL processes the already serialized request.
        entry.query.values = undefined;
        if (this.sent.length === 1) this.activate(c);
      }
    } catch (error) {
      this.fail(error);
    }
  }

  private activate(c: WireClient) {
    // The request is already on the wire. Activate only its response decoder.
    c.query(this.sent[0].query);
    if (this.timer) this.timer.refresh();
    else this.timer = setTimeout(() => this.fail(new Error('Publisher response timeout, commit status unknown')),
      this.pool.options.query_timeout || Math.max(30000, Number(this.pool.options.statement_timeout || 0) + 5000));
  }

  private ready = ({status}: {status: string}) => {
    const c = this.client;
    const entry = this.sent[0];
    if (!c || status !== 'I' || !entry || (!entry.error && !entry.rows)) {
      this.fail(new Error('Unexpected publisher protocol state, commit status unknown'));
      return;
    }
    this.sent.shift();
    if (entry.error) entry.reject(entry.error);
    else entry.resolve(entry.rows!);
    if (this.sent.length) {
      try { this.activate(c); } catch (error) { this.fail(error); return; }
    } else {
      clearTimeout(this.timer);
      this.timer = undefined;
    }
    this.pump();
    if (!this.load && this.idle) this.release(false);
  };

  private ended = () => this.fail(new Error('Publisher disconnected, commit status unknown'));

  private fail = (error: unknown) => {
    // SQL-specific recovery requires an idle ReadyForQuery for that request.
    for (const entry of this.sent) entry.reject(error);
    for (const request of this.waiting) request.reject(error);
    this.waiting.length = this.sent.length = 0;
    this.release(true);
  };

  private release(discard: boolean) {
    clearTimeout(this.timer);
    this.timer = undefined;
    this.acquiring = false;
    const c = this.client;
    this.client = undefined;
    if (c) {
      c.connection?.off('readyForQuery', this.ready);
      c.off('error', this.fail);
      c.off('end', this.ended);
      c.release(discard);
    }
    this.idle?.();
    this.idle = undefined;
  }

  close(): Promise<void> {
    return new Promise(resolve => {
      this.idle = resolve;
      if (!this.load) this.release(false);
    });
  }
}

/** Internal producer transport. Each request gets a separate autocommit. */
export class Pipeline {
  private readonly publishers: Publisher[];
  private closing?: Promise<void>;

  constructor(pool: pg.Pool, depth: number, connections: number) {
    if (!Number.isInteger(depth) || depth < 1 || depth > 64 ||
        !Number.isInteger(connections) || connections < 1 || connections > 32 || connections > pool.options.max) {
      throw new RangeError('Expected depth 1..64 and 1..32 available producer connections');
    }
    if (createRequire(import.meta.url)('pg/package.json').version !== '8.22.0') {
      throw new Error('Pipeline requires pg 8.22.0');
    }
    this.publishers = Array.from({length: connections}, () => new Publisher(pool, depth));
  }

  rows<T extends unknown[]>(name: string, text: string, values: unknown[], snapshotIndex?: number): Promise<T[]> {
    if (this.closing) return Promise.reject(new Error('Publisher closed'));
    if (!name || !/^SELECT\s/i.test(text)) return Promise.reject(new Error('Expected a named producer SELECT'));
    let next = this.publishers[0];
    for (const candidate of this.publishers) {
      if (candidate.load < next.load) next = candidate;
    }
    return new Promise<unknown[][]>((resolve, reject) => next.push({name, text, values, resolve, reject}, snapshotIndex)) as Promise<T[]>;
  }

  close(): Promise<void> {
    return this.closing ??= Promise.all(this.publishers.map(p => p.close())).then(() => undefined);
  }
}

// Gate one hot lane before pool checkout. Other lanes and administration can still
// use the rest of the pool. Every operation keeps its own statement and commit.
export class SingleQueries {
  private readonly keys = new Map<string, { active: number; waiting: Set<() => void> }>();
  private drained?: () => void;

  constructor(private readonly limit: number, private readonly timeoutMs = 0) {}

  async run<T>(key: string, query: () => Promise<T>): Promise<T> {
    if (this.drained) throw new Error('Queue closed');
    let state = this.keys.get(key);
    if (!state) {
      state = { active: 0, waiting: new Set() };
      this.keys.set(key, state);
    }
    if (state.active < this.limit) state.active++;
    else await this.wait(state.waiting);
    try {
      return await query();
    } finally {
      const next = state.waiting.values().next().value;
      if (next) {
        state.waiting.delete(next);
        next();
      } else if (--state.active === 0) {
        this.keys.delete(key);
        if (!this.keys.size) this.finish();
      }
    }
  }

  private wait(waiting: Set<() => void>): Promise<void> {
    return new Promise((resolve, reject) => {
      if (!this.timeoutMs) {
        waiting.add(resolve);
        return;
      }
      const resume = () => { clearTimeout(timer); resolve(); };
      const timer = setTimeout(() => {
        waiting.delete(resume);
        reject(new Error('Timeout waiting for a single-event query slot'));
      }, this.timeoutMs);
      waiting.add(resume);
    });
  }

  private finish() { this.drained?.(); }

  close(): Promise<void> {
    return new Promise(resolve => {
      this.drained = resolve;
      if (!this.keys.size) resolve();
    });
  }
}
