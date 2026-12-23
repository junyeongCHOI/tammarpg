import pg from 'pg';
import { setTimeout as delay } from 'node:timers/promises';

const MAX_CHECK_MS = 250;

/** Lets one worker stop querying until there is work. */
export interface EventSleeper {
  /**
   * Resolves to the performance.now() time to look for work again: 0 for now, Infinity for not before `wake`.
   * Until then, `wake` is called as soon as anything brings work forward.
   */
  enter(): Promise<number>;
  /** Ends a sleep. Publishers stop notifying this worker. */
  leave(): void;
  close(): Promise<void>;
}

interface Sleep {
  wake(): void;
  signalled: boolean;
}

/** One session for all sleeping workers of a queue, open while there are any. */
export class EventListener {
  #client?: Promise<pg.Client>;
  #live?: pg.Client;
  readonly #sleeps = new Set<Sleep>();
  /** Channels of the current session. */
  #channels = new Map<string, Set<Sleep>>();
  #closed = false;

  constructor(private readonly config: pg.ClientConfig) {}

  private connect(): Promise<pg.Client> {
    return this.#client ??= this.open().catch(error => {
      this.#client = undefined;
      throw error;
    });
  }

  private async open(): Promise<pg.Client> {
    // Without keepalive probes, a silently dropped session would never report the loss.
    const client = new pg.Client({ ...this.config, keepAlive: true,
      keepAliveInitialDelayMillis: this.config.keepAliveInitialDelayMillis || 30000 });
    client.on('error', () => this.lost(client));
    client.on('end', () => this.lost(client));
    client.on('notification', ({ channel }) => {
      for (const sleep of this.#channels.get(channel) ?? []) this.signal(sleep);
    });
    await client.connect();
    return this.#live = client;
  }

  /** Notifications may be lost, so everyone looks again and then sleeps on a new session. */
  private lost(client: pg.Client) {
    if (this.#live !== client) return;
    this.forget();
    for (const sleep of this.#sleeps) this.signal(sleep);
  }

  /** Wakes everyone for good. The session ends with the last sleeper. */
  close() {
    this.#closed = true;
    for (const sleep of this.#sleeps) this.signal(sleep);
  }

  private forget() {
    this.#client = this.#live = undefined;
    this.#channels = new Map();
  }

  private signal(sleep: Sleep) {
    sleep.signalled = true;
    sleep.wake();
  }

  sleeper(group: string, scheduled: boolean, wake: () => void): EventSleeper {
    const sleep: Sleep = { wake, signalled: false };
    let armed: { client: pg.Client; id: number } | undefined;
    let closed = false;
    let entering: Promise<number> | undefined;
    let leaving: Promise<unknown> | undefined;
    this.#sleeps.add(sleep);

    const leave = () => {
      if (!armed) return;
      const { client, id } = armed;
      armed = undefined;
      // A lost session has already released the sleeper.
      leaving = client.query('SELECT tammarpg.disarm_event_sleep($1,$2,$3)', [group, scheduled, id]).catch(() => {});
    };
    const enter = async () => {
      sleep.signalled = this.#closed;
      if (this.#closed) return 0;
      const client = await this.connect();
      if (![...this.#channels.values()].some(sleeps => sleeps.has(sleep))) {
        const { rows: [{ channel }] } = await client.query('SELECT tammarpg.listen_events($1,$2) AS channel', [group, scheduled]);
        this.#channels.set(channel, (this.#channels.get(channel) ?? new Set()).add(sleep));
      }
      const { rows: [{ sleeper_id: id, wait_ms }] } = await client.query(
        'SELECT * FROM tammarpg.arm_event_sleep($1,$2)', [group, scheduled]);
      if (id === null) return 0;
      armed = { client, id };
      const after = (ms: number | null) => ms === null ? Infinity : performance.now() + ms;
      let until = after(wait_ms);
      let holders: string[] | null = null;
      for (let pause = 1; ; pause = Math.min(MAX_CHECK_MS, pause * 2)) {
        // Transactions that were open before the sleeper became visible may still commit work without a signal.
        const { rows: [row] }: { rows: { holders: string[]; wait_ms: number | null }[] } = await client.query(
          'SELECT * FROM tammarpg.check_event_sleep($1,$2,$3)', [group, scheduled, holders]);
        until = Math.min(until, after(row.wait_ms));
        if (sleep.signalled || closed || until <= performance.now()) return 0;
        holders = row.holders;
        if (!holders.length) return until;
        await delay(Math.min(pause, until - performance.now()));
      }
    };
    return {
      enter: () => entering = enter(),
      leave,
      close: async () => {
        closed = true;
        this.#sleeps.delete(sleep);
        for (const sleeps of this.#channels.values()) sleeps.delete(sleep);
        await entering?.catch(() => {});
        leave();
        await leaving;
        const client = this.#live;
        if (this.#sleeps.size || !client) return;
        this.forget();
        await client.end();
      },
    };
  }
}
