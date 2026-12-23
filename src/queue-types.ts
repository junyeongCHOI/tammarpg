import type pg from 'pg';
import type { Block, ScheduledBlock } from './arrays.js';
import type { AutoBatchOptions } from './auto-batch.js';
import type { CompressionOptions } from './codec.js';
import type { ConsumeEventOptions } from './events.js';

export interface Ticket {
  readonly eventId: string;
  readonly receipt: string;
}

export interface Message extends Ticket {
  readonly payload: string;
  readonly expiresAt: Date | null;
  readonly ackDueAt: Date;
}

export interface Turn {
  readonly acknowledged: boolean;
  readonly message: Message | null;
}

export interface OneMessage extends Ticket {
  readonly payload: Buffer;
  readonly scheduledAt: Date | null;
  readonly expiresAt: Date | null;
  readonly ackDueAt: Date;
}

export interface OneTurn {
  readonly acknowledged: boolean;
  readonly message: OneMessage | null;
}

export interface ScheduledTurn {
  /** True only when this call newly acknowledged the previous range. */
  readonly acknowledged: boolean;
  readonly group: ScheduledBlock | null;
}

export interface ShardBlock extends Block {
  readonly scheduledAt: Date | null;
  readonly shard: number;
  eventId(index: number): string | null;
}

export interface ShardOptions {
  scheduled?: boolean;
  buffered?: boolean;
  limit?: number;
  timeoutMs?: number;
}

export interface QueueOptions extends Omit<pg.PoolConfig, 'onConnect' | 'Client' | 'types'> {
  /** Use the opt-in single-message SQL functions. */
  fastSingle?: boolean;
  /** Concurrent single-item calls per lane (publish) or subscription (claim, ACK). Default 2.
   * Batches and pipelines are not limited. */
  singleConcurrency?: number;
  /** Automatic microbatching, default 64 items or 2 ms. Full event frames may share
   * one request unless maxItems is set. */
  autoBatch?: boolean | AutoBatchOptions;
  /** Total queued and in-flight producer items. Defaults to autoBatch.maxPending or 8192. */
  maxPending?: number;
  /** Total queued and in-flight producer bytes. Defaults to autoBatch.maxPendingBytes or 64 MiB. */
  maxPendingBytes?: number;
  /** Default 'pack' for matching events. True compresses each body independently.
   * 'decode' reads compressed data but never compresses. False disables the codec in both directions,
   * so use it only if every other producer and consumer does too: a payload that starts with the reserved
   * prefix is then not escaped, and a consumer with the codec rejects or alters it. */
  compression?: boolean | (CompressionOptions & { mode?: 'individual' | 'pack' }) | 'decode' | 'pack';
  /** Optional producer-only PostgreSQL pipeline. Each operation has its own Sync. */
  pipelineDepth?: number;
  pipelineConnections?: number;
  onIdleError?: (error: Error) => void;
}

export interface ScheduledWaitOptions {
  limit?: number;
  timeoutMs?: number;
  /** True for per-event UUIDs, false for sendAtBlock. */
  buffered?: boolean;
  /** Omit to consume any shard, otherwise 0..15. */
  shard?: number;
  /** Only caps idle sleep. Database and handler time are separate. */
  maxPollMs?: number;
  signal?: AbortSignal;
}

export interface ProcessEventsOptions extends ConsumeEventOptions {
  /** Max deliveries claimed per call. */
  readonly limit?: number;
  /** Max handlers running in parallel per batch. */
  readonly concurrency?: number;
}
