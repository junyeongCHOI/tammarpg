/** Structural subset of AWS SDK v3 GetMetricStatisticsCommandInput. */
export interface AuroraMetricRequest {
  Namespace: 'AWS/RDS';
  MetricName: 'ServerlessDatabaseCapacity';
  Dimensions: [{ Name: 'DBInstanceIdentifier'; Value: string }];
  StartTime: Date;
  EndTime: Date;
  Period: 60;
  Statistics: ['Average'];
}

export interface AuroraWriterOptions {
  /** Current writer instance identifier. Recreate the reader after failover. */
  instanceId: string;
  fallbackCapacity: number;
  refreshMs?: number;
  staleMs?: number;
  /** Set a request deadline in the injected transport. */
  getMetricStatistics: (input: AuroraMetricRequest) => Promise<{
    Datapoints?: readonly { Timestamp?: Date; Average?: number }[];
  }>;
}

/** One shared readLoad callback per writer, independent of AWS SDK dependencies. */
export function auroraWriterLoad(options: AuroraWriterOptions): () => Promise<{ capacity: number }> {
  const { instanceId, fallbackCapacity, refreshMs = 60_000, staleMs = 180_000, getMetricStatistics } = options;
  if (typeof instanceId !== 'string' || !instanceId.trim() || typeof getMetricStatistics !== 'function' ||
      !Number.isFinite(fallbackCapacity) || fallbackCapacity < 0 ||
      !Number.isInteger(refreshMs) || refreshMs < 60_000 ||
      !Number.isInteger(staleMs) || staleMs < refreshMs || staleMs > 3_600_000) {
    throw new RangeError('Expected a writer, metric callback, nonnegative fallback and 60000 <= refreshMs <= staleMs <= 3600000');
  }
  let latest: { at: number; capacity: number } | undefined;
  let nextRead = 0;
  let pending: Promise<void> | undefined;

  async function refresh(now: number) {
    try {
      const result = await getMetricStatistics({
        Namespace: 'AWS/RDS', MetricName: 'ServerlessDatabaseCapacity',
        Dimensions: [{Name: 'DBInstanceIdentifier', Value: instanceId.trim()}],
        StartTime: new Date(now - staleMs), EndTime: new Date(now),
        Period: 60, Statistics: ['Average'],
      });
      // CloudWatch returns unordered points. Never replace a newer observation
      // with an older one or extend its lifetime based on response arrival.
      for (const {Timestamp, Average} of result.Datapoints ?? []) {
        if (!(Timestamp instanceof Date) || Average === undefined || !Number.isFinite(Average) || Average < 0) continue;
        const at = Timestamp.getTime();
        if (at > now - staleMs && at <= now && (!latest || at >= latest.at)) latest = { at, capacity: Average };
      }
    } catch {
      // A transient transport failure must not invalidate a recent observation.
    }
  }

  return async () => {
    const now = Date.now();
    if (!pending && now >= nextRead) {
      nextRead = now + refreshMs;
      pending = refresh(now).finally(() => { pending = undefined; });
    }
    await pending;
    const age = latest ? Date.now() - latest.at : Infinity;
    return {capacity: latest && age >= 0 && age < staleMs ? latest.capacity : fallbackCapacity};
  };
}
