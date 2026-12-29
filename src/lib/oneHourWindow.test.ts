import { describe, expect, it } from 'vitest'
import type { HistoryMetricRow, Server } from '@/types/cfsm'
import {
  alignToThreeMinBucket,
  buildOneHourBuckets,
  ingestLiveSampleIntoBuckets,
  materializeOneHourWindow,
  ONE_HOUR_BUCKET_COUNT,
  ONE_HOUR_BUCKET_MS,
  shouldUseOneHourBuckets,
} from './oneHourWindow'

describe('oneHourWindow (20 x 3-minute buckets)', () => {
  const baseBucket = alignToThreeMinBucket(Date.UTC(2026, 11, 27, 12, 0, 0))

  it('produces exactly 20 fixed 3-minute buckets with max packet loss and mean latency', () => {
    const rows: HistoryMetricRow[] = [
      // Same 3-minute bucket (last bucket): latencies 40, 50 -> mean 45; losses 0, 25, 5 -> max 25
      { timestamp: baseBucket + 10_000, ping_ct: 40, loss_ct: 0 },
      { timestamp: baseBucket + 60_000, ping_ct: 50, loss_ct: 25 },
      { timestamp: baseBucket + 120_000, ping_ct: null, loss_ct: 5 },
      // 3 buckets earlier: all timeout -> ping null, loss 100
      { timestamp: baseBucket - 3 * ONE_HOUR_BUCKET_MS + 30_000, ping_ct: null, loss_ct: 100 },
      // Older than 1 hour: ignored
      { timestamp: baseBucket - 20 * ONE_HOUR_BUCKET_MS, ping_ct: 10, loss_ct: 0 },
    ]

    const state = buildOneHourBuckets(rows, baseBucket + 150_000)
    const { ping, loss } = materializeOneHourWindow(state, baseBucket + 150_000)

    expect(ping).toHaveLength(ONE_HOUR_BUCKET_COUNT)
    expect(loss).toHaveLength(ONE_HOUR_BUCKET_COUNT)
    expect(ping[0].ts).toBe(baseBucket - 19 * ONE_HOUR_BUCKET_MS)
    expect(ping[19].ts).toBe(baseBucket)

    // Latest bucket (index 19)
    expect(ping[19].ct).toBe(45)
    expect(loss[19].ct).toBe(25)

    // 3 buckets earlier (index 16)
    expect(ping[16].ct).toBeNull()
    expect(loss[16].ct).toBe(100)

    // Unsampled gaps remain undefined
    expect(ping[18].ct).toBeUndefined()
    expect(loss[18].ct).toBeUndefined()
    expect(ping[0].ct).toBeUndefined()
  })

  it('ingests live WS samples into the active 3-minute bucket and keeps max loss', () => {
    const state = buildOneHourBuckets(
      [{ timestamp: baseBucket + 10_000, ping_ct: 30, loss_ct: 10 }],
      baseBucket + 20_000,
    )
    const afterLowerLoss = ingestLiveSampleIntoBuckets(
      state,
      { ping_ct: 50, loss_ct: 0 },
      baseBucket + 80_000,
    )
    const w1 = materializeOneHourWindow(afterLowerLoss, baseBucket + 80_000)
    expect(w1.ping[19].ct).toBe(40)
    expect(w1.loss[19].ct).toBe(10)

    const afterHigherLoss = ingestLiveSampleIntoBuckets(
      afterLowerLoss,
      { ping_ct: 70, loss_ct: 35.5 },
      baseBucket + 120_000,
    )
    const w2 = materializeOneHourWindow(afterHigherLoss, baseBucket + 120_000)
    expect(w2.ping[19].ct).toBe(50)
    expect(w2.loss[19].ct).toBe(35.5)
  })

  it('treats CF KV (null, null) unmatched rows as unsampled instead of timeout', () => {
    const state = buildOneHourBuckets(
      [
        { timestamp: baseBucket + 10_000, ping_ct: null, loss_ct: null },
        { timestamp: baseBucket - ONE_HOUR_BUCKET_MS + 10_000, ping_ct: null, loss_ct: 100 },
      ],
      baseBucket + 20_000,
    )
    const w = materializeOneHourWindow(state, baseBucket + 20_000)
    expect(w.ping[19].ct).toBeUndefined()
    expect(w.loss[19].ct).toBeUndefined()
    expect(w.ping[18].ct).toBeNull()
    expect(w.loss[18].ct).toBe(100)
  })

  it('rejects sparse hourly KV history when /api/servers already has 20 points', () => {
    const sparse = buildOneHourBuckets(
      [{ timestamp: baseBucket, ping_ct: 168, loss_ct: 0 }],
      baseBucket + 60_000,
    )
    const serverWith20 = {
      ping: Array.from({ length: 20 }, (_, i) => ({ ts: baseBucket - i * 360_000, ct: 150 })),
    } as unknown as Server
    const serverWithNone = { ping: [] } as unknown as Server

    expect(shouldUseOneHourBuckets(sparse, serverWith20)).toBe(false)
    expect(shouldUseOneHourBuckets(sparse, serverWithNone)).toBe(true)

    const denseRows: HistoryMetricRow[] = Array.from({ length: 12 }, (_, i) => ({
      timestamp: baseBucket - i * ONE_HOUR_BUCKET_MS,
      ping_ct: 150 + i,
      loss_ct: 0,
    }))
    const dense = buildOneHourBuckets(denseRows, baseBucket + 60_000)
    expect(shouldUseOneHourBuckets(dense, serverWith20)).toBe(true)
  })
})
