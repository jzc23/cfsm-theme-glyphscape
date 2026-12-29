import type { HistoryMetricRow, LatencyWindowPoint, Server } from '@/types/cfsm'
import { isProbeHiddenValue } from './cfsmAdapter'
import { normalizeTsMs } from './cfsmWs'

export const ONE_HOUR_BUCKET_COUNT = 20
export const ONE_HOUR_BUCKET_MS = 3 * 60_000
export const ONE_HOUR_REFRESH_MS = ONE_HOUR_BUCKET_MS

type WindowKey = keyof Omit<LatencyWindowPoint, 'ts'>

const PROBE_SLOTS: ReadonlyArray<{
  key: WindowKey
  pingField: keyof Server
  lossField: keyof Server
}> = [
  { key: 'ct', pingField: 'ping_ct', lossField: 'loss_ct' },
  { key: 'cu', pingField: 'ping_cu', lossField: 'loss_cu' },
  { key: 'cm', pingField: 'ping_cm', lossField: 'loss_cm' },
  { key: 'bd', pingField: 'ping_bd', lossField: 'loss_bd' },
  { key: 'node_1', pingField: 'ping_node_1', lossField: 'loss_node_1' },
  { key: 'node_2', pingField: 'ping_node_2', lossField: 'loss_node_2' },
  { key: 'node_3', pingField: 'ping_node_3', lossField: 'loss_node_3' },
  { key: 'node_4', pingField: 'ping_node_4', lossField: 'loss_node_4' },
]

interface SlotAccumulator {
  pingSum: number
  pingCount: number
  hasTimeout: boolean
  /** Maximum numeric packet loss observed in this 3-minute bucket, or null for timeout-only loss. */
  maxLoss?: number | null
}

type BucketRecord = Partial<Record<WindowKey, SlotAccumulator>>

export interface OneHourBucketState {
  fetchedAt: number
  buckets: Map<number, BucketRecord>
}

export function alignToThreeMinBucket(tsMs: number): number {
  return Math.floor(tsMs / ONE_HOUR_BUCKET_MS) * ONE_HOUR_BUCKET_MS
}

function toMetricVal(raw: unknown): number | null | undefined {
  if (raw === null) return null
  if (isProbeHiddenValue(raw as number | string | null | false | undefined)) return undefined
  const n = Number(raw)
  return Number.isFinite(n) ? Math.max(0, n) : undefined
}

function round1(v: number): number {
  return Math.round(v * 10) / 10
}

function addSampleToBucket(
  buckets: Map<number, BucketRecord>,
  bucketMs: number,
  sample: Partial<Server>,
): boolean {
  let changed = false
  for (const slot of PROBE_SLOTS) {
    const pingVal = toMetricVal(sample[slot.pingField])
    const lossVal = toMetricVal(sample[slot.lossField])
    if (pingVal === undefined && lossVal === undefined) continue
    // On read-only CF KV edge (`/api/history/all`), load rows with no matching ping
    // sample emit `ping_<slot>: null, loss_<slot>: null`, whereas real timeouts emit
    // `loss_<slot>: 100`. Treat `(null, null)` as unsampled rather than timeout.
    if (pingVal === null && lossVal === null) continue

    let rec = buckets.get(bucketMs)
    if (!rec) {
      rec = {}
      buckets.set(bucketMs, rec)
    }
    let acc = rec[slot.key]
    if (!acc) {
      acc = { pingSum: 0, pingCount: 0, hasTimeout: false }
      rec[slot.key] = acc
    }

    if (typeof pingVal === 'number') {
      acc.pingSum += pingVal
      acc.pingCount += 1
      changed = true
    } else if (pingVal === null) {
      acc.hasTimeout = true
      changed = true
    }

    if (typeof lossVal === 'number') {
      acc.maxLoss = typeof acc.maxLoss === 'number' ? Math.max(acc.maxLoss, lossVal) : lossVal
      changed = true
    } else if (lossVal === null && acc.maxLoss === undefined) {
      acc.maxLoss = null
      changed = true
    }
  }
  return changed
}

function pruneOldBuckets(buckets: Map<number, BucketRecord>, nowMs: number) {
  const currentBucketMs = alignToThreeMinBucket(nowMs)
  const oldestBucketMs = currentBucketMs - (ONE_HOUR_BUCKET_COUNT - 1) * ONE_HOUR_BUCKET_MS
  for (const key of buckets.keys()) {
    if (key < oldestBucketMs) buckets.delete(key)
  }
}

export function hasAnyProbe(server: Server): boolean {
  for (const slot of PROBE_SLOTS) {
    const p = server[slot.pingField] as number | null | false | undefined
    const l = server[slot.lossField] as number | null | false | undefined
    if (!isProbeHiddenValue(p) || !isProbeHiddenValue(l)) return true
  }
  return Array.isArray(server.ping) && server.ping.length > 0
}

export function buildOneHourBuckets(rows: HistoryMetricRow[], nowMs = Date.now()): OneHourBucketState {
  const currentBucketMs = alignToThreeMinBucket(nowMs)
  const oldestBucketMs = currentBucketMs - (ONE_HOUR_BUCKET_COUNT - 1) * ONE_HOUR_BUCKET_MS
  const buckets = new Map<number, BucketRecord>()

  for (const row of rows) {
    const tsMs = normalizeTsMs(row.timestamp)
    if (!tsMs) continue
    const bucketMs = alignToThreeMinBucket(tsMs)
    if (bucketMs < oldestBucketMs || bucketMs > currentBucketMs) continue
    addSampleToBucket(buckets, bucketMs, row)
  }

  return { fetchedAt: nowMs, buckets }
}

export function ingestLiveSampleIntoBuckets(
  state: OneHourBucketState,
  sample: Partial<Server>,
  tsMs = Date.now(),
): OneHourBucketState {
  const normTs = normalizeTsMs(tsMs) || Date.now()
  const bucketMs = alignToThreeMinBucket(normTs)
  const nextBuckets = new Map<number, BucketRecord>()
  for (const [k, rec] of state.buckets) {
    const copy: BucketRecord = {}
    for (const key of Object.keys(rec) as WindowKey[]) {
      const acc = rec[key]
      if (acc) copy[key] = { ...acc }
    }
    nextBuckets.set(k, copy)
  }

  addSampleToBucket(nextBuckets, bucketMs, sample)
  pruneOldBuckets(nextBuckets, Math.max(normTs, Date.now()))
  return { fetchedAt: state.fetchedAt, buckets: nextBuckets }
}

export function materializeOneHourWindow(
  state: OneHourBucketState,
  nowMs = Date.now(),
): { ping: LatencyWindowPoint[]; loss: LatencyWindowPoint[] } {
  const currentBucketMs = alignToThreeMinBucket(nowMs)
  const startBucketMs = currentBucketMs - (ONE_HOUR_BUCKET_COUNT - 1) * ONE_HOUR_BUCKET_MS

  const ping: LatencyWindowPoint[] = []
  const loss: LatencyWindowPoint[] = []

  for (let i = 0; i < ONE_HOUR_BUCKET_COUNT; i++) {
    const bucketMs = startBucketMs + i * ONE_HOUR_BUCKET_MS
    const rec = state.buckets.get(bucketMs)
    const pPt: LatencyWindowPoint = { ts: bucketMs }
    const lPt: LatencyWindowPoint = { ts: bucketMs }

    if (rec) {
      for (const slot of PROBE_SLOTS) {
        const acc = rec[slot.key]
        if (!acc) continue
        if (acc.pingCount > 0) {
          pPt[slot.key] = round1(acc.pingSum / acc.pingCount)
        } else if (acc.hasTimeout) {
          pPt[slot.key] = null
        }
        if (typeof acc.maxLoss === 'number') {
          lPt[slot.key] = round1(acc.maxLoss)
        } else if (acc.maxLoss === null) {
          lPt[slot.key] = null
        }
      }
    }

    ping.push(pPt)
    loss.push(lPt)
  }

  return { ping, loss }
}

export function shouldUseOneHourBuckets(state: OneHourBucketState, server: Server): boolean {
  if (state.buckets.size === 0) return false
  const existingCount = Array.isArray(server.ping) ? server.ping.length : 0
  if (existingCount > 0 && state.buckets.size < Math.max(4, Math.ceil(existingCount / 2))) {
    return false
  }
  return true
}

export function applyOneHourWindow(server: Server, state: OneHourBucketState, nowMs = Date.now()): Server {
  if (!shouldUseOneHourBuckets(state, server)) return server
  const { ping, loss } = materializeOneHourWindow(state, nowMs)
  return { ...server, ping, loss }
}
