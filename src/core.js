/**
 * 同构核心：分片缓存、本地源库模拟器、信号量与对照 Lane。
 * 浏览器对照页和 Node 测试/脚本共用此文件，不依赖任何运行时专有 API。
 */

export function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, Math.max(0, Number(ms) || 0)));
}

export function nowMs() {
  return typeof performance !== 'undefined' && performance.now ? performance.now() : Date.now();
}

/** djb2 分片哈希；稳定且可在页面上复算 key 落在哪个分片。 */
export function hashShard(key, shardCount) {
  const text = String(key);
  let hash = 5381;
  for (let i = 0; i < text.length; i += 1) {
    hash = ((hash << 5) + hash + text.charCodeAt(i)) >>> 0;
  }
  return hash % Math.max(1, shardCount);
}

/** 可等待的并发信号量，用于把“更新触发的预热”限制在固定并发内。 */
export class Semaphore {
  constructor(max = 2) {
    this.max = Math.max(1, Number(max) || 1);
    this.active = 0;
    this.peak = 0;
    this.peakLimit = this.max;
    this.started = 0;
    this.completed = 0;
    this.waiters = [];
  }

  get queued() {
    return this.waiters.length;
  }

  /** 动态调大上限后释放排队者；调小只影响后续获取，不中断已运行任务。 */
  setMax(max) {
    this.max = Math.max(1, Number(max) || 1);
    this.pump();
  }

  pump() {
    while (this.active < this.max && this.waiters.length > 0) {
      const next = this.waiters.shift();
      next();
    }
  }

  acquire() {
    return new Promise((resolve) => {
      let released = false;

      const release = () => {
        if (released) return;
        released = true;
        this.active -= 1;
        this.completed += 1;
        this.pump();
      };

      const attempt = () => {
        if (this.active < this.max) {
          this.active += 1;
          this.started += 1;
          if (this.active > this.peak) {
            this.peak = this.active;
            this.peakLimit = this.max;
          }
          resolve(release);
        } else {
          this.waiters.push(attempt);
        }
      };

      attempt();
    });
  }

  async run(task) {
    const release = await this.acquire();
    try {
      return await task();
    } finally {
      release();
    }
  }

  snapshot() {
    return {
      max: this.max,
      active: this.active,
      queued: this.queued,
      peak: this.peak,
      peakLimit: this.peakLimit,
      started: this.started,
      completed: this.completed,
    };
  }
}

/** 进程内“本地源库”。覆盖写入单调递增 key 级版本，读取有可配置延迟。 */
export class SourceDB {
  constructor(options = {}) {
    const keys = options.keys ?? ['hot:sku-888'];
    const initialVersion = options.initialVersion ?? 1;
    this.latencyMs = options.latencyMs ?? 420;
    this.name = options.name ?? 'local-source-db';

    this.rows = new Map();
    for (const key of keys) {
      this.rows.set(key, {
        key,
        value: options.initialValue ?? `初始库存-${initialVersion}`,
        version: initialVersion,
        updatedAt: nowMs(),
      });
    }

    this.totalReads = 0;
    this.totalWrites = 0;
    this.activeReads = 0;
    this.peakActiveReads = 0;
  }

  async read(key, context = {}) {
    this.totalReads += 1;
    this.activeReads += 1;
    this.peakActiveReads = Math.max(this.peakActiveReads, this.activeReads);
    const startedAt = nowMs();

    try {
      const delay =
        typeof this.latencyMs === 'function' ? this.latencyMs({ key, ...context }) : this.latencyMs;
      const delayMs = typeof delay?.then === 'function' ? await delay : delay;

      // 在 I/O 开始时取得已提交版本，再等待返回延迟。
      // 这样写入可以在“回源结果返回前”提交并失效，形成题目要求的竞态。
      const committedRow = this.rows.get(key);
      const rowSnapshot = committedRow ? { ...committedRow } : null;

      await sleep(delayMs);

      if (!rowSnapshot) return null;
      return { ...rowSnapshot, readStartedAt: startedAt, readAt: nowMs() };
    } finally {
      this.activeReads -= 1;
    }
  }

  /** 覆盖写：不是 patch；每次写入产生该 key 的更高版本。 */
  overwrite(key, value) {
    const previous = this.rows.get(key);
    const version = (previous?.version ?? 0) + 1;
    const row = {
      key,
      version,
      value: value === undefined || value === null || value === '' ? `覆盖内容@v${version}` : String(value),
      updatedAt: nowMs(),
    };
    this.rows.set(key, row);
    this.totalWrites += 1;
    return { ...row };
  }

  peek(key) {
    const row = this.rows.get(key);
    return row ? { ...row } : null;
  }

  snapshot() {
    return {
      name: this.name,
      totalReads: this.totalReads,
      totalWrites: this.totalWrites,
      activeReads: this.activeReads,
      peakActiveReads: this.peakActiveReads,
      rows: [...this.rows.values()].map((row) => ({ ...row })),
    };
  }
}

/**
 * 分片缓存。
 *
 * guarded=true：
 * - epoch 在每次失效时推进，旧回源结果不能填入新一代缓存；
 * - watermark 记录已失效的最高源库版本，阻止低版本覆盖；
 * - 同一 epoch 的并发 miss 走 singleflight。
 *
 * guarded=false 用来做对照：无条件回填；singleflight 也可独立关闭。
 */
export class ShardedCache {
  constructor(options = {}) {
    this.shardCount = Math.max(1, options.shardCount ?? 4);
    this.guarded = options.guarded !== false;
    this.singleflight = options.singleflight !== false;
    this.ttlMs = options.ttlMs ?? null;
    this.runSequence = 0;

    this.shards = Array.from({ length: this.shardCount }, (_, index) => ({
      index,
      entries: new Map(),
      epochs: new Map(),
      watermarks: new Map(),
      // key -> Map(runId -> run)；保留跨失效的旧一代回源，便于精确提交检查。
      inflight: new Map(),
      stats: {
        hits: 0,
        misses: 0,
        sourceLoads: 0,
        coalesced: 0,
        fills: 0,
        blocked: 0,
        invalidations: 0,
        expired: 0,
      },
    }));
  }

  shardIndex(key) {
    return hashShard(key, this.shardCount);
  }

  shardFor(key) {
    return this.shards[this.shardIndex(key)];
  }

  get(key) {
    const shard = this.shardFor(key);
    const entry = shard.entries.get(key);
    const t = nowMs();

    if (entry && (!entry.expiresAt || entry.expiresAt > t)) {
      shard.stats.hits += 1;
      return { hit: true, entry: this.publicEntry(entry) };
    }

    if (entry) {
      shard.entries.delete(key);
      shard.stats.expired += 1;
    }

    shard.stats.misses += 1;
    return { hit: false };
  }

  publicEntry(entry) {
    return {
      key: entry.key,
      value: entry.value,
      version: entry.version,
      cachedAt: entry.cachedAt,
      expiresAt: entry.expiresAt ?? null,
      ageMs: nowMs() - entry.cachedAt,
    };
  }

  async getOrLoad(key, loader, options = {}) {
    const shard = this.shardFor(key);
    const lookup = this.get(key);

    if (lookup.hit) {
      const latestVersionAtService =
        typeof options.resolveLatestVersion === 'function'
          ? options.resolveLatestVersion(key)
          : null;
      return {
        ok: true,
        hit: true,
        coalesced: false,
        servedBy: 'cache',
        source: 'cache',
        filled: false,
        blocked: false,
        latestVersionAtService,
        ...lookup.entry,
      };
    }

    const epoch = shard.epochs.get(key) ?? 0;

    if (this.singleflight) {
      const runs = shard.inflight.get(key);
      let existing = null;
      if (runs?.size) {
        if (this.guarded) {
          for (const run of runs.values()) {
            if (run.epoch === epoch) {
              existing = run;
              break;
            }
          }
        } else {
          existing = runs.values().next().value ?? null;
        }
      }

      if (existing) {
        shard.stats.coalesced += 1;
        const decision = await existing.promise;
        return {
          ...decision,
          hit: false,
          coalesced: true,
          servedBy: 'source-shared',
          source: 'singleflight',
        };
      }
    }

    const runId = ++this.runSequence;
    const run = { runId, key, epoch, startedAt: nowMs(), options };
    let runs = shard.inflight.get(key);
    if (!runs) {
      runs = new Map();
      shard.inflight.set(key, runs);
    }
    runs.set(runId, run);
    shard.stats.sourceLoads += 1;

    const loadPromise = (async () => {
      let row;
      try {
        row = await loader(key, options);
      } catch (error) {
        this.removeRun(shard, key, runId);
        throw error;
      }

      const decision = this.commitLoad(shard, key, row, epoch);
      this.removeRun(shard, key, runId);
      return { ...decision, runId, leaderEpoch: epoch };
    })();

    run.promise = loadPromise;
    return loadPromise;
  }

  removeRun(shard, key, runId) {
    const runs = shard.inflight.get(key);
    if (!runs) return;
    runs.delete(runId);
    if (runs.size === 0) shard.inflight.delete(key);
  }

  commitLoad(shard, key, row, loadedEpoch) {
    if (!row) {
      return {
        ok: false,
        hit: false,
        filled: false,
        blocked: false,
        empty: true,
        servedBy: 'source-leader',
        source: 'source',
        key,
        version: null,
        value: null,
        reason: 'source-returned-null',
      };
    }

    // 对照实现：完全信任迟到的回源结果。失效后它可能把旧版本重新写回。
    if (!this.guarded) {
      const entry = {
        key,
        value: row.value,
        version: row.version,
        cachedAt: nowMs(),
        expiresAt: this.ttlMs ? nowMs() + this.ttlMs : null,
      };
      shard.entries.set(key, entry);
      shard.stats.fills += 1;
      return {
        ok: true,
        hit: false,
        filled: true,
        blocked: false,
        empty: false,
        servedBy: 'source-leader',
        source: 'source',
        guard: 'unconditional',
        ...row,
      };
    }

    const currentEpoch = shard.epochs.get(key) ?? 0;
    const watermark = shard.watermarks.get(key) ?? 0;
    const existing = shard.entries.get(key);
    const reasons = [];

    if (currentEpoch !== loadedEpoch) reasons.push('epoch-changed-before-fill');
    if (Number.isFinite(row.version) && row.version < watermark) {
      reasons.push('row-version-below-invalidation-watermark');
    }
    if (existing && Number.isFinite(row.version) && existing.version > row.version) {
      reasons.push('newer-entry-already-cached');
    }

    if (reasons.length > 0) {
      shard.stats.blocked += 1;
      return {
        ok: false,
        hit: false,
        filled: false,
        blocked: true,
        empty: false,
        reasons,
        servedBy: 'source-leader',
        source: 'source',
        guard: 'epoch+version-watermark',
        loadedEpoch,
        currentEpoch,
        watermark,
        ...row,
      };
    }

    const entry = {
      key,
      value: row.value,
      version: row.version,
      cachedAt: nowMs(),
      expiresAt: this.ttlMs ? nowMs() + this.ttlMs : null,
    };
    shard.entries.set(key, entry);
    shard.stats.fills += 1;

    return {
      ok: true,
      hit: false,
      filled: true,
      blocked: false,
      empty: false,
      reasons: [],
      servedBy: 'source-leader',
      source: 'source',
      guard: 'epoch+version-watermark',
      ...row,
    };
  }

  /** 失效缓存。若知道写入后的新版本，同时推进版本水位。 */
  invalidate(key, version = null, reason = 'write-invalidation') {
    const shard = this.shardFor(key);
    const epoch = (shard.epochs.get(key) ?? 0) + 1;
    shard.epochs.set(key, epoch);

    if (Number.isFinite(version)) {
      shard.watermarks.set(key, Math.max(shard.watermarks.get(key) ?? 0, version));
    }

    const existed = shard.entries.delete(key);
    shard.stats.invalidations += 1;
    return { key, epoch, version, reason, existed, shard: shard.index };
  }

  clear() {
    for (const shard of this.shards) {
      shard.entries.clear();
      shard.epochs.clear();
      shard.watermarks.clear();
      shard.inflight.clear();
      for (const counter of Object.keys(shard.stats)) shard.stats[counter] = 0;
    }
    this.runSequence = 0;
  }

  totals() {
    const totals = {
      hits: 0,
      misses: 0,
      sourceLoads: 0,
      coalesced: 0,
      fills: 0,
      blocked: 0,
      invalidations: 0,
      expired: 0,
      activeLoads: 0,
      entries: 0,
    };

    for (const shard of this.shards) {
      Object.keys(totals).forEach((key) => {
        if (key in shard.stats) totals[key] += shard.stats[key];
      });
      totals.activeLoads += [...shard.inflight.values()].reduce((sum, runs) => sum + runs.size, 0);
      totals.entries += shard.entries.size;
    }

    return totals;
  }

  snapshot(db = null) {
    return {
      shardCount: this.shardCount,
      guarded: this.guarded,
      singleflight: this.singleflight,
      totals: this.totals(),
      shards: this.shards.map((shard) => ({
        index: shard.index,
        stats: { ...shard.stats },
        activeLoads: [...shard.inflight.values()].reduce((sum, runs) => sum + runs.size, 0),
        entries: [...shard.entries.entries()].map(([key, entry]) => {
          const latest = db?.peek?.(key)?.version ?? null;
          return {
            ...this.publicEntry(entry),
            latestVersion: latest,
            stale: latest !== null && entry.version < latest,
          };
        }),
        markers: [...shard.epochs.entries()].map(([key, epoch]) => ({
          key,
          epoch,
          watermark: shard.watermarks.get(key) ?? 0,
          activeRuns: shard.inflight.get(key)?.size ?? 0,
        })),
      })),
    };
  }
}

/** 一组可对照的“缓存 + 源库 + 预热信号量”。 */
export class SimulationLane {
  constructor(options = {}) {
    this.id = options.id ?? 'lane';
    this.label = options.label ?? this.id;
    this.variant = options.variant ?? this.id;
    this.description = options.description ?? '';
    this.guarded = options.guarded !== false;
    this.singleflight = options.singleflight !== false;

    this.db =
      options.db ??
      new SourceDB({
        keys: options.keys ?? ['hot:sku-888'],
        latencyMs: options.sourceLatencyMs ?? 520,
      });

    this.cache = new ShardedCache({
      shardCount: options.shardCount ?? 4,
      guarded: this.guarded,
      singleflight: this.singleflight,
      ttlMs: options.ttlMs ?? null,
    });

    this.warmup = new Semaphore(options.warmupConcurrency ?? 2);
    this.operations = [];
    this.warmupTasks = [];
    // 不随展示用 warmupTasks 截断，确保 waitForWarmups 能等待仍在途的任务。
    this.warmupExecutions = new Set();
    this.events = [];
    this.sequence = 0;
    this.maxOperations = options.maxOperations ?? 120;
    this.maxTasks = options.maxTasks ?? 48;
    this.maxEvents = options.maxEvents ?? 160;
  }

  nextId(prefix) {
    this.sequence += 1;
    return `${prefix}-${this.sequence}`;
  }

  log(type, message, metadata = {}) {
    const event = {
      id: this.nextId('evt'),
      at: nowMs(),
      wall: new Date().toLocaleTimeString('zh-CN', { hour12: false }),
      type,
      message,
      ...metadata,
    };
    this.events.push(event);
    if (this.events.length > this.maxEvents) this.events.splice(0, this.events.length - this.maxEvents);
    return event;
  }

  addOperation(operation) {
    this.operations.unshift(operation);
    if (this.operations.length > this.maxOperations) this.operations.length = this.maxOperations;
    return operation;
  }

  async query(input = {}) {
    const key = input.key ?? 'hot:sku-888';
    const requestId = input.requestId ?? this.nextId('req');
    const batchId = input.batchId ?? null;
    const phase = input.phase ?? 'query';
    const phaseLabel = input.phaseLabel ?? '查询';
    const startedAt = nowMs();

    let result = null;
    let error = null;

    try {
      result = await this.cache.getOrLoad(
        key,
        async (loaderKey, loaderContext = {}) => {
          this.log('source-start', `回源开始：${loaderKey}`, {
            requestId,
            key: loaderKey,
            batchId,
            phase,
          });
          const row = await this.db.read(loaderKey, { kind: 'query', ...loaderContext });
          this.log('source-return', `源库返回：${loaderKey} = v${row?.version ?? '?'}`, {
            requestId,
            key: loaderKey,
            version: row?.version ?? null,
            batchId,
            phase,
          });
          return row;
        },
        {
          requestId,
          batchId,
          phase,
          resolveLatestVersion: (versionKey) => this.db.peek(versionKey)?.version ?? null,
        },
      );
    } catch (caught) {
      error = caught;
    }

    const endedAt = nowMs();
    const latestVersion = this.db.peek(key)?.version ?? null;
    const version = result?.version ?? null;
    // 缓存命中的新旧判定必须以同步命中那一刻的源库版本为准，
    // 避免“命中后、记账前”同 tick 提交的写入把原本有效的命中误记成陈旧命中。
    const comparisonVersion =
      result?.servedBy === 'cache' && result.latestVersionAtService !== null
        ? result.latestVersionAtService
        : latestVersion;
    const stale =
      !error && version !== null && comparisonVersion !== null && version < comparisonVersion;

    const operation = {
      id: requestId,
      requestId,
      batchId,
      phase,
      phaseLabel,
      kind: 'query',
      key,
      startedAt,
      endedAt,
      durationMs: Math.round(endedAt - startedAt),
      servedBy: error ? 'error' : result?.servedBy ?? 'unknown',
      hit: result?.servedBy === 'cache',
      sourceLoad: result?.servedBy === 'source-leader',
      coalesced: result?.coalesced === true,
      filled: result?.filled === true,
      blocked: result?.blocked === true,
      reasons: result?.reasons ?? [],
      version,
      latestVersion,
      comparedVersion: comparisonVersion,
      stale,
      error: error?.message ?? null,
    };

    this.addOperation(operation);

    if (error) {
      this.log('query-error', `查询失败：${key}：${error.message}`, { requestId, key, batchId });
    } else if (operation.blocked) {
      this.log(
        'fill-blocked',
        `已阻止陈旧/越代回填：${key} 的 v${version} 未写入缓存（${operation.reasons.join('，')}）`,
        { requestId, key, version, batchId, reasons: operation.reasons },
      );
    } else if (operation.servedBy === 'cache') {
      this.log(stale ? 'stale-cache-hit' : 'cache-hit', `缓存命中：${key} = v${version}`, {
        requestId,
        key,
        version,
        stale,
        batchId,
      });
    } else if (stale) {
      this.log('stale-read', `调用方读到旧版本：${key} = v${version}，源库最新 v${latestVersion}`, {
        requestId,
        key,
        version,
        latestVersion,
        batchId,
      });
    }

    return operation;
  }

  async overwrite(input = {}) {
    const key = input.key ?? 'hot:sku-888';
    const batchId = input.batchId ?? null;
    const row = this.db.overwrite(key, input.value);
    this.log('db-write', `覆盖写入源库：${key} → v${row.version}`, {
      key,
      version: row.version,
      batchId,
    });

    const invalidation = this.cache.invalidate(key, row.version, input.reason);
    this.log(
      'invalidate',
      `缓存失效：${key}；epoch=${invalidation.epoch}，版本水位=v${row.version}`,
      { key, version: row.version, epoch: invalidation.epoch, batchId },
    );

    let tasks = [];
    if (input.warm !== false) {
      const warmKeys = input.warmKeys?.length ? input.warmKeys : [key];
      tasks = this.triggerWarmups(warmKeys, {
        reason: `update:${key}@v${row.version}`,
        batchId,
      });
    }

    const writeOperation = this.addOperation({
      id: this.nextId('write'),
      requestId: `write-${row.version}`,
      batchId,
      phase: input.phase ?? 'overwrite',
      phaseLabel: input.phaseLabel ?? '覆盖写入',
      kind: 'write',
      key,
      startedAt: nowMs(),
      endedAt: nowMs(),
      durationMs: 0,
      servedBy: 'source-db',
      hit: false,
      sourceLoad: false,
      coalesced: false,
      filled: false,
      blocked: false,
      reasons: [],
      version: row.version,
      latestVersion: row.version,
      stale: false,
      warmupTaskIds: tasks.map((task) => task.id),
    });

    return { row, invalidation, tasks, operation: writeOperation };
  }

  triggerWarmups(keys, metadata = {}) {
    return [...new Set(keys.map(String))].map((key) => {
      const task = {
        id: this.nextId('warm'),
        key,
        state: 'queued',
        reason: metadata.reason ?? 'update-triggered',
        batchId: metadata.batchId ?? null,
        queuedAt: nowMs(),
        startedAt: null,
        endedAt: null,
        waitMs: null,
        durationMs: null,
        version: null,
        servedBy: null,
        blocked: false,
        error: null,
      };

      this.warmupTasks.unshift(task);
      if (this.warmupTasks.length > this.maxTasks) this.warmupTasks.length = this.maxTasks;

      const execution = this.warmup
        .run(async () => {
          task.state = 'running';
          task.startedAt = nowMs();
          task.waitMs = Math.round(task.startedAt - task.queuedAt);
          this.log('warm-start', `预热执行：${key}（活跃 ${this.warmup.active}/${this.warmup.max}）`, {
            taskId: task.id,
            key,
            batchId: task.batchId,
          });

          try {
            const result = await this.cache.getOrLoad(
              key,
              async (loaderKey, loaderContext = {}) => {
                const row = await this.db.read(loaderKey, { kind: 'warm', ...loaderContext });
                this.log('warm-source', `预热回源：${loaderKey} = v${row?.version ?? '?'}`, {
                  taskId: task.id,
                  key: loaderKey,
                  version: row?.version ?? null,
                  batchId: task.batchId,
                });
                return row;
              },
              { warmup: true, taskId: task.id },
            );

            task.version = result.version ?? null;
            task.servedBy = result.servedBy;
            task.blocked = result.blocked === true;
            task.state = result.blocked ? 'blocked' : 'done';
            this.log(
              result.blocked ? 'warm-blocked' : 'warm-done',
              result.blocked
                ? `预热结果被新失效拦截：${key} v${task.version}`
                : `预热完成：${key} = v${task.version}（${result.servedBy}）`,
              { taskId: task.id, key, version: task.version, batchId: task.batchId },
            );
          } catch (error) {
            task.state = 'failed';
            task.error = error.message;
            this.log('warm-error', `预热失败：${key}：${error.message}`, {
              taskId: task.id,
              key,
              batchId: task.batchId,
            });
          } finally {
            task.endedAt = nowMs();
            task.durationMs = Math.round(task.endedAt - task.startedAt);
          }
        })
        .catch((error) => {
          task.state = 'failed';
          task.error = error.message;
        });

      task.execution = execution;
      this.warmupExecutions.add(execution);
      execution.finally(() => this.warmupExecutions.delete(execution));

      return task;
    });
  }

  activeWarmupCount() {
    return this.warmup.active;
  }

  async waitForWarmups() {
    // 等待完整的执行集合，而不是可能已被 maxTasks 截断的展示列表。
    await Promise.allSettled([...this.warmupExecutions]);
  }

  staleHitCount() {
    return this.operations.filter((op) => op.kind === 'query' && op.servedBy === 'cache' && op.stale)
      .length;
  }

  snapshot() {
    return {
      id: this.id,
      label: this.label,
      variant: this.variant,
      description: this.description,
      guarded: this.guarded,
      singleflight: this.singleflight,
      db: this.db.snapshot(),
      cache: this.cache.snapshot(this.db),
      warmup: this.warmup.snapshot(),
      staleHits: this.staleHitCount(),
      operations: this.operations,
      warmupTasks: this.warmupTasks.slice(0, 24),
      events: this.events.slice(-80),
    };
  }
}

/** 构造一对初始数据和时序完全一致的对照 Lane。 */
export function createComparisonLanes(options = {}) {
  const key = options.key ?? 'hot:sku-888';
  const warmCount = options.warmCount ?? 6;
  const keys = [key, ...Array.from({ length: warmCount }, (_, index) => `rec:${index + 1}`)];
  const latencyMs =
    options.latencyMs ??
    (({ kind } = {}) => (kind === 'warm' ? options.warmLatencyMs ?? 520 : options.sourceLatencyMs ?? 900));

  const makeDb = () => new SourceDB({ keys, latencyMs, initialVersion: 1 });
  const shared = {
    shardCount: options.shardCount ?? 4,
    warmupConcurrency: options.warmupConcurrency ?? 2,
    keys,
  };

  return {
    keys,
    warmKeys: [key, ...keys.filter((candidate) => candidate !== key)],
    safe: new SimulationLane({
      ...shared,
      id: 'safe',
      label: '目标方案',
      variant: 'safe',
      description: '分片 Map · Key 级 singleflight · epoch/版本水位栅栏 · 预热信号量',
      guarded: true,
      singleflight: true,
      db: makeDb(),
    }),
    naive: new SimulationLane({
      ...shared,
      id: 'naive',
      label: '朴素对照',
      variant: 'naive',
      description: '分片 Map · 每次 miss 都回源 · 迟到结果无条件覆盖回填',
      guarded: false,
      singleflight: false,
      db: makeDb(),
    }),
  };
}
