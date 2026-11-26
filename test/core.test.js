import test from 'node:test';
import assert from 'node:assert/strict';

import {
  Semaphore,
  ShardedCache,
  SimulationLane,
  SourceDB,
  createComparisonLanes,
  sleep,
} from '../src/core.js';

function deferred() {
  let resolve;
  let reject;
  const promise = new Promise((res, rej) => {
    resolve = res;
    reject = rej;
  });
  return { promise, resolve, reject };
}

test('Semaphore 永不超过最大并发，并记录峰值', async () => {
  const semaphore = new Semaphore(2);
  let active = 0;
  let observedMax = 0;

  const tasks = Array.from({ length: 8 }, () =>
    semaphore.run(async () => {
      active += 1;
      observedMax = Math.max(observedMax, active);
      await sleep(8);
      active -= 1;
    }),
  );

  await Promise.all(tasks);

  assert.equal(observedMax, 2);
  assert.equal(semaphore.peak, 2);
  assert.equal(semaphore.active, 0);
  assert.equal(semaphore.queued, 0);
  assert.equal(semaphore.completed, 8);
});

test('失效先于回源返回时，安全缓存阻止陈旧 v1 回填', async () => {
  const cache = new ShardedCache({ shardCount: 1, guarded: true, singleflight: true });
  const sourceRead = deferred();

  const pending = cache.getOrLoad('hot:1', () => sourceRead.promise);
  cache.invalidate('hot:1', 2, 'test-write-v2');

  sourceRead.resolve({ key: 'hot:1', version: 1, value: 'stale-v1' });
  const result = await pending;

  assert.equal(result.blocked, true);
  assert.match(result.reasons.join(','), /epoch-changed/);
  assert.equal(cache.totals().blocked, 1);
  assert.equal(cache.totals().entries, 0, '被拦截的旧结果不能留下缓存条目');

  const freshResult = await cache.getOrLoad('hot:1', async () => ({
    key: 'hot:1',
    version: 2,
    value: 'fresh-v2',
  }));

  assert.equal(freshResult.filled, true);
  const hit = cache.get('hot:1');
  assert.equal(hit.hit, true);
  assert.equal(hit.entry.version, 2);
});

test('朴素无条件回填会复现陈旧数据重新入缓存', async () => {
  const cache = new ShardedCache({ shardCount: 1, guarded: false, singleflight: false });
  const sourceRead = deferred();

  const pending = cache.getOrLoad('hot:1', () => sourceRead.promise);
  cache.invalidate('hot:1', 2);
  sourceRead.resolve({ key: 'hot:1', version: 1, value: 'stale-v1' });
  await pending;

  const entry = cache.shards[0].entries.get('hot:1');
  assert.ok(entry);
  assert.equal(entry.version, 1);
});

test('失效后的预热属于新 epoch，不会 joining 旧回源', async () => {
  const cache = new ShardedCache({ shardCount: 1, guarded: true, singleflight: true });
  const oldRead = deferred();
  const newRead = deferred();

  const oldPromise = cache.getOrLoad('hot:1', () => oldRead.promise);
  cache.invalidate('hot:1', 2);

  const warmPromise = cache.getOrLoad('hot:1', () => newRead.promise, { warmup: true });
  assert.equal(cache.totals().sourceLoads, 2, '新旧 epoch 应分别回源');

  oldRead.resolve({ key: 'hot:1', version: 1, value: 'old' });
  const oldResult = await oldPromise;
  assert.equal(oldResult.blocked, true);

  newRead.resolve({ key: 'hot:1', version: 2, value: 'new' });
  const warmResult = await warmPromise;
  assert.equal(warmResult.filled, true);
  assert.equal(cache.shards[0].entries.get('hot:1').version, 2);
});

test('SimulationLane 并发 miss 单飞，且竞态后没有陈旧缓存命中', async () => {
  const lane = new SimulationLane({
    id: 'safe-test',
    guarded: true,
    singleflight: true,
    shardCount: 1,
    warmupConcurrency: 1,
    keys: ['hot:1'],
    sourceLatencyMs: 35,
  });

  const queries = Array.from({ length: 5 }, (_, index) =>
    lane.query({ key: 'hot:1', requestId: `r${index + 1}` }),
  );

  await sleep(8);
  await lane.overwrite({ key: 'hot:1', value: 'v2-content', warm: false });

  const operations = await Promise.all(queries);
  assert.equal(lane.cache.totals().sourceLoads, 1, '同代并发 miss 应合并为一次源库读取');
  assert.ok(operations.every((op) => op.blocked), '共享同一回源结果的调用也应看到拦截决定');
  assert.equal(lane.staleHitCount(), 0);

  const repairRead = await lane.query({ key: 'hot:1', requestId: 'repair' });
  assert.equal(repairRead.version, 2);
  assert.equal(repairRead.stale, false);
});

test('朴素 Lane 在相同竞态下会显示陈旧命中', async () => {
  const lane = new SimulationLane({
    id: 'naive-test',
    guarded: false,
    singleflight: false,
    shardCount: 1,
    keys: ['hot:1'],
    sourceLatencyMs: 35,
  });

  const queries = Array.from({ length: 4 }, (_, index) =>
    lane.query({ key: 'hot:1', requestId: `n${index + 1}` }),
  );

  await sleep(8);
  await lane.overwrite({ key: 'hot:1', warm: false });
  await Promise.all(queries);

  const staleHit = await lane.query({ key: 'hot:1', requestId: 'check' });
  assert.equal(staleHit.servedBy, 'cache');
  assert.equal(staleHit.stale, true);
  assert.ok(lane.staleHitCount() >= 1);
});

test('同一 tick 内命中后才提交写入，不把有效命中误记为陈旧命中', async () => {
  const lane = new SimulationLane({
    id: 'same-tick',
    guarded: true,
    singleflight: true,
    shardCount: 1,
    keys: ['hot:1'],
    sourceLatencyMs: 1,
  });

  await lane.query({ key: 'hot:1', requestId: 'warm-cache' });

  const hitPromise = lane.query({ key: 'hot:1', requestId: 'hit-before-write' });
  // 不 await hitPromise：写入在命中读取完成后的记账微任务之前同 tick 提交。
  await lane.overwrite({ key: 'hot:1', warm: false });
  const hit = await hitPromise;

  assert.equal(hit.servedBy, 'cache');
  assert.equal(hit.stale, false);
  assert.equal(lane.staleHitCount(), 0);
});

test('覆盖写入触发的预热任务受信号量限制', async () => {
  const keys = ['w1', 'w2', 'w3', 'w4', 'w5'];
  const lane = new SimulationLane({
    id: 'warm-test',
    shardCount: 1,
    warmupConcurrency: 2,
    keys,
    db: new SourceDB({ keys, latencyMs: 25 }),
  });

  const tasks = lane.triggerWarmups(keys, { reason: 'unit-test' });
  assert.equal(lane.warmup.active, 2);
  assert.ok(lane.warmup.queued >= 3);

  await Promise.all(tasks.map((task) => task.execution));
  assert.equal(lane.warmup.peak, 2);
  assert.equal(lane.warmup.active, 0);
  assert.ok(lane.warmup.completed >= keys.length);
});

test('maxTasks 截断展示记录后，waitForWarmups 仍等待全部在途任务', async () => {
  const keys = ['slow', 'f1', 'f2', 'f3'];
  const db = new SourceDB({
    keys,
    latencyMs: ({ key }) => (key === 'slow' ? 50 : 2),
  });
  const lane = new SimulationLane({
    id: 'warm-wait-cap',
    shardCount: 1,
    warmupConcurrency: 4,
    maxTasks: 2,
    keys,
    db,
  });

  lane.triggerWarmups(keys);
  assert.equal(lane.warmup.active, 4);
  assert.equal(lane.warmupTasks.length, 2, '展示任务列表应按配置截断');

  await lane.waitForWarmups();
  assert.equal(lane.warmup.active, 0);
  assert.equal(lane.warmup.queued, 0);
  assert.equal(lane.warmup.completed, 4);
});

test('createComparisonLanes 创建版本一致的两个源库', () => {
  const comparison = createComparisonLanes({ key: 'hot:sku-888', warmCount: 3 });
  assert.equal(comparison.safe.db.peek('hot:sku-888').version, 1);
  assert.equal(comparison.naive.db.peek('hot:sku-888').version, 1);
  assert.equal(comparison.warmKeys.length, 4);
  assert.equal(comparison.safe.cache.guarded, true);
  assert.equal(comparison.naive.cache.guarded, false);
});
