import { createComparisonLanes, sleep } from '../src/core.js';

const key = 'hot:sku-888';
const concurrency = 8;

const lanes = createComparisonLanes({
  key,
  shardCount: 4,
  warmupConcurrency: 2,
  sourceLatencyMs: 90,
  warmLatencyMs: 35,
  warmCount: 5,
});

function printHeader(title) {
  console.log(`\n=== ${title} ===`);
}

function printLane(lane) {
  const snapshot = lane.snapshot();
  const totals = snapshot.cache.totals;
  console.log(snapshot.label);
  console.table({
    命中: totals.hits,
    实际回源: totals.sourceLoads,
    单飞合并: totals.coalesced,
    回填: totals.fills,
    拦截旧回填: totals.blocked,
    陈旧命中: snapshot.staleHits,
    预热峰值: snapshot.warmup.peak,
    预热上限: snapshot.warmup.max,
  });

  for (const op of snapshot.operations.filter((item) => item.phase.startsWith('race') || item.phase.startsWith('verify')).slice(-12).reverse()) {
    console.log(
      [
        op.requestId.padEnd(8),
        op.phaseLabel.padEnd(6),
        op.servedBy.padEnd(15),
        `read=v${op.version ?? '-'}`.padEnd(9),
        `db=v${op.latestVersion ?? '-'}`,
        op.stale ? 'STALE' : op.blocked ? 'BLOCKED_FILL' : '',
      ].join(' '),
    );
  }
}

async function verify(round, phase, label, count) {
  const jobs = [];
  for (let i = 1; i <= count; i += 1) {
    jobs.push(
      lanes.safe.query({ key, phase, phaseLabel: label, requestId: `S-${round}${i}` }),
      lanes.naive.query({ key, phase, phaseLabel: label, requestId: `N-${round}${i}` }),
    );
  }
  await Promise.all(jobs);
}

printHeader('发射并发查询');
const queries = Array.from({ length: concurrency }, (_, i) =>
  Promise.all([
    lanes.safe.query({ key, phase: 'race-query', phaseLabel: '查询', requestId: `S-R${i + 1}` }),
    lanes.naive.query({ key, phase: 'race-query', phaseLabel: '查询', requestId: `N-R${i + 1}` }),
  ]),
);

await sleep(15);
printHeader('覆盖写入 v2，并向两个 Lane 发出失效与预热');
await Promise.all([
  lanes.safe.overwrite({ key, value: 'CLI 覆盖值', warmKeys: lanes.warmKeys }),
  lanes.naive.overwrite({ key, value: 'CLI 覆盖值', warmKeys: lanes.warmKeys }),
]);

await Promise.all(queries);
await verify('I', 'verify-immediate', '立即复查', 3);
await Promise.all([lanes.safe.waitForWarmups(), lanes.naive.waitForWarmups()]);
await verify('W', 'verify-warm', '预热后复查', 2);

printHeader('结果');
printLane(lanes.safe);
printLane(lanes.naive);

const safeStale = lanes.safe.staleHitCount();
const naiveStale = lanes.naive.staleHitCount();
console.log('\n结论:');
console.log(`- 目标方案陈旧缓存命中: ${safeStale}（应为 0）`);
console.log(`- 朴素对照陈旧缓存命中: ${naiveStale}（竞态时序下应 > 0）`);
console.log(`- 预热峰值均未超过上限 2: safe=${lanes.safe.warmup.peak}, naive=${lanes.naive.warmup.peak}`);
