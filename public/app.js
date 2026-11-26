import { createComparisonLanes, hashShard, sleep } from '/core.js';

const form = document.querySelector('#experiment-form');
const laneGrid = document.querySelector('#lane-grid');
const verdictBar = document.querySelector('#verdict-bar');
const runStatus = document.querySelector('#run-status');
const raceButton = document.querySelector('#btn-race');
const queryButton = document.querySelector('#btn-query');
const writeButton = document.querySelector('#btn-write');
const resetButton = document.querySelector('#btn-reset');

const sliderOutputs = [
  ['input-concurrency', 'concurrency-value', (value) => value],
  ['input-shards', 'shards-value', (value) => value],
  ['input-warm-concurrency', 'warm-concurrency-value', (value) => value],
  ['input-source-delay', 'source-delay-value', (value) => `${value} ms`],
  ['input-write-delay', 'write-delay-value', (value) => `${value} ms`],
  ['input-warm-delay', 'warm-delay-value', (value) => `${value} ms`],
];

function readConfig() {
  const number = (id) => Number(document.querySelector(`#${id}`).value);
  return {
    key: document.querySelector('#input-key').value.trim() || 'hot:sku-888',
    value: document.querySelector('#input-value').value,
    concurrency: number('input-concurrency'),
    shards: number('input-shards'),
    warmConcurrency: number('input-warm-concurrency'),
    sourceDelay: number('input-source-delay'),
    writeDelay: number('input-write-delay'),
    warmDelay: number('input-warm-delay'),
  };
}

function makeLanes(config) {
  return createComparisonLanes({
    key: config.key,
    shardCount: config.shards,
    warmupConcurrency: config.warmConcurrency,
    sourceLatencyMs: config.sourceDelay,
    warmLatencyMs: config.warmDelay,
    warmCount: 6,
  });
}

let config = readConfig();
let lanes = makeLanes(config);
let isRunning = false;
const eventStick = new Map([
  ['safe-events', true],
  ['naive-events', true],
]);

for (const [inputId, outputId, format] of sliderOutputs) {
  const input = document.querySelector(`#${inputId}`);
  const output = document.querySelector(`#${outputId}`);
  const update = () => {
    output.textContent = format(input.value);
  };
  input.addEventListener('input', update);
  update();
}

function esc(value) {
  return String(value ?? '')
    .replaceAll('&', '&amp;')
    .replaceAll('<', '&lt;')
    .replaceAll('>', '&gt;')
    .replaceAll('"', '&quot;')
    .replaceAll("'", '&#39;');
}

function shortKey(key) {
  const text = String(key ?? '');
  return text.length > 18 ? `${text.slice(0, 9)}…${text.slice(-7)}` : text;
}

function sourceView(operation) {
  if (operation.kind === 'write') return { label: '覆盖写入', className: 'source-write' };
  switch (operation.servedBy) {
    case 'cache':
      return { label: '命中缓存', className: 'source-cache' };
    case 'source-leader':
      return operation.blocked
        ? { label: '回源 · 旧结果拦截', className: 'source-leader' }
        : { label: '实际回源', className: 'source-leader' };
    case 'source-shared':
      return { label: '单飞共享', className: 'source-shared' };
    case 'error':
      return { label: '错误', className: 'source-error' };
    default:
      return { label: operation.servedBy ?? '未知', className: 'source-error' };
  }
}

function judgementView(operation) {
  if (operation.kind === 'write') {
    return { tone: 'judgement-good', text: '源库已提交，缓存已失效' };
  }
  if (operation.error) return { tone: 'judgement-bad', text: esc(operation.error) };
  if (operation.servedBy === 'cache' && operation.stale) {
    return { tone: 'judgement-bad', text: '✕ 命中了陈旧版本' };
  }
  if (operation.blocked) {
    return { tone: 'judgement-warning', text: '⚠ 旧回源已丢弃，未回种' };
  }
  if (operation.stale && operation.filled) {
    return { tone: 'judgement-bad', text: '✕ 旧版本已无条件回填，污染缓存' };
  }
  if (operation.stale) {
    return { tone: 'judgement-warning', text: '调用方读到旧版，但未形成陈旧缓存命中' };
  }
  if (operation.servedBy === 'cache') return { tone: 'judgement-good', text: '✓ 缓存版本为最新' };
  if (operation.servedBy === 'source-shared') return { tone: 'judgement-good', text: '同代请求合并，未重复回源' };
  if (operation.filled) return { tone: 'judgement-good', text: '✓ 新版本已回填' };
  return { tone: '', text: '—' };
}

function versionBadge(version, latestVersion) {
  if (version === null || version === undefined) {
    return '<span class="version-badge version-neutral">无版本</span>';
  }
  let className = 'version-neutral';
  let title = '版本尚未与源库比较';
  if (latestVersion !== null && latestVersion !== undefined) {
    if (version < latestVersion) {
      className = 'version-stale';
      title = `陈旧：源库最新为 v${latestVersion}`;
    } else {
      className = 'version-current';
      title = '与源库最新版本一致';
    }
  }
  return `<span class="version-badge ${className}" title="${esc(title)}">v${esc(version)}</span>`;
}

function kpi(label, value, note = '', valueClass = '', testId = '') {
  return `
    <div class="kpi" ${testId ? `data-testid="${esc(testId)}"` : ''}>
      <span class="kpi-label">${esc(label)}</span>
      <span class="kpi-value ${valueClass}">${esc(value)}</span>
      ${note ? `<span class="kpi-note">${note}</span>` : '<span class="kpi-note">&nbsp;</span>'}
    </div>
  `;
}

function laneVerdictTemplate(snapshot) {
  let tone = 'idle';
  let title = '等待并发实验';
  let text = '点击主按钮，观察失效先于回源返回时的提交检查。';

  if (snapshot.id === 'safe') {
    if (snapshot.staleHits > 0) {
      tone = 'bad';
      title = '检测到陈旧缓存命中';
      text = `有 ${snapshot.staleHits} 次命中的版本低于源库；这在目标协议中不应发生。`;
    } else if (snapshot.cache.totals.blocked > 0) {
      tone = 'good';
      title = '防护生效：陈旧结果未回种';
      text = `已拦截 ${snapshot.cache.totals.blocked} 个越代/低版本回填，陈旧缓存命中为 0。`;
    } else if (snapshot.cache.totals.sourceLoads > 0) {
      tone = 'idle';
      title = '回源正在进行';
      text = '等待源库延迟返回；随后可看到 epoch/版本水位检查。';
    }
  } else if (snapshot.staleHits > 0) {
    tone = 'bad';
    title = '已复现：陈旧 v1 被重新放回缓存';
    text = `朴素无条件回填后，出现 ${snapshot.staleHits} 次陈旧缓存命中。`;
  } else if (snapshot.operations.some((op) => op.phase === 'race-query')) {
    tone = 'idle';
    title = '竞态窗口可能未命中';
    text = '若未出现陈旧命中，可调大“查询回源延迟”或调小“写入提前量”后重试。';
  }

  return `
    <div class="lane-verdict" data-tone="${tone}" data-testid="${snapshot.id}-verdict">
      <strong>${esc(title)}</strong>
      <span>${esc(text)}</span>
    </div>
  `;
}

function shardTemplate(snapshot, currentConfig) {
  const hotShard = hashShard(currentConfig.key, snapshot.cache.shardCount);
  return `
    <section class="subpanel">
      <h3 class="subpanel-title">
        <span>分片缓存槽</span>
        <span>${snapshot.cache.shardCount} shards · key → #${hotShard}</span>
      </h3>
      <div class="shard-grid" data-scroll-key="${snapshot.id}-shards">
        ${snapshot.cache.shards
          .map((shard) => {
            const entries = shard.entries.length
              ? shard.entries
                  .map(
                    (entry) => `
                      <div class="cache-entry ${entry.stale ? 'is-stale' : ''}" title="${esc(entry.key)}">
                        <span class="cache-entry-key">${esc(shortKey(entry.key))}</span>
                        ${versionBadge(entry.version, entry.latestVersion)}
                      </div>
                    `,
                  )
                  .join('')
              : '<div class="empty-hint">空槽</div>';

            const markers = shard.markers.length
              ? `<div class="marker-list">${shard.markers
                  .map(
                    (marker) =>
                      `<span class="marker-chip" title="${esc(marker.key)}：epoch=${marker.epoch}, watermark=v${marker.watermark}, activeRuns=${marker.activeRuns}">
                        ${esc(shortKey(marker.key))} · e${marker.epoch} · ≥v${marker.watermark}${marker.activeRuns ? ` · ⏳${marker.activeRuns}` : ''}
                      </span>`,
                  )
                  .join('')}</div>`
              : '';

            return `
              <article class="shard ${shard.index === hotShard ? 'is-hot' : ''}">
                <div class="shard-head">
                  <strong>#${shard.index}</strong>
                  <span class="shard-metric" title="命中 / 回源 / 拦截 / 活跃回源">
                    H${shard.stats.hits} · DB${shard.stats.sourceLoads} · B${shard.stats.blocked}
                    ${shard.activeLoads ? ` · ⏳${shard.activeLoads}` : ''}
                  </span>
                </div>
                ${entries}
                ${markers}
              </article>
            `;
          })
          .join('')}
      </div>
    </section>
  `;
}

function warmupTemplate(snapshot) {
  const warm = snapshot.warmup;
  const slots = Array.from({ length: warm.max }, (_, index) => {
    const active = index < warm.active;
    return `<span class="meter-slot ${active ? 'is-active' : ''}" title="${active ? '预热执行中' : '空闲名额'}"></span>`;
  }).join('');

  const tasks = snapshot.warmupTasks.length
    ? snapshot.warmupTasks
        .map(
          (task) => `
            <div class="warm-task" title="${esc(task.reason)}">
              <span class="warm-task-key">${esc(shortKey(task.key))}</span>
              ${versionBadge(task.version, snapshot.db.rows.find((row) => row.key === task.key)?.version ?? null)}
              <span class="task-state" data-state="${esc(task.state)}">${warmTaskLabel(task.state)}</span>
            </div>
          `,
        )
        .join('')
    : '<div class="empty-hint">覆盖写入后，关联 key 的预热任务会在这里排队/运行。</div>';

  return `
    <section class="subpanel">
      <h3 class="subpanel-title"><span>更新触发预热 · 并发信号量</span><span>limit ${warm.max}</span></h3>
      <div class="meter-block">
        <div>
          <div class="meter-line">
            <span>活跃预热任务</span>
            <output data-testid="${snapshot.id}-warm-active">${warm.active} / ${warm.max}</output>
          </div>
          <div class="meter-slots" role="img" aria-label="${warm.active} 个活跃，上限 ${warm.max}">${slots}</div>
        </div>
        <div class="meter-line">
          <span>排队 ${warm.queued} · 峰值 ${warm.peak} · 已完成 ${warm.completed}</span>
          <span>启动 ${warm.started}</span>
        </div>
        <div class="warm-task-list" data-scroll-key="${snapshot.id}-warm">${tasks}</div>
      </div>
    </section>
  `;
}

function warmTaskLabel(state) {
  return {
    queued: '排队中',
    running: '执行中',
    done: '完成',
    blocked: '被新失效拦截',
    failed: '失败',
  }[state] ?? state;
}

function operationsTemplate(snapshot) {
  const rows = snapshot.operations
    .map((operation) => {
      const source = sourceView(operation);
      const judgement = judgementView(operation);
      const rowClass = operation.stale && operation.servedBy === 'cache'
        ? 'row-stale'
        : operation.blocked
          ? 'row-blocked'
          : '';
      return `
        <tr class="${rowClass}" data-testid="${snapshot.id}-op-row">
          <td class="mono">${esc(operation.requestId)}</td>
          <td>${esc(operation.phaseLabel)}</td>
          <td class="mono" title="${esc(operation.key)}">${esc(shortKey(operation.key))}</td>
          <td><span class="source-pill ${source.className}">${esc(source.label)}</span></td>
          <td class="mono">${versionBadge(operation.version, operation.comparedVersion ?? operation.latestVersion)}</td>
          <td class="mono">${operation.latestVersion === null ? '—' : `v${esc(operation.latestVersion)}`}</td>
          <td class="mono">${Number.isFinite(operation.durationMs) ? `${operation.durationMs}ms` : '—'}</td>
          <td><span class="judgement ${judgement.tone}">${judgement.text}</span></td>
        </tr>
      `;
    })
    .join('');

  return `
    <section class="subpanel">
      <h3 class="subpanel-title">
        <span>请求结果：命中 / 回源 / 实际读到的版本</span>
        <span>${snapshot.operations.length} records</span>
      </h3>
      <div class="table-wrap" data-scroll-key="${snapshot.id}-ops" data-testid="${snapshot.id}-operations">
        <table>
          <thead>
            <tr>
              <th>请求</th>
              <th>阶段</th>
              <th>Key</th>
              <th>来源</th>
              <th>实际版本</th>
              <th>源库最新</th>
              <th>耗时</th>
              <th>判定</th>
            </tr>
          </thead>
          <tbody>${rows || '<tr><td colspan="8" class="empty-hint">暂无请求</td></tr>'}</tbody>
        </table>
      </div>
    </section>
  `;
}

function eventsTemplate(snapshot) {
  const events = snapshot.events
    .map(
      (event) => `
        <div class="event-line" data-type="${esc(event.type)}">
          <span class="event-time">${esc(event.wall)}</span>
          <span><span class="event-type">${esc(event.type)}</span>${esc(event.message)}</span>
        </div>
      `,
    )
    .join('');

  return `
    <section class="subpanel">
      <h3 class="subpanel-title"><span>时序事件</span><span>latest ${snapshot.events.length}</span></h3>
      <div class="event-log" data-scroll-key="${snapshot.id}-events" data-testid="${snapshot.id}-events">
        ${events || '<div class="empty-hint">暂无事件</div>'}
      </div>
    </section>
  `;
}

function laneTemplate(lane) {
  const snapshot = lane.snapshot();
  const totals = snapshot.cache.totals;
  const staleHits = snapshot.staleHits;

  return `
    <article class="lane lane-variant-${snapshot.variant}" data-testid="lane-${snapshot.id}">
      <header class="lane-header">
        <div class="lane-title-row">
          <h2 class="lane-title"><span class="lane-dot" aria-hidden="true"></span>${esc(snapshot.label)}</h2>
          <span class="lane-tag">${snapshot.guarded ? 'guarded cache' : 'baseline cache'}</span>
        </div>
        <p class="lane-description">${esc(snapshot.description)}</p>
      </header>

      ${laneVerdictTemplate(snapshot)}

      <div class="lane-body">
        <div class="kpi-grid">
          ${kpi('缓存命中', totals.hits, `命中率 ${hitRate(snapshot)}`, totals.hits ? 'is-good' : '', `${snapshot.id}-hits`)}
          ${kpi('实际回源', totals.sourceLoads, `合并 ${totals.coalesced} 个等待者`, 'is-accent', `${snapshot.id}-source-loads`)}
          ${kpi('未命中', totals.misses, `回填 ${totals.fills}`, '', `${snapshot.id}-misses`)}
          ${kpi('陈旧命中', staleHits, `拦截 ${totals.blocked}`, staleHits ? 'is-danger' : totals.blocked ? 'is-good' : '', `${snapshot.id}-stale-hits`)}
          ${kpi('失效次数', totals.invalidations, `缓存条目 ${totals.entries}`, '', `${snapshot.id}-invalidations`)}
          ${kpi('回填拦截', totals.blocked, snapshot.guarded ? 'epoch + version' : '对照不拦截', totals.blocked ? 'is-good' : '', `${snapshot.id}-blocked`)}
          ${kpi('源库读取', snapshot.db.totalReads, `峰值并发 ${snapshot.db.peakActiveReads}`, '', `${snapshot.id}-db-reads`)}
          ${kpi('预热峰值', snapshot.warmup.peak, `当时上限 ${snapshot.warmup.peakLimit} · 当前 ${snapshot.warmup.max}`, snapshot.warmup.peak > snapshot.warmup.peakLimit ? 'is-danger' : '', `${snapshot.id}-warm-peak`)}
        </div>

        <div class="panel-grid">
          ${shardTemplate(snapshot, config)}
          ${warmupTemplate(snapshot)}
        </div>

        ${operationsTemplate(snapshot)}
        ${eventsTemplate(snapshot)}
      </div>
    </article>
  `;
}

function hitRate(snapshot) {
  const requests = snapshot.operations.filter((op) => op.kind === 'query').length;
  const hits = snapshot.operations.filter((op) => op.kind === 'query' && op.servedBy === 'cache').length;
  if (!requests) return '—';
  return `${Math.round((hits / requests) * 100)}%`;
}

function globalVerdictTemplate() {
  const safe = lanes.safe.snapshot();
  const naive = lanes.naive.snapshot();
  const safeOk = safe.staleHits === 0;
  const raceObserved = safe.cache.totals.blocked > 0 || naive.staleHits > 0;
  const correctnessPending = safe.operations.length === 0 && naive.operations.length === 0;

  const warmPending = safe.warmup.started === 0 && naive.warmup.started === 0;
  const warmOk =
    safe.warmup.peak <= safe.warmup.peakLimit && naive.warmup.peak <= naive.warmup.peakLimit;

  const correctnessClass = correctnessPending ? 'verdict-idle' : safeOk ? 'verdict-good' : 'verdict-bad';
  const correctnessIcon = correctnessPending ? '○' : safeOk ? '✓' : '!';
  const correctnessTitle = correctnessPending
    ? '等待并发查询与覆盖写入'
    : `失效先到 / 回源晚归：${safeOk ? '目标分片缓存未产生陈旧命中' : '目标缓存出现陈旧命中'}`;

  const warmClass = warmPending ? 'verdict-idle' : warmOk ? 'verdict-good' : 'verdict-bad';
  const warmIcon = warmPending ? '○' : warmOk ? '✓' : '!';
  const warmTitle = warmPending
    ? '预热信号量待命'
    : `更新预热并发：安全峰值 ${safe.warmup.peak}/${safe.warmup.peakLimit} · 朴素峰值 ${naive.warmup.peak}/${naive.warmup.peakLimit}`;

  return `
    <div class="verdict ${correctnessClass}" data-testid="correctness-verdict">
      <span class="verdict-icon" aria-hidden="true">${correctnessIcon}</span>
      <div>
        <h3>${esc(correctnessTitle)}</h3>
        <p>${
          correctnessPending
            ? '运行主实验后，这里会验收“旧回源不得重新污染缓存”。'
            : raceObserved
              ? `安全 Lane 拦截 ${safe.cache.totals.blocked} 次越代回填；朴素 Lane 陈旧命中 ${naive.staleHits} 次。`
              : '尚未观察到完整竞态；可调大查询延迟或减小写入提前量后重试。'
        }</p>
      </div>
    </div>
    <div class="verdict ${warmClass}" data-testid="warmup-verdict">
      <span class="verdict-icon" aria-hidden="true">${warmIcon}</span>
      <div>
        <h3>${esc(warmTitle)}</h3>
        <p>${
          warmPending
            ? '覆盖写入后，多 key 预热任务将经过信号量排队。'
            : warmOk
              ? `信号量未在当次配置上限内超卖；当前上限 ${safe.warmup.max}，排队任务会在名额释放后依次执行。`
              : '检测到预热峰值超过记录的并发上限。'
        }</p>
      </div>
    </div>
  `;
}

function renderLanes() {
  const scrollPositions = new Map();
  laneGrid.querySelectorAll('[data-scroll-key]').forEach((element) => {
    scrollPositions.set(element.dataset.scrollKey, element.scrollTop);
  });

  laneGrid.innerHTML = laneTemplate(lanes.safe) + laneTemplate(lanes.naive);

  laneGrid.querySelectorAll('[data-scroll-key]').forEach((element) => {
    const key = element.dataset.scrollKey;
    if (key.endsWith('-events')) {
      const stick = eventStick.get(key) ?? true;
      if (stick) {
        element.scrollTop = element.scrollHeight;
      } else if (scrollPositions.has(key)) {
        element.scrollTop = scrollPositions.get(key);
      }
      element.addEventListener('scroll', () => {
        const nearBottom = element.scrollHeight - element.scrollTop - element.clientHeight < 48;
        eventStick.set(key, nearBottom);
      });
    } else if (scrollPositions.has(key)) {
      element.scrollTop = scrollPositions.get(key);
    }
  });

  verdictBar.innerHTML = globalVerdictTemplate();
}

function setStatus(state, message) {
  runStatus.dataset.state = state;
  runStatus.textContent = message;
}

function setButtonsRunning(running) {
  isRunning = running;
  for (const button of [raceButton, queryButton, writeButton, resetButton]) {
    button.disabled = running;
  }
  // 运行中冻结全部输入，避免 change 事件重建 lanes，导致旧实验写入新状态视图。
  form.querySelectorAll('input').forEach((input) => {
    input.disabled = running;
  });
  raceButton.textContent = running ? '实验运行中…' : '⚡ 并发查询 → 中途覆盖写入';
  if (!running) {
    raceButton.innerHTML = '<span class="btn-icon" aria-hidden="true">⚡</span>并发查询 → 中途覆盖写入';
  }
}

function refreshLiveSettings() {
  config = readConfig();
  const latency = ({ kind } = {}) => (kind === 'warm' ? config.warmDelay : config.sourceDelay);
  lanes.safe.db.latencyMs = latency;
  lanes.naive.db.latencyMs = latency;
  lanes.safe.warmup.setMax(config.warmConcurrency);
  lanes.naive.warmup.setMax(config.warmConcurrency);
}

function resetExperiment() {
  config = readConfig();
  lanes = makeLanes(config);
  setStatus('idle', '已重置。就绪后可运行主实验，或单独发查询 / 覆盖写入。');
  renderLanes();
}

async function fireVerification(currentLanes, batchSuffix, roundLabel, phase, count) {
  const batchId = `verify-${batchSuffix}-${phase}`;
  const jobs = [];
  for (let i = 1; i <= count; i += 1) {
    jobs.push(
      currentLanes.safe.query({
        key: config.key,
        batchId,
        requestId: `S-${phase}-${i}`,
        phase,
        phaseLabel: roundLabel,
      }),
      currentLanes.naive.query({
        key: config.key,
        batchId,
        requestId: `N-${phase}-${i}`,
        phase,
        phaseLabel: roundLabel,
      }),
    );
  }
  return Promise.all(jobs);
}

async function runRace(event) {
  event?.preventDefault();
  if (isRunning) return;

  config = readConfig();
  setButtonsRunning(true);
  try {
    setStatus('running', '① 正在两栏同时发射并发查询…');
    lanes = makeLanes(config);
    renderLanes();
    const current = lanes;
    const batchId = `race-${Date.now()}`;

  const queryJobs = Array.from({ length: config.concurrency }, (_, index) => {
    const i = index + 1;
    return Promise.all([
      current.safe.query({
        key: config.key,
        batchId,
        requestId: `S-R${i}`,
        phase: 'race-query',
        phaseLabel: '并发查询',
      }),
      current.naive.query({
        key: config.key,
        batchId,
        requestId: `N-R${i}`,
        phase: 'race-query',
        phaseLabel: '并发查询',
      }),
    ]);
  });
  const allQueries = Promise.all(queryJobs);

  await sleep(config.writeDelay);
  setStatus('running', '② 查询已在回源途中；现在覆盖写入 v2、失效缓存并启动限流预热…');
  const writeInput = {
    key: config.key,
    value: config.value,
    batchId,
    warmKeys: current.warmKeys,
    phase: 'race-write',
    phaseLabel: '中途覆盖',
  };
  await Promise.all([current.safe.overwrite(writeInput), current.naive.overwrite(writeInput)]);

  setStatus('running', '③ 等待首批回源返回，检查迟到 v1 是否被提交栅栏拦截…');
  await allQueries;

  setStatus('running', '④ 发射立即复查查询，检验是否命中陈旧缓存…');
  await fireVerification(current, batchId, '立即复查', 'I', 3);
  renderLanes();

  setStatus('running', '⑤ 等待预热任务完成，同时信号量持续限制并发…');
  await Promise.all([current.safe.waitForWarmups(), current.naive.waitForWarmups()]);

  await fireVerification(current, batchId, '预热后复查', 'W', 2);

  const safeSnapshot = current.safe.snapshot();
  const naiveSnapshot = current.naive.snapshot();
  const safeStale = safeSnapshot.staleHits;
  const naiveStale = naiveSnapshot.staleHits;

  if (safeStale === 0 && safeSnapshot.cache.totals.blocked > 0 && naiveStale > 0) {
    setStatus(
      'success',
      `对照完成：安全 Lane 拦截 ${safeSnapshot.cache.totals.blocked} 次陈旧回填且陈旧命中为 0；朴素 Lane 出现 ${naiveStale} 次陈旧命中。`,
    );
  } else if (safeStale === 0 && safeSnapshot.cache.totals.blocked > 0) {
    setStatus(
      'success',
      `安全条件成立：${safeSnapshot.cache.totals.blocked} 次旧结果被拦截，陈旧命中为 0。本轮朴素 Lane 未稳定复现，可调大查询延迟/减小写入提前量。`,
    );
  } else if (safeStale > 0) {
    setStatus('danger', `异常：安全 Lane 出现 ${safeStale} 次陈旧命中，请检查版本栅栏。`);
  } else {
    setStatus(
      'danger',
      '未观察到失效早于回源返回：请把“写入提前量”调到小于“查询回源延迟”，或增大查询延迟后重试。',
    );
  }
  } catch (error) {
    console.error(error);
    setStatus('danger', `实验执行失败：${error?.message ?? error}`);
  } finally {
    setButtonsRunning(false);
    renderLanes();
  }
}

async function runQueriesOnly() {
  if (isRunning) return;
  refreshLiveSettings();
  setButtonsRunning(true);
  try {
    setStatus('running', `向两个 Lane 各发射 ${config.concurrency} 个并发查询…`);
    const current = lanes;
    const batchId = `query-${Date.now()}`;
    const jobs = Array.from({ length: config.concurrency }, (_, index) => {
      const i = index + 1;
      return [
        current.safe.query({ key: config.key, batchId, requestId: `SQ${i}`, phase: 'manual-query', phaseLabel: '并发查询' }),
        current.naive.query({ key: config.key, batchId, requestId: `NQ${i}`, phase: 'manual-query', phaseLabel: '并发查询' }),
      ];
    }).flat();
    await Promise.all(jobs);
    setStatus('success', '并发查询完成。安全 Lane 同代 miss 应只产生一次实际回源。');
    renderLanes();
  } catch (error) {
    console.error(error);
    setStatus('danger', `查询实验失败：${error?.message ?? error}`);
  } finally {
    setButtonsRunning(false);
  }
}

let writeLockUntil = 0;

async function runWriteOnly() {
  const now = Date.now();
  // 防止双击/同步连续 click 把一次“覆盖写入”变成 v2、v3 两次实验。
  if (isRunning || now < writeLockUntil) return;
  writeLockUntil = now + 500;
  writeButton.disabled = true;

  try {
    refreshLiveSettings();
    const current = lanes;
    const batchId = `write-${Date.now()}`;
    await Promise.all([
      current.safe.overwrite({ key: config.key, value: config.value, batchId, warmKeys: current.warmKeys }),
      current.naive.overwrite({ key: config.key, value: config.value, batchId, warmKeys: current.warmKeys }),
    ]);
    setStatus('success', `已覆盖写入 ${config.key}，失效并预热 ${current.warmKeys.length} 个 key；预热并发上限 ${config.warmConcurrency}。`);
    renderLanes();
  } catch (error) {
    console.error(error);
    setStatus('danger', `覆盖写入失败：${error?.message ?? error}`);
  } finally {
    setTimeout(() => {
      if (!isRunning) writeButton.disabled = false;
    }, 500);
  }
}

form.addEventListener('submit', runRace);
queryButton.addEventListener('click', runQueriesOnly);
writeButton.addEventListener('click', runWriteOnly);
resetButton.addEventListener('click', resetExperiment);

for (const id of ['input-source-delay', 'input-warm-delay']) {
  document.querySelector(`#${id}`).addEventListener('change', refreshLiveSettings);
}
document.querySelector('#input-warm-concurrency').addEventListener('change', refreshLiveSettings);
document.querySelector('#input-shards').addEventListener('change', resetExperiment);
document.querySelector('#input-key').addEventListener('change', resetExperiment);

renderLanes();
setInterval(renderLanes, 200);

const params = new URLSearchParams(window.location.search);
if (params.has('autorun')) {
  setTimeout(() => form.requestSubmit(), 400);
}
