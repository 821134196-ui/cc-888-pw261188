# 分片缓存热点与失效竞态对照台

一个零第三方依赖的 Node.js 模拟器 + 中文对照页，用来演示：

- 缓存按 key 分片，热点 key 的同代并发 miss 通过 singleflight 合并为一次回源；
- 本地源库模拟器执行覆盖写入，并产生单调递增版本；
- 当缓存失效先于迟到的回源结果到达时，安全缓存不会把陈旧结果重新回填；
- 覆盖写入触发多 key 预热时，信号量把预热并发限制在配置值以内；
- 页面并发发出查询和中途覆盖写入，实时显示缓存命中、实际回源、单飞共享、拦截、陈旧命中以及每个响应实际读到的版本。

## 运行

```bash
npm start
# 打开 http://localhost:3000
```

可通过环境变量改端口：

```bash
PORT=4173 npm start
```

也可以直接运行终端竞态演示：

```bash
npm run demo
```

运行核心单元测试：

```bash
npm test
```

## 页面操作

点击 **“并发查询 → 中途覆盖写入”**，页面会同时运行两个完全相同初始状态的 Lane：

| Lane | 策略 | 预期 |
| --- | --- | --- |
| 目标方案 | 分片 Map、key 级 singleflight、epoch + 版本水位提交栅栏、预热信号量 | 迟到 v1 被拦截，缓存中始终没有陈旧命中；预热活跃数不超过上限 |
| 朴素对照 | 分片 Map，但每次 miss 都回源，回源结束后无条件 `set` | 复现“v2 已写入并失效，v1 晚归后又被种回缓存”，后续查询出现陈旧命中 |

页面还支持：

- 调整并发查询数、分片数、预热并发上限和各类延迟；
- 只发一轮并发查询；
- 只执行覆盖写入并触发预热；
- 查看每个分片的缓存条目版本、失效 epoch、版本水位和在途回源数；
- 查看请求结果表与完整时序事件。

也可使用自动演示链接：

```text
http://localhost:3000/?autorun=1
```

## 关键正确性协议

一次安全读取的顺序如下：

1. 计算 key 所在分片并查询缓存。
2. miss 时记录该 key 当前的 `epoch`，同一 epoch 的并发请求共享一个回源 Promise。
3. 调用本地源库；源库在 I/O 开始时取得已提交行快照，再等待模拟延迟。
4. 覆盖写入使源库版本从 v1 增至 v2。
5. 缓存失效推进 `epoch`，并把已失效的最高版本 v2 写入 `watermark`。
6. 旧回源返回 v1，提交回填前同步检查：

```text
当前 epoch === 回源开始时 epoch
row.version >= invalidationWatermark
row.version >= 现有缓存版本
```

任一条件不满足即丢弃结果并计入 **回填拦截**，不会执行 `cache.set`。

失效后的预热会观察到新的 epoch，因此不会 joining 到旧一代回源；它会启动新一代加载，并受预热信号量约束。

## 代码结构

```text
src/core.js          同构核心：Semaphore / SourceDB / ShardedCache / SimulationLane
public/index.html    对照页结构
public/styles.css    响应式样式（含暗色模式）
public/app.js        页面渲染、并发实验编排
server.js            零依赖静态服务器与 /api/health
scripts/demo.mjs     终端竞态演示
test/core.test.js    Node 内置测试
```

## 说明

页面中的源库和缓存运行在浏览器事件循环中，查询是真实的异步并发调用；使用定时器延迟模拟源库 I/O。这样可以避开浏览器对同一 HTTP/1.1 Origin 的连接数限制，稳定复现多请求在途时的失效竞态。核心逻辑同时可被 Node 测试和 CLI 脚本复用。
