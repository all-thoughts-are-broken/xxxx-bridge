# bridge

[xxxx](https://github.com/all-thoughts-are-broken/xxxx)（JM 漫画工具）的 Node.js/TypeScript 宿主桥。

工具本身是一个**被动进程**：stdin 收一行 JSON 请求、stdout 回一行 JSON 帧、
stderr 是日志（协议全貌见 xxxx 仓库 README 第 1 节）。本桥负责 spawn 它，
把「发请求 → 等 Promise」封装成带类型的 API，并处理好协议里所有容易踩的坑：

- 响应乱序 → 按 `task_id` 匹配，迟到响应丢弃
- 背压 → `stdin.write` 返回 false 时暂停写入，等 `drain` 继续
- 超时 → 从消息**真正写入管道**起计时（不含排队时间），默认 30 秒、长任务 30 分钟
- 取消 → 归一成 Promise 拒绝（`code='canceled'`），含"全取消响应帧不带
  task_id"这种协议暗坑的专门处理
- **任务记录防泄漏** → `_pending` / 进度监听都在任务 settle 时立即删除，
  长宿主进程跑上万个任务也不会堆积（可用 `pendingCount` 断言）

## 使用前提

一个 xxxx 的可执行文件，两种给法：

- `binary`：直接给完整路径（推荐，最省事）；
- `binDir` + `baseName`：按 `<baseName>-<goos>-<goarch>[.exe]` 解析 ——
  与 GitHub Release 产物的命名一致，跨平台宿主不用写分支。

`cwd` 影响工具进程的相对路径（字体解析、默认 download/output 目录）；
`env` 原样传给子进程。

```ts
import { CoreBridge } from 'xxxx-bridge'

const bridge = new CoreBridge({
  binary: 'G:/MyProjects/GolangProjects/xxxx/bin/xxxx.exe',
  cwd: 'G:/MyProjects/GolangProjects/xxxx'   // 字体按 cwd 解析
})
```

## 快速开始

```ts
const bridge = new CoreBridge({ binary: './bin/xxxx-linux-amd64' })

console.log(await bridge.version())            // 协议版本，如 "1.0"
console.log(await bridge.commands())           // { version, commands: [...] }

const detail = await bridge.getAlbumDetail(1472136)

const pdf = await bridge.downloadAlbum(
  { id: 1472136, all_chapters: true, merge_chapters: true },
  (p) => process.stdout.write(`\r${p.stage} ${p.done}/${p.total}`)
)
console.log('PDF:', pdf.pdf_path, `${pdf.total_pages} 页`)

await bridge.shutdown()   // 发 shutdown → 等 "bye" → 等进程真正退出
```

## API 总览

| 方法 | 说明 | 默认超时 |
|---|---|---|
| `version()` | 协议版本（**从 commands() 响应取** —— 工具没有独立 version 命令） | 30s |
| `commands()` | `{ version, commands[] }` 完整命令清单 | 30s |
| `configGet()` / `configSet(patch)` | 读配置 / 增量覆盖配置 | 30s |
| `probe()` | 探活，返回 `{ base_url, cdn_host }` | 60s |
| `getAlbumDetail(id)` | 作品详情 | 30s |
| `getComicRead(id)` | 章节阅读页（含每页图片地址） | 30s |
| `getComments(aid, { all_pages?, max_pages? })` | 评论区（翻完所有页较久） | 120s |
| `downloadAlbum(req, onProgress?)` | 下载整本/章节并合成 PDF | 30min |
| `restoreImages(req, onProgress?)` | 还原混淆切图 | 30min |
| `imagesToPDF(req, onProgress?)` | 图片目录/列表 → 单章 PDF | 30min |
| `mergePDFs(req)` | 合并多个 PDF（保留嵌套书签） | 10min |
| `encryptPDF(req)` | PDF 加密 | 30s |
| `renderDetailImage(req, onProgress?)` | 渲染作品详情卡 | 5min |
| `renderCommentImage(req, onProgress?)` | 渲染评论区长图 | 10min |
| `cancel(taskId)` / `cancelAll(timeout?)` | 取消（见下节） | — |
| `shutdown()` / `waitForExit(ms)` / `kill()` | 生命周期（见下节） | — |

参数与结果类型都从 `src/index.ts` 导出（`DownloadAlbumRequest`、`Config`、
`RenderResult` 等）。非快捷命令用通用方法：

```ts
const result = await bridge.call<MyType>('some_command', { ...params }, {
  timeout: 60_000,
  onProgress: (p) => { /* p: { task_id, stage, done, total, msg? } */ }
})
// opts 也可以直接传数字：bridge.call('probe', undefined, 60_000)
```

## 进度

给任何长任务传 `onProgress`，收到 `event: "progress"` 帧时按 `data.task_id`
分发。**回调随任务 settle 自动移除**，不需要手动退订；另有全局 `progress`
事件（`bridge.on('progress', ...)`）不分任务广播。

## 取消

```ts
// 精确取消：task_id 从 onProgress 回调的 p.task_id 拿（call 不返回 id）
let myTaskId: number | undefined
const p = bridge.downloadAlbum(req, (d) => { myTaskId ??= d.task_id })
setTimeout(() => myTaskId && bridge.cancel(myTaskId), 10_000)
await p   // 以 CoreBridgeError(code='canceled') 拒绝

// 全部取消
const { canceled } = await bridge.cancelAll()
```

- `cancel(id)` 发 `{"cmd":"cancel","task_id":id}`。宿主会收到两帧：先是
  cancel 自己的响应 `{result:{canceled:n}}`（落到目标任务 id 上），随后目标
  任务以 `error_code:"canceled"` 报错。桥把这一切归一成**目标任务的一个
  Promise 拒绝**；`canceled:0`（任务其实已经自己跑完）则放行正常结果帧。
- `cancelAll()` 发的是**不带 task_id** 的帧 —— 这是协议契约：全取消的判据
  是 `task_id` 省略或 null，**发数字 0 不是全取消**（会被当普通 id 精确匹配，
  永远查不到）。且全取消的响应帧**不带 task_id 字段**
  （`{"result":{"canceled":3}}`），桥按帧形状专门识别（`_cancelAllWaiter`
  单飞，重复调用拒绝 `bridge:busy`）。
- 被取消任务的最终错误码一定是 `canceled`，优先于任何业务码（取消打断在途
  HTTP 请求时，服务层会就地产生 not_found 之类的错误，但那只是副作用）。

## 错误处理

所有拒绝都是 `CoreBridgeError`，**按 `code` 分支，不要匹配文案**：

| code 来源 | 例子 |
|---|---|
| Go 端 `error_code` | `not_found` / `network` / `api` / `decrypt` / `io` / `canceled` / `timeout` / `invalid_params` …（全表见 xxxx README §1.3） |
| 桥自身（`bridge:` 前缀） | `bridge:timeout`（等待超时）、`bridge:exited`（进程已退出）、`bridge:busy`（cancelAll 单飞冲突） |

```ts
try {
  await bridge.getAlbumDetail(500000)
} catch (e) {
  if (e instanceof CoreBridgeError) {
    switch (e.code) {
      case 'not_found':  /* 作品不存在 */ break
      case 'canceled':   /* 任务被取消 */ break
      default:           /* 其它 */
    }
  }
}
```

## 生命周期

- `shutdown()`：发 `shutdown`（3 秒等 `"bye"`，超时则 SIGTERM），再等进程
  真正退出。**之后实例不可再用**，想继续用请重新 new。
- `waitForExit(ms)`：等退出，超时返回 `null`；`exit` 事件同步广播
  `{ code, signal }`。进程退出时所有在途任务立即以 `bridge:exited` 拒绝。
- `kill()`：SIGKILL，不给自己留后路的那种。
- 事件：`stderr`（日志块）、`exit`、`parse-error`（非 JSON 行）、`error`。

## 防泄漏设计

每个在途请求在内部 Map 里有一条记录、每个 `onProgress` 挂着监听 ——
**任务 settle（响应/超时/进程退出）时全部立即删除**。长期宿主进程跑几万个
任务记录数也不会涨。测试可以断言：

```ts
await bridge.downloadAlbum(req)
assert(bridge.pendingCount === 0)
assert(bridge.progressListenerCount(someTaskId) === 0)
```

## 协议陷阱备忘（桥已处理，写下来防"顺手修复"）

- `convert_images_to_PDF` —— **大小写就是这样**，Go 端历史命名，别统一成小写。
- 工具没有 `version` 命令，协议版本在 `commands()` 响应里（`version()` 快捷
  方法内部就是这么取的）。
- `restore_images` 的 `aid` 必须是**阅读页自身的 id（章节号）**，不是作品号
  —— 传错不报错，还原出来的是花屏。
- 事件帧绝不带顶层 `task_id`，桥靠 `'task_id' in msg` 区分响应与事件。

## 开发

```bash
npm run typecheck   # tsc --noEmit
npm run build       # tsup → dist/（esm + cjs + d.ts）
```
