/**
 * CoreBridge —— xxxx（漫画下载/还原/PDF 工具）的宿主侧通信桥。
 *
 * 工具是被动进程：stdin 收一行 JSON 请求、stdout 回一行 JSON 帧、stderr 是日志。
 * 本桥负责 spawn 它，并把「发请求 → 等 Promise」封装成可读的 API。
 *
 * 协议四条硬约定（对齐 Go 端 internal/protocol）：
 *  1. 响应帧带顶层 task_id；事件帧绝不带 —— 桥用 `'task_id' in msg` 判响应。
 *  2. `error` 是字符串（"错误码: 详情"），机器可读的码在 `error_code`。
 *  3. `shutdown` 先回 result="bye" 的响应帧，进程随后自行退出。
 *  4. 响应顺序不保证（服务端并发执行），必须按 task_id 匹配。
 *
 * 任务记录的生命周期（防泄漏的关键）：
 *  - 每个在途请求在 `_pending` 里有一条记录，**settle（响应/超时/退出）时立即删除**；
 *  - 每个 `onProgress` 回调挂在 `_progress` 里，同样 **settle 时立即删除**。
 *    这两处如果不清理，长宿主进程里成千上万个任务下来会把 Map 撑爆。
 *  - 可用 `pendingCount` / `progressListenerCount()` 在测试里断言无泄漏。
 */
import { spawn, ChildProcessWithoutNullStreams } from 'child_process'
import path from 'path'
import { EventEmitter } from 'events'
import os from 'os'

const GOOS_MAP: Record<string, string> = {
	win32: 'windows',
	darwin: 'darwin',
	linux: 'linux',
	freebsd: 'freebsd'
}

const GOARCH_MAP: Record<string, string> = {
	x64: 'amd64',
	arm64: 'arm64',
	ia32: '386',
	arm: 'arm'
}

// ---------------------------------------------------------------------------
// 协议帧
// ---------------------------------------------------------------------------

/** 请求帧，对应 Go 的 protocol.Request */
export interface GoRequest {
	cmd: string
	task_id: number
	/** JSON 可序列化的任意参数；Go 端作为 json.RawMessage 接收 */
	params?: unknown
}

/** 响应帧，对应 Go 的 protocol.Response */
export interface GoResponse {
	task_id: number
	result?: unknown
	/** 非空表示请求失败，格式 "错误码: 详细描述" */
	error?: string
	/** 机器可读的错误码（bad_request / invalid_params / not_found / network / api / decrypt / io / canceled / timeout / panic / internal） */
	error_code?: string
}

/** 单向事件帧，对应 Go 的 protocol.Event。绝不带顶层 task_id。 */
export interface GoEvent {
	event: string
	data?: unknown
}

/** event=progress 时 data 的结构（Go 的 protocol.ProgressData） */
export interface ProgressData {
	task_id: number
	/** 阶段名：probe / download / restore / pdf / merge */
	stage: string
	done: number
	total: number
	/** 人类可读的阶段说明 */
	msg?: string
}

type GoMessage = GoResponse | GoEvent

// ---------------------------------------------------------------------------
// 错误
// ---------------------------------------------------------------------------

/** 桥抛出的所有错误都带机器可读的 code，调用方应基于 code 分支而不是匹配文案 */
export class CoreBridgeError extends Error {
	/** Go 端 error_code；桥自身产生的错误用 bridge: 前缀 */
	readonly code: string
	constructor(code: string, message: string) {
		super(message)
		this.name = 'CoreBridgeError'
		this.code = code
	}
}

// ---------------------------------------------------------------------------
// 在途任务记录 —— settle 时必须删除，否则长进程下会无限堆积
// ---------------------------------------------------------------------------

interface Pending {
	method: string
	/** 超时毫秒数；计时器推迟到消息真正写入管道才启动 */
	timeout: number
	timer: NodeJS.Timeout | null
	resolve: (value: unknown) => void
	reject: (reason: Error) => void
}

type ProgressListener = (p: ProgressData) => void

export interface CoreBridgeOptions {
	/** 可执行文件完整路径。给出后忽略 binDir/baseName */
	binary?: string
	/** 二进制所在目录，配合 baseName 按 <baseName>-<goos>-<goarch>[.exe] 解析 */
	binDir?: string
	/** 二进制基础名，默认 'xxxx' */
	baseName?: string
	/** 子进程工作目录（影响相对路径：字体解析、默认 download/output 目录） */
	cwd?: string
	/** 子进程环境变量 */
	env?: NodeJS.ProcessEnv
}

export interface CallOptions {
	/** 超时毫秒数，从消息真正写入管道开始计时（不含排队时间）。默认 30_000 */
	timeout?: number
	/** 进度回调；任务 settle 时自动移除，无需手动退订 */
	onProgress?: ProgressListener
}

/** 类型化事件表，供 on() 推断 */
export interface CoreEvents {
	stderr: (chunk: string) => void
	exit: (code: number | null, signal: NodeJS.Signals | null) => void
	'parse-error': (line: string, err: unknown) => void
	error: (err: Error) => void
	/** 全局进度广播（不管归属哪个任务） */
	progress: (p: ProgressData) => void
}

export interface Core {
	on<K extends keyof CoreEvents>(event: K, listener: CoreEvents[K]): this
	on(event: string | symbol, listener: (...args: any[]) => void): this
}

// ---------------------------------------------------------------------------
// 快捷方法的参数/结果类型（对齐 Go 端 service 层的请求结构体）
// ---------------------------------------------------------------------------

export interface Config {
	proxy?: string
	base_url?: string
	cdn_host?: string
	app_version?: string
	secret?: string
	user_agent?: string
	timeout_sec?: number
	probe_aid?: number
	download_dir?: string
	output_dir?: string
	workers?: number
	max_retries?: number
	skip_existing?: boolean
	scramble_id?: number
	cache_ttl_days?: number
	pdf_password?: string
	pdf_owner_password?: string
	pdf_max_page_height?: number
	pdf_layout?: 'single' | 'paged'
	pdf_per_image_bookmark?: boolean
	/** 评论图最多抓多少页评论（一页约 10 条）；3 = 旧版行为 */
	comment_max_pages?: number
	/** 详情卡封面的高斯模糊半径（逻辑像素）；0 = 不模糊 */
	cover_blur?: number
	/** 渲染前把繁体中文转成简体 */
	simplify_chinese?: boolean
	font_regular?: string
	font_bold?: string
	[key: string]: unknown
}

export interface AlbumDetailRequest {
	id: number
}

export interface AlbumCommentsRequest {
	aid: number
	all_pages?: boolean
	max_pages?: number
}

export interface CommentList {
	aid: number
	total: number
	comments: unknown[]
	pages: number
	failed_pages?: number[]
}

export interface ReadPageRequest {
	id: number
}

export interface DownloadAlbumRequest {
	/** 作品号或章节号 */
	id: number
	all_chapters?: boolean
	chapter_ids?: number[]
	max_chapters?: number
	merge_chapters?: boolean
	raw_dir?: string
	output_dir?: string
	output_pdf?: string
	restore_format?: 'jpg' | 'png'
	keep_raw?: boolean
	pdf_password?: string
	pdf_owner_password?: string
}

export interface DownloadAlbumResult {
	aid: number
	name: string
	chapters: unknown[]
	pdf_path?: string
	pdf_paths?: string[]
	encrypted: boolean
	total_pages: number
	failed_total: number
	elapsed_ms: number
}

export interface RestoreImagesRequest {
	/** 必须是阅读页自身的 id（章节号），不是作品号 —— 传错不报错，还原出花屏 */
	aid: number
	scramble_id?: number
	input_dir?: string
	images?: string[]
	output_dir: string
	format?: 'jpg' | 'png'
	workers?: number
	skip_existing?: boolean
}

export interface RestoreResult {
	total: number
	restored: number
	failed: number
	[key: string]: unknown
}

export interface ConvertImagesToPDFRequest {
	images?: string[]
	input_dir?: string
	output_path: string
	chapter?: string
	layout?: 'single' | 'paged'
	per_image_bookmark?: boolean
	max_page_height?: number
}

export interface MergePDFRequest {
	inputs: string[]
	output_path: string
	password?: string
	owner_password?: string
}

export interface EncryptPDFRequest {
	input_path: string
	output_path: string
	password: string
	owner_password?: string
}

export interface RenderImageRequest {
	aid: number
	output_path: string
	scale?: number
	/**
	 * 覆盖配置里的封面高斯模糊半径（逻辑像素）；0 = 不模糊。
	 * 不传用配置的 cover_blur。只对 renderDetailImage 生效。
	 */
	cover_blur?: number
}

export interface RenderResult {
	output_path: string
	width: number
	height: number
	elapsed_ms: number
}

export interface CommandsResult {
	version: string
	commands: string[]
}

export interface ProbeResult {
	base_url: string
	cdn_host: string
}

// 长任务（下载/还原/合成）的默认超时：30 分钟。查询类保持 30 秒。
const LONG_TIMEOUT = 30 * 60 * 1000
const DEFAULT_TIMEOUT = 30_000

export class CoreBridge extends EventEmitter implements Core {
	private _id = 0
	private readonly _pending = new Map<number, Pending>()
	/** task_id → 该任务的进度回调集合。任务 settle 时整组删除 */
	private readonly _progress = new Map<number, Set<ProgressListener>>()
	/** 已请求取消的任务。其响应若带 {canceled:n}，把原来的 Promise 转成拒绝 */
	private readonly _cancelRequested = new Set<number>()
	private _buffer = ''
	/** 全取消响应的等待者（该帧不带 task_id，无法走常规匹配） */
	private _cancelAllWaiter: {
		resolve: (r: { canceled: number }) => void
		reject: (reason: Error) => void
		timer: NodeJS.Timeout
	} | null = null
	private _queue: { id: number | null; msg: string }[] = []
	private _paused = false
	private _exitInfo: { code: number | null; signal: NodeJS.Signals | null } | null = null
	private _exitWaiters: ((info: { code: number | null; signal: NodeJS.Signals | null }) => void)[] = []
	private readonly _proc: ChildProcessWithoutNullStreams
	private _exited = false

	constructor(options: CoreBridgeOptions | string = {}, binDir?: string) {
		super()
		// 兼容旧签名 new CoreBridge(baseName, binDir)
		const opts: CoreBridgeOptions =
			typeof options === 'string' ? { baseName: options, binDir } : options

		const binary =
			opts.binary ??
			this._resolveCoreBinary(opts.baseName ?? 'xxxx', opts.binDir ?? '.')

		this._proc = spawn(binary, [], {
			stdio: ['pipe', 'pipe', 'pipe'],
			cwd: opts.cwd,
			env: opts.env
		})
		this._setupHandlers()
	}

	/** 在途任务数。健康状态下做完一批任务后应回到 0 */
	get pendingCount(): number {
		return this._pending.size
	}

	/** 指定任务的进度回调数量（应随任务 settle 归零） */
	progressListenerCount(taskId: number): number {
		return this._progress.get(taskId)?.size ?? 0
	}

	private _resolveCoreBinary(baseName: string, binDir: string): string {
		const goos = GOOS_MAP[os.platform()]
		if (!goos) throw new Error(`Unsupported platform: ${os.platform()}`)

		const goarch = GOARCH_MAP[os.arch()]
		if (!goarch) throw new Error(`Unsupported arch: ${os.arch()}`)

		const ext = goos === 'windows' ? '.exe' : ''
		return path.join(binDir, `${baseName}-${goos}-${goarch}${ext}`)
	}

	private _setupHandlers(): void {
		this._proc.stdout.on('data', (chunk: Buffer) => this._onData(chunk))

		this._proc.stderr.on('data', (chunk: Buffer) => {
			this.emit('stderr', chunk.toString())
		})

		this._proc.on('exit', (code, signal) => {
			this._exited = true
			this._exitInfo = { code, signal }
			const waiters = this._exitWaiters
			this._exitWaiters = []
			// 进程没了：拒绝所有在途任务并清空记录与进度监听
			for (const pending of this._pending.values()) {
				if (pending.timer) clearTimeout(pending.timer)
				pending.reject(
					new CoreBridgeError('bridge:exited', `core exited: code=${code} signal=${signal}`)
				)
			}
			this._pending.clear()
			this._progress.clear()
			this._cancelRequested.clear()
			this._queue.length = 0
			if (this._cancelAllWaiter) {
				const w = this._cancelAllWaiter
				this._cancelAllWaiter = null
				clearTimeout(w.timer)
				w.reject(new CoreBridgeError('bridge:exited', 'core exited during cancelAll'))
			}
			for (const w of waiters) w(this._exitInfo)
			this.emit('exit', code, signal)
		})

		this._proc.stdin.on('drain', () => {
			this._paused = false
			this._flush()
		})

		this._proc.stdin.on('error', (err: Error) => {
			this.emit('error', err)
		})

		this._proc.on('error', (err: Error) => {
			this.emit('error', err)
		})
	}

	private _onData(chunk: Buffer): void {
		this._buffer += chunk.toString()
		const lines = this._buffer.split('\n')
		this._buffer = lines.pop() ?? '' // 保留不完整的最后一行

		for (const line of lines) {
			if (!line.trim()) continue
			try {
				const msg = JSON.parse(line) as GoMessage

				if ('task_id' in msg) {
					this._onResponse(msg)
				} else if ('event' in msg && msg.event) {
					this._onEvent(msg)
				} else {
					// 无 task_id 也无 event 的帧：目前只有「全取消」的响应
					// （Go 端零值 TaskID 序列化时被 taskIDPtr 置掉）。见 cancelAll()。
					// 这种帧运行时长得像响应但没有 task_id，类型系统没有它的一席之地，
					// 只好先转 unknown 再读。
					const r = (msg as unknown as { result?: { canceled?: unknown } }).result
					if (this._cancelAllWaiter && r && typeof r.canceled === 'number') {
						const w = this._cancelAllWaiter
						this._cancelAllWaiter = null
						clearTimeout(w.timer)
						w.resolve({ canceled: r.canceled })
					}
				}
			} catch (e) {
				this.emit('parse-error', line, e)
			}
		}
	}

	private _onResponse(msg: GoResponse): void {
		const pending = this._pending.get(msg.task_id)
		if (!pending) return // 超时/取消后的迟到响应：记录已清，忽略即可
		this._pending.delete(msg.task_id)

		// 用户请求过取消，且 Go 回的是 cancel 命令自己的结果帧 —— 转成拒绝。
		// canceled=0 说明任务其实已经自己跑完了（没找到可取消的），让真正的
		// 结果帧继续走正常路径。
		if (this._cancelRequested.delete(msg.task_id) && !msg.error) {
			const r = msg.result as { canceled?: number } | undefined
			if (r && typeof r === 'object' && typeof r.canceled === 'number' && r.canceled > 0) {
				this._clearProgress(msg.task_id)
				if (pending.timer) clearTimeout(pending.timer)
				pending.reject(new CoreBridgeError('canceled', `任务 ${msg.task_id} 已被取消`))
				return
			}
		}

		this._settle(msg.task_id, pending, msg)
	}

	private _onEvent(msg: GoEvent): void {
		// 进度事件按 task_id 分发给该任务的回调（回调挂在 data.task_id 上）
		const data = msg.data as ProgressData | undefined
		if (msg.event === 'progress' && data && typeof data.task_id === 'number') {
			const listeners = this._progress.get(data.task_id)
			if (listeners) {
				for (const fn of listeners) {
					try {
						fn(data)
					} catch (e) {
						this.emit('error', e as Error)
					}
				}
			}
		}
		this.emit(msg.event, msg.data)
	}

	/** settle：清计时器、清进度监听、兑现 Promise。任何完成路径都必须经过这里 */
	private _settle(taskId: number, pending: Pending, msg: GoResponse): void {
		this._clearProgress(taskId)
		if (pending.timer) clearTimeout(pending.timer)
		if (msg.error) {
			pending.reject(new CoreBridgeError(msg.error_code ?? 'internal', msg.error))
		} else {
			pending.resolve(msg.result)
		}
	}

	private _clearProgress(taskId: number): void {
		this._progress.delete(taskId)
	}

	/**
	 * 调用工具命令，返回 Promise<T>。
	 *
	 * @param method  命令名（如 'get_album_detail'，完整清单见 commands()）
	 * @param params  JSON 可序列化参数，可省略
	 * @param opts    timeout / onProgress
	 */
	call<T = unknown>(method: string, params?: unknown, opts: CallOptions | number = {}): Promise<T> {
		// 兼容旧签名 call(method, params, timeoutMs)
		const options: CallOptions = typeof opts === 'number' ? { timeout: opts } : opts
		const timeout = options.timeout ?? DEFAULT_TIMEOUT

		return new Promise<T>((resolve, reject) => {
			if (this._exited) {
				reject(new CoreBridgeError('bridge:exited', 'core 进程已退出，拒绝新请求'))
				return
			}

			const id = ++this._id
			this._pending.set(id, {
				method,
				timeout,
				timer: null,
				resolve: (v: unknown) => resolve(v as T),
				reject
			})
			if (options.onProgress) {
				let set = this._progress.get(id)
				if (!set) {
					set = new Set()
					this._progress.set(id, set)
				}
				set.add(options.onProgress)
			}

			const request: GoRequest = { cmd: method, task_id: id, params }
			this._queue.push({ id, msg: JSON.stringify(request) + '\n' })
			this._flush()
		})
	}

	/** 发送排队消息；write 返回 false 说明管道缓冲已满，等 drain 再继续 */
	private _flush(): void {
		if (this._paused) return
		while (this._queue.length > 0) {
			const { id, msg } = this._queue.shift()!
			const ok = this._proc.stdin.write(msg)
			// 消息已交给管道（write 返回 false 也一样），超时从现在开始计时。
			// id=null 的帧（全取消）没有对应 pending，不需要计时。
			if (id !== null) this._startTimer(id)
			if (!ok) {
				this._paused = true
				break
			}
		}
	}

	private _startTimer(id: number): void {
		const pending = this._pending.get(id)
		if (!pending || pending.timer) return
		const { method, timeout, reject } = pending
		pending.timer = setTimeout(() => {
			this._pending.delete(id)
			this._clearProgress(id)
			reject(new CoreBridgeError('bridge:timeout', `timeout: ${method} (id=${id})`))
		}, timeout)
	}

	// -----------------------------------------------------------------------
	// 快捷方法
	// -----------------------------------------------------------------------

	/** 版本号。工具没有独立的 version 命令，从 commands() 响应里取 */
	async version(timeout = DEFAULT_TIMEOUT): Promise<string> {
		const r = await this.commands(timeout)
		return r.version
	}

	/** 工具支持的完整命令清单 */
	commands(timeout = DEFAULT_TIMEOUT): Promise<CommandsResult> {
		return this.call<CommandsResult>('commands', undefined, timeout)
	}

	/** 当前生效配置 */
	configGet(timeout = DEFAULT_TIMEOUT): Promise<Config> {
		return this.call<Config>('config_get', undefined, timeout)
	}

	/** 增量覆盖配置（只传要改的字段），返回覆盖后的完整配置 */
	configSet(patch: Config, timeout = DEFAULT_TIMEOUT): Promise<Config> {
		return this.call<Config>('config_set', patch, timeout)
	}

	/** 探活：返回当前选中的 API 线路与图片 CDN 域名 */
	probe(timeout = 60_000): Promise<ProbeResult> {
		return this.call<ProbeResult>('probe', undefined, timeout)
	}

	/** 作品详情 */
	getAlbumDetail(id: number, timeout = DEFAULT_TIMEOUT) {
		return this.call<Record<string, unknown>>('get_album_detail', { id } satisfies AlbumDetailRequest, timeout)
	}

	/** 章节阅读页（含每页图片地址与切图阈值） */
	getComicRead(id: number, timeout = DEFAULT_TIMEOUT) {
		return this.call<Record<string, unknown>>('get_comic_read', { id } satisfies ReadPageRequest, timeout)
	}

	/** 评论区（all_pages 时翻完所有页，页多会比较久） */
	getComments(aid: number, opts: Omit<AlbumCommentsRequest, 'aid'> = {}, timeout = 120_000): Promise<CommentList> {
		return this.call<CommentList>('get_album_comment', { aid, ...opts } satisfies AlbumCommentsRequest, timeout)
	}

	/** 下载整本/指定章节并合成 PDF（长任务，默认 30 分钟超时） */
	downloadAlbum(req: DownloadAlbumRequest, onProgress?: ProgressListener, timeout = LONG_TIMEOUT): Promise<DownloadAlbumResult> {
		return this.call<DownloadAlbumResult>('download_album', req, { timeout, onProgress })
	}

	/** 还原混淆切图（长任务） */
	restoreImages(req: RestoreImagesRequest, onProgress?: ProgressListener, timeout = LONG_TIMEOUT): Promise<RestoreResult> {
		return this.call<RestoreResult>('restore_images', req, { timeout, onProgress })
	}

	/** 图片目录/列表 → 单章 PDF（长任务） */
	imagesToPDF(req: ConvertImagesToPDFRequest, onProgress?: ProgressListener, timeout = LONG_TIMEOUT) {
		return this.call<Record<string, unknown>>('convert_images_to_PDF', req, { timeout, onProgress })
	}

	/** 合并多个 PDF 为一本（保留嵌套书签） */
	mergePDFs(req: MergePDFRequest, timeout = 10 * 60_000) {
		return this.call<Record<string, unknown>>('merge_pdf', req, timeout)
	}

	/** 给 PDF 加密 */
	encryptPDF(req: EncryptPDFRequest, timeout = DEFAULT_TIMEOUT) {
		return this.call<Record<string, unknown>>('encrypt_pdf', req, timeout)
	}

	/** 渲染作品详情卡（长任务：要拉封面与详情） */
	renderDetailImage(req: RenderImageRequest, onProgress?: ProgressListener, timeout = 5 * 60_000): Promise<RenderResult> {
		return this.call<RenderResult>('render_album_detail_image', req, { timeout, onProgress })
	}

	/** 渲染评论区长图（长任务：要拉全部表情素材） */
	renderCommentImage(req: RenderImageRequest, onProgress?: ProgressListener, timeout = 10 * 60_000): Promise<RenderResult> {
		return this.call<RenderResult>('render_album_comment_image', req, { timeout, onProgress })
	}

	/**
	 * 取消指定任务。
	 *
	 * 协议约定 cancel 请求的 task_id 就是**要取消的目标**，响应会以同一个
	 * task_id 回来并落在目标任务上 —— 桥在这里做了归一：目标任务的 Promise
	 * 以 code='canceled' 拒绝（而不是解析成 {canceled:n}）。
	 * 注意目标 id 是发起 call 时自增的那个数字；call 不返回 id，
	 * 所以要精确取消单个任务请用带业务判断的 onProgress 里自己记录，或用 cancelAll()。
	 */
	cancel(taskId: number): void {
		if (this._exited) return
		this._cancelRequested.add(taskId)
		this._queue.push({
			id: taskId,
			msg: JSON.stringify({ cmd: 'cancel', task_id: taskId } satisfies GoRequest) + '\n'
		})
		this._flush()
	}

	/**
	 * 取消全部在途任务。
	 *
	 * ⚠️ 协议陷阱：Go 端的「全取消」判据是 `TaskID.IsZero()`，即 task_id
	 * **省略或 null** —— 发数字 0 会被当成普通 id 去精确匹配（永远查不到，
	 * 返回 canceled:0）。另外全取消的响应帧**不带 task_id 字段**（零值
	 * TaskID 序列化时被 taskIDPtr 置掉），所以这里不能走常规的 task_id
	 * 匹配，靠识别「无 task_id 且 result.canceled 为数字」的帧来兑现。
	 */
	cancelAll(timeout = 5_000): Promise<{ canceled: number }> {
		return new Promise((resolve, reject) => {
			if (this._cancelAllWaiter) {
				reject(new CoreBridgeError('bridge:busy', '上一次 cancelAll 还在等响应'))
				return
			}
			const timer = setTimeout(() => {
				const w = this._cancelAllWaiter
				this._cancelAllWaiter = null
				w?.reject(new CoreBridgeError('bridge:timeout', 'cancelAll 响应超时'))
			}, timeout)
			this._cancelAllWaiter = { resolve, reject, timer }
			// 全取消帧不带 task_id；id=null 表示不挂 pending、不计时
			this._queue.push({ id: null, msg: JSON.stringify({ cmd: 'cancel' }) + '\n' })
			this._flush()
		})
	}

	// -----------------------------------------------------------------------
	// 生命周期
	// -----------------------------------------------------------------------

	/** 优雅关闭：发 shutdown，等 "bye" 响应，再等进程真正退出 */
	async shutdown(): Promise<void> {
		try {
			await this.call('shutdown', null, 3_000)
		} catch {
			this._proc.kill('SIGTERM')
		}
		await this.waitForExit(5_000)
	}

	/** 等进程退出，返回退出信息；超时返回 null */
	waitForExit(timeoutMs = 10_000): Promise<{ code: number | null; signal: NodeJS.Signals | null } | null> {
		if (this._exitInfo) return Promise.resolve(this._exitInfo)
		return new Promise((resolve) => {
			const timer = setTimeout(() => {
				const i = this._exitWaiters.indexOf(waiter)
				if (i >= 0) this._exitWaiters.splice(i, 1)
				resolve(null)
			}, timeoutMs)
			const waiter = (info: { code: number | null; signal: NodeJS.Signals | null }) => {
				clearTimeout(timer)
				resolve(info)
			}
			this._exitWaiters.push(waiter)
		})
	}

	/** 强制终止 */
	kill(): void {
		this._proc.kill('SIGKILL')
	}
}

export default CoreBridge
