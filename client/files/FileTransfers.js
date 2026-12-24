Object.defineProperties(exports, {
	__esModule: { value: true },
	[Symbol.toStringTag]: { value: "Module" }
});
const require_platform_timers_index = require("../../platform/timers/index.js");
require("../../platform/index.js");
const require_errors_RPCErrorList = require("../../errors/RPCErrorList.js");
const require_errors_FileErrors = require("../../errors/FileErrors.js");
require("../../errors/index.js");
const require_network_mtproto_RequestState = require("../../network/mtproto/RequestState.js");
const require_network_dc_SessionSlot = require("../../network/dc/SessionSlot.js");
const require_network_dc_dcId = require("../../network/dc/dcId.js");
const require_client_files_ResourceManager = require("./ResourceManager.js");
const require_client_files_PartsManager = require("./PartsManager.js");
// teleproto/client/files/FileTransfers.ts
const SMALL_FILE_SIZE = 20480;
const SMALL_QUEUE_FILE_SIZE = 20971520;
const DEFAULT_SMALL_QUEUE = 5;
const DEFAULT_LARGE_QUEUE = 2;
const DEFAULT_MAX_FILE_PARTS = 4e3;
const DEFAULT_MAX_FILE_PARTS_PREMIUM = 8e3;
const DOWNLOAD_RESOURCE_LIMIT = 33554432;
const DOWNLOAD_RESOURCE_LIMIT_PREMIUM = 67108864;
const UPLOAD_RESOURCE_LIMIT = 16777216;
const RETRY_BUDGET_MS = 6e4;
const RETRY_BUDGET_BOT_MS = 6e4;
const MAX_FLOOD_WAIT_S = 1209600;
const MAX_LOST_SESSIONS = 5;
const UPLOAD_FLOOD_BUDGET_MS = 6e5;
const UPLOAD_CONCURRENCY_PREMIUM = 8;
const UPLOAD_CONCURRENCY_BOT = 4;
const UPLOAD_CONCURRENCY_STANDARD = 1;
const UPLOAD_RAMP_SUCCESSES = 32;
const UPLOAD_PART_TIMEOUT_MS = 3e4;
const UPLOAD_SLOW_PART_MS = 8e3;
const UPLOAD_SLOT_COOLDOWN_MS = 3e4;
const UPLOAD_SLOT_COOLDOWN_MAX_MS = 3e5;
const UPLOAD_STALL_BUDGET_MS = 12e4;
function transferKindFor(size) {
	return size !== void 0 && size > 0 && size < SMALL_FILE_SIZE ? "downloadSmall" : "download";
}
function uploadSlotCooldown(streak) {
	return Math.min(UPLOAD_SLOT_COOLDOWN_MAX_MS, UPLOAD_SLOT_COOLDOWN_MS * 2 ** Math.min(Math.max(streak, 1) - 1, 4));
}
function compareSlotRank(left, right) {
	for (let index = 0; index < left.length; index++) {
		if (left[index] !== right[index]) return left[index] - right[index];
	}
	return 0;
}
function floodSeconds(error) {
	const message = error.errorMessage ?? "";
	if (!/^FLOOD_(?:PREMIUM_|TEST_PHONE_)?WAIT_/.test(message)) return void 0;
	const seconds = typeof error.seconds === "number" ? error.seconds : Number(message.split("_").pop());
	return Math.min(Math.max(Number.isFinite(seconds) ? seconds : 1, 1), MAX_FLOOD_WAIT_S);
}
function isRetryableServerError(error) {
	if (error.errorMessage === "WORKER_BUSY_TOO_LONG_RETRY" || error.errorMessage === "FLOOD_SKIP_FAILED_WAIT") return true;
	return typeof error.code === "number" && (error.code >= 500 || error.code < 0);
}
function isFetchTimeout(error) {
	return /timeout while fetching data/i.test(error?.message ?? "");
}
function isUploadRefused(error) {
	return error?.code === "UPLOAD_PART_REFUSED";
}
function isUploadTimeout(error) {
	return error?.code === "UPLOAD_PART_TIMEOUT";
}
function uploadTimeoutError(ms, request) {
	const seconds = Math.max(1, Math.round(ms / 1e3));
	const error = new Error(`Upload part ${request?.filePart ?? "?"} timed out after ${seconds}s`);
	error.code = "UPLOAD_PART_TIMEOUT";
	return error;
}
function isLostSession(error) {
	return error instanceof require_network_dc_SessionSlot.SlotRemovedError || error?.errorMessage === "AUTH_KEY_UNREGISTERED";
}
var FileTransfers = class {
	constructor(client, opts = {}) {
		this.client = client;
		this.opts = opts;
		this.managers = /* @__PURE__ */ new Map();
		this.operations = /* @__PURE__ */ new Map();
		this.speedLimitLogged = false;
		this.uploadConcurrency = void 0;
		this.uploadActive = 0;
		this.uploadWaiters = [];
		this.uploadPausedUntil = 0;
		this.uploadSuccesses = 0;
		this.lastUploadFloodAt = -Infinity;
		this.uploadSlotHealth = /* @__PURE__ */ new WeakMap();
		this.preferredUploadSlot = void 0;
		this.uploadPartTimeoutMs = opts.uploadPartTimeoutMs ?? UPLOAD_PART_TIMEOUT_MS;
		this.uploadSlowPartMs = opts.uploadSlowPartMs ?? UPLOAD_SLOW_PART_MS;
	}
	get cdnEnabled() {
		return this.opts.cdnSupported ?? true;
	}
	get maxPartSize() {
		return Math.min(this.opts.partSize ?? 1048576, require_client_files_PartsManager.MAX_PART_SIZE);
	}
	get premium() {
		return !!this.client._premium;
	}
	async appNumber(key, fallback) {
		const value = (await this.client._getAppConfig())[key];
		return typeof value === "number" && value > 0 ? value : fallback;
	}
	async cdnReachable(dcId) {
		if (this.client._addresses.isCdn(dcId)) return true;
		this.configRefresh ??= this.client._reloadConfig().finally(() => this.configRefresh = void 0);
		await this.configRefresh;
		return this.client._addresses.isCdn(dcId);
	}
	maxUploadParts() {
		return this.premium ? this.appNumber("upload_max_fileparts_premium", DEFAULT_MAX_FILE_PARTS_PREMIUM) : this.appNumber("upload_max_fileparts_default", DEFAULT_MAX_FILE_PARTS);
	}
	async acquireDownload(dcId, size, signal) {
		const large = size !== void 0 && size > SMALL_QUEUE_FILE_SIZE;
		const limit = large ? await this.appNumber("large_queue_max_active_operations_count", DEFAULT_LARGE_QUEUE) : await this.appNumber("small_queue_max_active_operations_count", DEFAULT_SMALL_QUEUE);
		const key = `${dcId}:${large ? "large" : "small"}`;
		let queue = this.operations.get(key);
		if (!queue) this.operations.set(key, queue = {
			active: 0,
			waiters: []
		});
		const owned = queue;
		while (owned.active >= limit) {
			if (signal?.aborted) throw new require_errors_FileErrors.MediaAbortError();
			await new Promise((resolve, reject) => {
				const onAbort = () => {
					owned.waiters.splice(owned.waiters.indexOf(wake), 1);
					reject(new require_errors_FileErrors.MediaAbortError());
				};
				const wake = () => {
					signal?.removeEventListener("abort", onAbort);
					resolve();
				};
				owned.waiters.push(wake);
				signal?.addEventListener("abort", onAbort, { once: true });
			});
		}
		owned.active++;
		let released = false;
		return () => {
			if (released) return;
			released = true;
			owned.active--;
			owned.waiters.shift()?.();
		};
	}
	sessionCount(kind, dcId) {
		if (kind === "cdn") return 1;
		const configured = (kind === "upload" ? this.opts.upload?.sessions : this.opts.download?.sessions) ?? this.opts.sessions;
		if (configured && configured > 0) return Math.min(configured, 16);
		if (kind === "upload") return this.premium || dcId !== 2 && dcId !== 4 ? 8 : 4;
		return 8;
	}
	manager(kind, dcId) {
		const key = kind === "upload" ? "upload" : `${kind}:${dcId}`;
		let manager = this.managers.get(key);
		if (!manager) {
			manager = new require_client_files_ResourceManager.ResourceManager(this.resourceLimit(kind, dcId), kind === "upload" ? "greedy" : "baseline");
			this.managers.set(key, manager);
		}
		return manager;
	}
	resourceLimit(kind, dcId) {
		const balance = kind === "upload" ? this.opts.upload : this.opts.download;
		const inFlight = balance?.inFlight ?? this.opts.inflightPerDc;
		if (inFlight && inFlight > 0) return inFlight * this.sessionCount(kind, dcId) * (balance?.partSize ?? this.maxPartSize);
		if (kind === "upload") return UPLOAD_RESOURCE_LIMIT;
		return this.premium ? DOWNLOAD_RESOURCE_LIMIT_PREMIUM : DOWNLOAD_RESOURCE_LIMIT;
	}
	slot(kind, dcId) {
		if (kind === "upload") return this.uploadSlot(dcId);
		const count = this.sessionCount(kind, dcId);
		const shift = kind === "downloadSmall" ? require_network_dc_dcId.downloadSmallDcId : require_network_dc_dcId.downloadDcId;
		let best = [];
		let bestLoad = Infinity;
		for (let index = 0; index < count; index++) {
			const slot = this.client._network.getSession(shift(dcId, index));
			if (slot.load < bestLoad) {
				best = [slot];
				bestLoad = slot.load;
			} else if (slot.load === bestLoad) best.push(slot);
		}
		return best[Math.floor(Math.random() * best.length)];
	}
	uploadSlot(dcId) {
		const count = this.sessionCount("upload", dcId);
		const now = Date.now();
		let best;
		let bestRank;
		for (let index = 0; index < count; index++) {
			const slot = this.client._network.getSession(require_network_dc_dcId.uploadDcId(dcId, index));
			const health = this.slotHealth(slot);
			const penalized = health.avoidUntil > now;
			const rank = [
				slot.load,
				penalized ? 1 : 0,
				slot === this.preferredUploadSlot ? 0 : 1,
				health.failures,
				penalized ? health.avoidUntil : 0,
				index
			];
			if (!best || compareSlotRank(rank, bestRank) < 0) {
				best = slot;
				bestRank = rank;
			}
		}
		return best;
	}
	slotHealth(slot) {
		let health = this.uploadSlotHealth.get(slot);
		if (!health) {
			health = {
				failures: 0,
				slowStreak: 0,
				avoidUntil: 0
			};
			this.uploadSlotHealth.set(slot, health);
		}
		return health;
	}
	noteUploadSlotSuccess(slot, latencyMs) {
		const health = this.slotHealth(slot);
		if (latencyMs > this.uploadSlowPartMs) {
			health.failures = 0;
			health.slowStreak++;
			health.avoidUntil = Date.now() + uploadSlotCooldown(health.slowStreak);
			if (this.preferredUploadSlot === slot) this.preferredUploadSlot = void 0;
			return;
		}
		health.failures = 0;
		health.slowStreak = 0;
		health.avoidUntil = 0;
		this.preferredUploadSlot = slot;
	}
	noteUploadSlotFailure(slot) {
		const health = this.slotHealth(slot);
		health.failures++;
		health.slowStreak = 0;
		health.avoidUntil = Date.now() + uploadSlotCooldown(health.failures);
		if (this.preferredUploadSlot === slot) this.preferredUploadSlot = void 0;
	}
	uploadConcurrencyLimit() {
		if (this.premium) return UPLOAD_CONCURRENCY_PREMIUM;
		if (this.client._bot) return UPLOAD_CONCURRENCY_BOT;
		return UPLOAD_CONCURRENCY_STANDARD;
	}
	ensureUploadConcurrency() {
		const max = this.uploadConcurrencyLimit();
		if (this.uploadConcurrency === void 0 || this.uploadConcurrency > max) this.uploadConcurrency = max;
		return this.uploadConcurrency;
	}
	wakeUploadWaiters() {
		if (!this.uploadWaiters.length) return;
		const waiters = this.uploadWaiters;
		this.uploadWaiters = [];
		for (const wake of waiters) wake();
	}
	async acquireUpload(signal) {
		this.ensureUploadConcurrency();
		for (;;) {
			if (signal?.aborted) throw new require_errors_FileErrors.MediaAbortError();
			const pause = this.uploadPausedUntil - Date.now();
			if (pause > 0) {
				try {
					await require_platform_timers_index.sleep(pause, { signal });
				} catch {
					throw new require_errors_FileErrors.MediaAbortError();
				}
				continue;
			}
			if (this.uploadActive < this.uploadConcurrency) {
				this.uploadActive++;
				return;
			}
			await new Promise((resolve, reject) => {
				const onAbort = () => {
					const index = this.uploadWaiters.indexOf(wake);
					if (index >= 0) this.uploadWaiters.splice(index, 1);
					reject(new require_errors_FileErrors.MediaAbortError());
				};
				const wake = () => {
					signal?.removeEventListener("abort", onAbort);
					resolve();
				};
				this.uploadWaiters.push(wake);
				signal?.addEventListener("abort", onAbort, { once: true });
			});
		}
	}
	releaseUpload() {
		if (this.uploadActive > 0) this.uploadActive--;
		this.wakeUploadWaiters();
	}
	noteUploadSuccess() {
		this.uploadSuccesses++;
		if (this.uploadSuccesses < UPLOAD_RAMP_SUCCESSES) return;
		this.uploadSuccesses = 0;
		const limit = this.ensureUploadConcurrency();
		const max = this.uploadConcurrencyLimit();
		if (limit >= max) return;
		this.uploadConcurrency = limit + 1;
		this.wakeUploadWaiters();
	}
	onUploadFlood(seconds) {
		const now = Date.now();
		this.uploadPausedUntil = Math.max(this.uploadPausedUntil, now + seconds * 1e3);
		const limit = this.ensureUploadConcurrency();
		if (now - this.lastUploadFloodAt > 1e3) {
			this.lastUploadFloodAt = now;
			if (limit > 1) this.uploadConcurrency = Math.max(1, Math.floor(limit / 2));
		}
		this.uploadSuccesses = 0;
		this.wakeUploadWaiters();
	}
	async run(kind, dcId, build, signal) {
		const isUpload = kind === "upload";
		const budget = this.client._bot ? RETRY_BUDGET_BOT_MS : RETRY_BUDGET_MS;
		let waited = 0;
		let floodWaited = 0;
		let backoffS = 1;
		let lostSessions = 0;
		for (;;) {
			if (signal?.aborted) throw new require_errors_FileErrors.MediaAbortError();
			if (isUpload) {
				await this.acquireUpload(signal);
				const pause = this.uploadPausedUntil - Date.now();
				if (pause > 0) {
					this.releaseUpload();
					try {
						await require_platform_timers_index.sleep(pause, { signal });
					} catch {
						throw new require_errors_FileErrors.MediaAbortError();
					}
					continue;
				}
			}
			let result;
			let failure;
			let succeeded = false;
			const slot = this.slot(kind, dcId);
			slot.enter();
			const attemptStartedAt = Date.now();
			try {
				const session = await slot.ensureConnected();
				const request = build();
				result = await this.send(session, slot, request, signal, isUpload ? this.uploadPartTimeoutMs : 0);
				if (isUpload && result !== true) {
					const error = new Error(`Telegram refused upload part ${request?.filePart ?? "?"}`);
					error.code = "UPLOAD_PART_REFUSED";
					throw error;
				}
				succeeded = true;
			} catch (error) {
				failure = error;
			} finally {
				slot.leave();
				if (isUpload) this.releaseUpload();
			}
			if (succeeded) {
				if (isUpload) {
					this.noteUploadSlotSuccess(slot, Date.now() - attemptStartedAt);
					this.noteUploadSuccess();
				}
				return result;
			}
			const error = failure;
			if (signal?.aborted || error instanceof require_errors_FileErrors.MediaAbortError) throw new require_errors_FileErrors.MediaAbortError();
			if (error instanceof require_errors_RPCErrorList.FileMigrateError) throw error;
			const flood = floodSeconds(error);
			if (isUpload && flood === void 0 && !isLostSession(error)) this.noteUploadSlotFailure(slot);
			if (isLostSession(error)) {
				if (++lostSessions > MAX_LOST_SESSIONS) throw error;
				continue;
			}
			const fetchTimeout = isFetchTimeout(error);
			const uploadTimeout = isUpload && isUploadTimeout(error);
			const premiumWait = /^FLOOD_PREMIUM_WAIT_/.test(error.errorMessage ?? "");
			if (flood !== void 0) {
				if (premiumWait && !this.speedLimitLogged) {
					this.speedLimitLogged = true;
					this.client._log.info(`Telegram limits ${kind} speed for accounts without Premium, waiting ${flood}s between parts`);
				}
				const delayMs = flood * 1e3;
				if (isUpload) {
					if (floodWaited + delayMs > UPLOAD_FLOOD_BUDGET_MS) throw error;
					floodWaited += delayMs;
					this.onUploadFlood(flood);
				} else {
					if (waited + delayMs > budget) throw error;
					waited += delayMs;
					backoffS = 1;
				}
				if (!premiumWait) this.client._log.debug(`${kind} part on dc ${dcId} retries in ${flood}s: ${error.message}`);
				try {
					await require_platform_timers_index.sleep(delayMs, { signal });
				} catch {
					throw new require_errors_FileErrors.MediaAbortError();
				}
				continue;
			}
			if (!isRetryableServerError(error) && !fetchTimeout && !uploadTimeout && !isUploadRefused(error)) throw error;
			const delayS = backoffS;
			if (backoffS < 60) backoffS *= 2;
			const countedMs = fetchTimeout || uploadTimeout ? Date.now() - attemptStartedAt + delayS * 1e3 : delayS * 1e3;
			const effectiveBudget = fetchTimeout ? budget * 3 : uploadTimeout ? Math.max(budget, UPLOAD_STALL_BUDGET_MS) : budget;
			if (waited + countedMs > effectiveBudget) throw error;
			waited += countedMs;
			this.client._log.debug(`${kind} part on dc ${dcId} retries in ${delayS}s: ${error.message}`);
			try {
				await require_platform_timers_index.sleep(delayS * 1e3, { signal });
			} catch {
				throw new require_errors_FileErrors.MediaAbortError();
			}
		}
	}
	send(session, slot, request, signal, timeoutMs = 0) {
		if (signal?.aborted) return Promise.reject(new require_errors_FileErrors.MediaAbortError());
		const state = new require_network_mtproto_RequestState.RequestState(request);
		session.addStateToQueue(state);
		return new Promise((resolve, reject) => {
			let settled = false;
			let timer;
			let offDeath = () => {};
			const cleanup = () => {
				if (timer !== void 0) clearTimeout(timer);
				offDeath();
				signal?.removeEventListener("abort", onAbort);
			};
			const finish = (handler, value) => {
				if (settled) return;
				settled = true;
				cleanup();
				handler(value);
			};
			const onAbort = () => {
				if (settled) return;
				settled = true;
				cleanup();
				const error = new require_errors_FileErrors.MediaAbortError();
				session.cancelRequest(state, error);
				reject(error);
			};
			offDeath = slot.onDeath((reason) => {
				finish(reject, new require_network_dc_SessionSlot.SlotRemovedError(reason));
			});
			if (settled) return;
			signal?.addEventListener("abort", onAbort, { once: true });
			if (timeoutMs > 0) {
				timer = setTimeout(() => {
					if (settled) return;
					settled = true;
					cleanup();
					const error = uploadTimeoutError(timeoutMs, request);
					session.cancelRequest(state, error);
					reject(error);
				}, timeoutMs);
				timer.unref?.();
			}
			state.promise.then((value) => {
				finish(resolve, value);
			}, (error) => {
				finish(reject, error);
			});
		});
	}
	reset() {
		this.managers.clear();
		this.operations.clear();
		this.uploadPausedUntil = 0;
		this.uploadSuccesses = 0;
		this.uploadConcurrency = void 0;
		this.lastUploadFloodAt = -Infinity;
		this.uploadSlotHealth = /* @__PURE__ */ new WeakMap();
		this.preferredUploadSlot = void 0;
		this.wakeUploadWaiters();
	}
};
exports.FileTransfers = FileTransfers;
exports.transferKindFor = transferKindFor;
