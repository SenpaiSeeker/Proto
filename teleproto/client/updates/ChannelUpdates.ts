import { Api } from "../../tl";
import { returnBigInt } from "../../Helpers";
import type { TelegramClient } from "../TelegramClient";
import { ChannelScheduler, ChannelPollCancelledError } from "./ChannelScheduler";
import { PtsWaiter } from "./PtsWaiter";
import {
    channelIdOf,
    collectEntities,
    isMessage,
    nextRetryDelaySeconds,
    type DispatchPayload,
    type EntityMap,
    type PtsUpdate,
} from "./updateKinds";

const DIFFERENCE_LIMIT_USER = 100;
const DIFFERENCE_LIMIT_BOT = 100_000;
const TOO_LONG_DIFFERENCE_LIMIT = 10_000;
const PEER_DIALOGS_BATCH = 100;
const PEER_DIALOGS_KEY = "peerDialogs";
const JOINED_POLL_MS = 60_000;
const PROBE_MAX_PAGES = 50;
const TOO_LONG_HISTORY_LIMIT = 100;
const TOO_LONG_HISTORY_MAX_PAGES = 10;
const FLOOD_WAIT = /^FLOOD_(?:PREMIUM_)?WAIT(?:_|$)/;

export interface ChannelSnapshot {
    channels: Record<string, number>;
    lastMessageIds: Record<string, number>;
}

export interface ChannelPollingState {
    pendingRequests: number;
    activeRequests: number;
    pausedUntil?: number;
    requestInterval?: number;
    channels: {
        channelId: string;
        lastPolledAt?: number;
        lastDelayMs?: number;
        nextPollAt?: number;
    }[];
}

export interface ChannelUpdatesHost {
    readonly client: TelegramClient;
    readonly generation: number;
    isCurrent(generation: number): boolean;
    dispatch(update: Api.TypeUpdate, payload: DispatchPayload): void;
    saveEntities(tlo: unknown): Promise<void>;
    saveState(): void;
    requestDifference(): void;
}

interface ChannelTracker {
    pts: PtsWaiter;
    initializing?: Promise<void>;
    difference?: Promise<void>;
    gapTimer?: NodeJS.Timeout;
    pollTimer?: NodeJS.Timeout;
    retryTimer?: NodeJS.Timeout;
    retryDelayS: number;
    resolveFailures?: number;
    inputChannel?: Api.TypeInputChannel;
    lastPolledAt?: number;
    lastDelayMs?: number;
    nextPollAt?: number;
    joined?: boolean;
    lastMessageId?: number;
    catchingUp?: boolean;
}

interface StartPts {
    pts?: number;
    joined: boolean;
}

interface PtsRequest {
    input: Api.InputChannel;
    waiters: ((result: StartPts) => void)[];
}

type ChannelResolution =
    | { kind: "ok"; input: Api.TypeInputChannel }
    | { kind: "invalid"; reason: string }
    | { kind: "transient" };

export class ChannelUpdates {
    private readonly trackers = new Map<string, ChannelTracker>();
    private readonly stored = new Map<string, number>();
    private readonly storedLastMessageIds = new Map<string, number>();
    private readonly watched = new Map<string, number>();
    private readonly scheduler: ChannelScheduler;
    private readonly requests = new WeakSet<object>();
    private readonly ptsRequests = new Map<string, PtsRequest>();
    private ptsBatch?: Promise<void>;

    constructor(private readonly host: ChannelUpdatesHost) {
        this.scheduler = new ChannelScheduler(host.client._channelPollRequestInterval, host.client._channelPollConcurrency);
    }

    private get client() {
        return this.host.client;
    }

    start() {
        this.scheduler.start();
    }

    stop() {
        this.scheduler.stop();
        for (const tracker of this.trackers.values()) {
            clearTimeout(tracker.gapTimer);
            clearTimeout(tracker.pollTimer);
            clearTimeout(tracker.retryTimer);
            tracker.gapTimer = tracker.pollTimer = tracker.retryTimer = undefined;
            tracker.initializing = tracker.difference = tracker.nextPollAt = undefined;
            tracker.retryDelayS = 0;
            tracker.pts.clearSkippedUpdates();
            tracker.pts.setRequesting(false);
        }
        if (this.client._destroyed) this.trackers.clear();
        this.watched.clear();
    }

    reset() {
        this.trackers.clear();
        this.stored.clear();
        this.storedLastMessageIds.clear();
    }

    restore(channels: Record<string, number> | undefined, lastMessageIds?: Record<string, number>) {
        for (const [channelId, pts] of Object.entries(channels ?? {})) this.stored.set(channelId, pts);
        for (const [channelId, id] of Object.entries(lastMessageIds ?? {})) this.storedLastMessageIds.set(channelId, id);
    }

    snapshot(): ChannelSnapshot {
        const channels = new Map(this.stored);
        const lastMessageIds = new Map(this.storedLastMessageIds);
        for (const [channelId, tracker] of this.trackers) {
            if (tracker.pts.inited()) channels.set(channelId, tracker.pts.current());
            if (tracker.lastMessageId !== undefined) lastMessageIds.set(channelId, tracker.lastMessageId);
        }
        return {
            channels: Object.fromEntries(channels),
            lastMessageIds: Object.fromEntries(lastMessageIds),
        };
    }

    feed(update: PtsUpdate, payload: DispatchPayload) {
        const channelId = channelIdOf(update);
        if (!channelId || !update.pts) {
            this.host.dispatch(update, payload);
            return;
        }
        const tracker = this.tracker(channelId);
        if (!tracker.pts.inited()) {
            const stored = this.stored.get(channelId);
            if (stored === undefined) {
                tracker.pts.init(update.pts);
                this.host.saveState();
                this.deliver(tracker, update, payload);
                return;
            }
            tracker.pts.init(stored);
        }
        tracker.pts.updateAndApply(
            update.pts,
            update.ptsCount,
            { tag: "update", update },
            (applied) => {
                this.host.saveState();
                this.deliver(tracker, applied, payload);
            },
            () => {}
        );
    }

    applyAffected(channelId: string, pts: number, ptsCount: number) {
        const tracker = this.tracker(channelId);
        if (!tracker.pts.inited()) {
            tracker.pts.init(pts);
            this.host.saveState();
            return;
        }
        tracker.pts.updateAndApply(pts, ptsCount, { tag: "update" }, () => this.host.saveState(), () => {});
    }

    tooLong(update: Api.UpdateChannelTooLong, fromDifference: boolean) {
        const channelId = update.channelId.toString();
        const existing = this.trackers.get(channelId);
        const known = existing?.pts.inited() ? existing.pts.current() : this.stored.get(channelId);
        if (known !== undefined) {
            if (update.pts && update.pts <= known) return;
            const tracker = this.tracker(channelId);
            if (!tracker.pts.inited()) tracker.pts.init(known);
            tracker.catchingUp = true;
            void this.fetchDifference(channelId);
            return;
        }
        if (!fromDifference) {
            this.host.requestDifference();
            return;
        }
        const tracker = this.tracker(channelId);
        tracker.pts.init(1);
        tracker.catchingUp = true;
        void this.fetchDifference(channelId);
    }

    async watch(channelId: string, inputChannel: Api.TypeInputChannel, signal?: AbortSignal): Promise<void> {
        if (signal?.aborted) return;
        const generation = this.host.generation;
        if (!this.host.isCurrent(generation)) throw new Error("Update manager is stopped");
        const watching = this.watched.get(channelId) ?? 0;
        this.watched.set(channelId, watching + 1);
        const tracker = this.tracker(channelId);
        tracker.inputChannel = inputChannel;
        let released = false;
        const release = () => {
            if (released) return;
            released = true;
            if (this.host.isCurrent(generation) && this.trackers.get(channelId) === tracker) this.release(channelId);
        };
        if (!tracker.initializing && (watching === 0 || !tracker.pts.inited())) {
            const task = (async () => {
                if (tracker.pts.inited() || this.stored.has(channelId)) tracker.catchingUp = true;
                if (!tracker.pts.inited()) {
                    const pts = await this.readPts(channelId, tracker, inputChannel);
                    if (!this.host.isCurrent(generation) || !this.watched.has(channelId) || this.trackers.get(channelId) !== tracker) return;
                    if (!tracker.pts.inited()) tracker.pts.init(pts);
                    this.host.saveState();
                }
                await this.fetchDifference(channelId);
            })();
            tracker.initializing = task;
            void task
                .finally(() => {
                    if (tracker.initializing === task) tracker.initializing = undefined;
                })
                .catch(() => {});
        }
        const task = tracker.initializing ?? Promise.resolve();
        if (!signal) {
            await task.catch((error) => {
                release();
                throw error;
            });
            return;
        }
        await new Promise<void>((resolve, reject) => {
            const onAbort = () => {
                release();
                resolve();
            };
            signal.addEventListener("abort", onAbort, { once: true });
            task.then(resolve, (error) => {
                signal.removeEventListener("abort", onAbort);
                release();
                reject(error);
            });
        });
    }

    release(channelId: string) {
        const watching = this.watched.get(channelId);
        if (!watching) return;
        if (watching > 1) {
            this.watched.set(channelId, watching - 1);
            return;
        }
        this.watched.delete(channelId);
        this.scheduler.cancel(channelId);
        const tracker = this.trackers.get(channelId);
        if (!tracker) return;
        clearTimeout(tracker.pollTimer);
        tracker.pollTimer = tracker.nextPollAt = undefined;
    }

    watchedIds(): string[] {
        return [...this.watched.keys()];
    }

    get polling(): ChannelPollingState {
        return {
            ...this.scheduler.state,
            channels: this.watchedIds().map((channelId) => {
                const tracker = this.trackers.get(channelId);
                return {
                    channelId,
                    lastPolledAt: tracker?.lastPolledAt,
                    lastDelayMs: tracker?.lastDelayMs,
                    nextPollAt: tracker?.nextPollAt,
                };
            }),
        };
    }

    handleFloodWait(request: object, seconds: number): boolean {
        if (!this.requests.has(request)) return false;
        if (Number.isFinite(seconds) && seconds > 0) this.scheduler.pause(seconds * 1000);
        return true;
    }

    private tracker(channelId: string): ChannelTracker {
        let tracker = this.trackers.get(channelId);
        if (tracker) return tracker;
        const created: ChannelTracker = {
            retryDelayS: 0,
            lastMessageId: this.storedLastMessageIds.get(channelId),
            pts: new PtsWaiter({
                onWaitForSkipped: (ms) => {
                    clearTimeout(created.gapTimer);
                    created.gapTimer = undefined;
                    if (ms < 0) return;
                    created.gapTimer = setTimeout(() => {
                        created.gapTimer = undefined;
                        created.catchingUp = true;
                        void this.fetchDifference(channelId);
                    }, Math.min(ms, 1));
                },
            }),
        };
        this.trackers.set(channelId, created);
        return created;
    }

    private invoke<R extends Api.AnyRequest>(channelId: string, create: () => R, poll = true): Promise<R["__response"]> {
        const generation = this.host.generation;
        return this.schedule(channelId, create, poll, generation).catch((error) => {
            if (!FLOOD_WAIT.test((error as { errorMessage?: string })?.errorMessage ?? "") || !this.host.isCurrent(generation)) throw error;
            return this.invoke(channelId, create, poll);
        });
    }

    private schedule<R extends Api.AnyRequest>(channelId: string, create: () => R, poll: boolean, generation: number): Promise<R["__response"]> {
        const queuedAt = Date.now();
        return this.scheduler.schedule(channelId, async () => {
            if (!this.host.isCurrent(generation)) throw new ChannelPollCancelledError();
            if (this.client.updates.authorizationError) throw this.client.updates.authorizationError;
            const request = create();
            this.requests.add(request);
            const tracker = this.trackers.get(channelId);
            if (poll && tracker && request instanceof Api.updates.GetChannelDifference) {
                tracker.pts.setRequesting(true);
                tracker.lastPolledAt = Date.now();
                tracker.lastDelayMs = tracker.lastPolledAt - queuedAt;
            }
            try {
                return await this.client.invoke(request);
            } catch (error) {
                if (this.host.isCurrent(generation)) {
                    this.client.updates._suspendAuthorization(error);
                    const flood = error as { errorMessage?: string; seconds?: number };
                    if (FLOOD_WAIT.test(flood.errorMessage ?? "")) this.handleFloodWait(request, flood.seconds ?? 0);
                }
                throw error;
            } finally {
                this.requests.delete(request);
            }
        });
    }

    private async readPts(channelId: string, tracker: ChannelTracker, inputChannel: Api.TypeInputChannel): Promise<number> {
        const stored = this.stored.get(channelId);
        if (stored) return stored;
        if (!this.client._bot && inputChannel instanceof Api.InputChannel) {
            const start = await this.peerDialogPts(channelId, inputChannel);
            tracker.joined = start.joined;
            if (start.pts) return start.pts;
        }
        return this.probePts(channelId, inputChannel);
    }

    private peerDialogPts(channelId: string, input: Api.InputChannel): Promise<StartPts> {
        return new Promise((resolve) => {
            const pending = this.ptsRequests.get(channelId);
            if (pending) pending.waiters.push(resolve);
            else this.ptsRequests.set(channelId, { input, waiters: [resolve] });
            this.ptsBatch ??= this.loadPeerDialogs().finally(() => {
                this.ptsBatch = undefined;
            });
        });
    }

    private async loadPeerDialogs(): Promise<void> {
        while (this.ptsRequests.size) {
            let batch: [string, PtsRequest][] = [];
            const found = new Map<string, number>();
            try {
                const result = await this.invoke(
                    PEER_DIALOGS_KEY,
                    () => {
                        if (!batch.length) {
                            batch = [...this.ptsRequests].slice(0, PEER_DIALOGS_BATCH);
                            for (const [channelId] of batch) this.ptsRequests.delete(channelId);
                        }
                        return new Api.messages.GetPeerDialogs({
                            peers: batch.map(([, request]) => new Api.InputPeerChannel({
                                channelId: request.input.channelId,
                                accessHash: request.input.accessHash,
                            })),
                        });
                    },
                    false
                );
                this.client._entityCache.add(result);
                await this.host.saveEntities(result);
                for (const dialog of result.dialogs) {
                    if (dialog instanceof Api.Dialog && dialog.peer instanceof Api.PeerChannel && dialog.pts) {
                        found.set(dialog.peer.channelId.toString(), dialog.pts);
                    }
                }
            } catch (error) {
                if (!batch.length) {
                    batch = [...this.ptsRequests];
                    this.ptsRequests.clear();
                }
                this.client._log.debug(`messages.getPeerDialogs failed, probing ${batch.length} channels: ${error}`);
            }
            for (const [channelId, request] of batch) {
                const pts = found.get(channelId);
                for (const waiter of request.waiters) waiter({ pts, joined: pts !== undefined });
            }
        }
    }

    private async probePts(channelId: string, inputChannel: Api.TypeInputChannel): Promise<number> {
        let pts = 1;
        let limit = 1;
        for (let page = 0; page < PROBE_MAX_PAGES; page++) {
            const diff = await this.invoke(
                channelId,
                () =>
                    new Api.updates.GetChannelDifference({
                        channel: inputChannel,
                        filter: new Api.ChannelMessagesFilterEmpty(),
                        pts,
                        limit,
                        force: true,
                    }),
                false
            );
            this.client._entityCache.add(diff);
            if (diff instanceof Api.updates.ChannelDifferenceTooLong) {
                return diff.dialog instanceof Api.Dialog && diff.dialog.pts ? diff.dialog.pts : pts;
            }
            pts = Math.max(diff.pts, pts);
            if (diff instanceof Api.updates.ChannelDifferenceEmpty || diff.final) return pts;
            limit = this.client._bot ? DIFFERENCE_LIMIT_BOT : DIFFERENCE_LIMIT_USER;
        }
        return pts;
    }

    private deliver(tracker: ChannelTracker, update: Api.TypeUpdate, payload: DispatchPayload) {
        const message = (update as { message?: { id?: number } }).message;
        if (message?.id !== undefined && (update instanceof Api.UpdateNewChannelMessage || update instanceof Api.UpdateNewMessage)) {
            tracker.lastMessageId = Math.max(tracker.lastMessageId ?? 0, message.id);
        }
        this.host.dispatch(update, payload);
    }

    private fetchDifference(channelId: string): Promise<void> {
        const tracker = this.trackers.get(channelId);
        if (!tracker) return Promise.resolve();
        if (tracker.difference) return tracker.difference;
        const task = this.fetchDifferenceOnce(channelId, tracker);
        tracker.difference = task;
        void task
            .finally(() => {
                if (tracker.difference === task) tracker.difference = undefined;
            })
            .catch(() => {});
        return task;
    }

    private async fetchDifferenceOnce(channelId: string, tracker: ChannelTracker): Promise<void> {
        const generation = this.host.generation;
        if (!this.host.isCurrent(generation) || this.client.updates.authorizationError) return;
        if (tracker.pts.requesting() || !tracker.pts.inited()) return;
        const current = () => this.host.isCurrent(generation) && this.trackers.get(channelId) === tracker;
        clearTimeout(tracker.pollTimer);
        clearTimeout(tracker.retryTimer);
        tracker.pollTimer = tracker.retryTimer = tracker.nextPollAt = undefined;
        let failed = false;
        let reset = false;
        let serverTimeoutS: number | undefined;
        try {
            const resolved = await this.resolve(channelId, tracker);
            if (!current()) return;
            if (resolved.kind === "invalid") {
                this.client._log.info(
                    `Channel ${channelId} is inaccessible (${resolved.reason}); dropping difference tracking`
                );
                this.drop(channelId);
                return;
            }
            if (resolved.kind === "transient") {
                const failures = (tracker.resolveFailures ?? 0) + 1;
                tracker.resolveFailures = failures;
                if (failures >= 3) {
                    this.client._log.info(
                        `Channel ${channelId} could not be resolved after ${failures} attempts; dropping difference tracking`
                    );
                    this.drop(channelId);
                    return;
                }
                if (failures === 1) {
                    this.client._log.warn(`Cannot resolve channel ${channelId}; retrying (${failures}/3)`);
                } else {
                    this.client._log.debug(`Cannot resolve channel ${channelId}; retrying (${failures}/3)`);
                }
                failed = true;
            } else {
                tracker.resolveFailures = 0;
                const inputChannel = resolved.input;
                tracker.inputChannel = inputChannel;
                for (;;) {
                    const requestPts = tracker.pts.current();
                    const limit = requestPts > 0 ? (this.client._bot ? DIFFERENCE_LIMIT_BOT : DIFFERENCE_LIMIT_USER) : 1;
                    const request = (requestLimit: number) =>
                        new Api.updates.GetChannelDifference({
                            channel: inputChannel,
                            filter: new Api.ChannelMessagesFilterEmpty(),
                            pts: Math.max(requestPts, 1),
                            limit: requestLimit,
                            force: true,
                        });
                    let diff = await this.invoke(channelId, () => request(limit));
                    if (!current()) return;
                    if (
                        diff instanceof Api.updates.ChannelDifferenceTooLong &&
                        limit < TOO_LONG_DIFFERENCE_LIMIT
                    ) {
                        diff = await this.invoke(channelId, () => request(TOO_LONG_DIFFERENCE_LIMIT));
                        if (!current()) return;
                    }
                    serverTimeoutS = diff.timeout;
                    await this.applyDifference(channelId, tracker, requestPts, diff, inputChannel);
                    if (!current()) return;
                    this.host.saveState();
                    if (diff.final) break;
                }
                tracker.catchingUp = false;
                tracker.retryDelayS = 0;
            }
        } catch (error) {
            if (!current() || error instanceof ChannelPollCancelledError) return;
            if (this.client.updates._suspendAuthorization(error)) return;
            const message = (error as { errorMessage?: string })?.errorMessage;
            if (message === "CHANNEL_PRIVATE" || message === "CHANNEL_INVALID") {
                this.client._log.info(`Channel ${channelId} is inaccessible (${message}), dropping it`);
                this.drop(channelId);
                return;
            }
            if (message === "PERSISTENT_TIMESTAMP_INVALID") reset = true;
            failed = true;
            this.client._log.warn(`updates.getChannelDifference for ${channelId} failed: ${error}`);
        } finally {
            if (current()) tracker.pts.setRequesting(false);
        }
        if (!current()) return;
        if (reset) await this.resetPts(channelId, tracker, current);
        if (!current()) return;
        if (failed) this.scheduleRetry(channelId, tracker);
        else this.schedulePoll(channelId, tracker, serverTimeoutS);
    }

    private async resetPts(channelId: string, tracker: ChannelTracker, current: () => boolean) {
        this.stored.delete(channelId);
        const inputChannel = tracker.inputChannel;
        if (!inputChannel) return;
        try {
            const pts = await this.probePts(channelId, inputChannel);
            if (!current()) return;
            this.client._log.info(`Channel ${channelId} pts was reset to ${pts}`);
            tracker.pts.init(pts, true);
            this.host.saveState();
        } catch (error) {
            if (current()) this.client._log.warn(`Cannot reset pts of channel ${channelId}: ${error}`);
        }
    }

    private async applyDifference(
        channelId: string,
        tracker: ChannelTracker,
        requestPts: number,
        diff: Api.updates.TypeChannelDifference,
        inputChannel?: Api.TypeInputChannel
    ) {
        if (diff instanceof Api.updates.ChannelDifferenceEmpty) {
            tracker.pts.init(Math.max(diff.pts, requestPts), true);
            return;
        }
        this.client._entityCache.add(diff);
        await this.host.saveEntities(diff);
        if (diff instanceof Api.updates.ChannelDifference) {
            const entities = collectEntities(diff.users, diff.chats);
            const missed = tracker.catchingUp;
            for (const message of diff.newMessages.filter(isMessage).sort((a, b) => a.id - b.id)) {
                this.deliver(tracker, new Api.UpdateNewChannelMessage({ message, pts: 0, ptsCount: 0 }), { others: null, entities, missed });
            }
            for (const update of diff.otherUpdates) this.host.dispatch(update, { others: diff.otherUpdates, entities, missed });
            tracker.pts.init(diff.pts > requestPts ? diff.pts : requestPts + 1, true);
            return;
        }
        const dialogPts = diff.dialog instanceof Api.Dialog ? diff.dialog.pts : undefined;
        const next = dialogPts !== undefined && dialogPts > requestPts ? dialogPts : requestPts + 1;
        const seen = tracker.lastMessageId;
        const messages = diff.messages.filter(isMessage).sort((a, b) => a.id - b.id);
        const recent = seen === undefined ? messages : messages.filter((message) => message.id > seen);
        const entities = collectEntities(diff.users, diff.chats);
        const recovered = await this.recoverTooLongMessages(channelId, tracker, inputChannel, messages, entities);
        for (const message of recent) {
            this.deliver(tracker, new Api.UpdateNewChannelMessage({ message, pts: 0, ptsCount: 0 }), { others: null, entities, missed: true });
        }
        tracker.pts.init(next, true);
        this.client._log.debug(
            `Channel ${channelId} difference is too long; delivered ${recent.length + recovered} messages and skipped to pts ${next}`
        );
    }

    private async recoverTooLongMessages(
        channelId: string,
        tracker: ChannelTracker,
        inputChannel: Api.TypeInputChannel | undefined,
        diffMessages: Api.TypeMessage[],
        entities: EntityMap
    ): Promise<number> {
        if (!(inputChannel instanceof Api.InputChannel)) return 0;
        const peer = new Api.InputPeerChannel({
            channelId: inputChannel.channelId,
            accessHash: inputChannel.accessHash,
        });
        const seen = tracker.lastMessageId ?? 0;
        const oldestDiffId = diffMessages.length ? Math.min(...diffMessages.map((message) => message.id)) : 0;
        const known = new Set(diffMessages.map((message) => message.id));
        const maxPages = seen === 0 ? 1 : TOO_LONG_HISTORY_MAX_PAGES;
        let offsetId = 0;
        let recovered = 0;

        for (let page = 0; page < maxPages; page++) {
            const result = await this.invoke(
                channelId,
                () =>
                    new Api.messages.GetHistory({
                        peer,
                        offsetId,
                        offsetDate: 0,
                        addOffset: 0,
                        limit: TOO_LONG_HISTORY_LIMIT,
                        maxId: oldestDiffId,
                        minId: seen,
                        hash: returnBigInt(0),
                    }),
                false
            );
            if (
                !(result instanceof Api.messages.Messages) &&
                !(result instanceof Api.messages.MessagesSlice) &&
                !(result instanceof Api.messages.ChannelMessages)
            )
                break;

            this.client._entityCache.add(result);
            await this.host.saveEntities(result);
            const batch = result.messages
                .filter(isMessage)
                .filter((message) => message.id > seen && !known.has(message.id))
                .sort((a, b) => a.id - b.id);
            for (const message of batch) {
                this.deliver(tracker, new Api.UpdateNewChannelMessage({ message, pts: 0, ptsCount: 0 }), { others: null, entities, missed: true });
                known.add(message.id);
                recovered += 1;
            }
            if (result.messages.length < TOO_LONG_HISTORY_LIMIT) break;
            const nextOffset = Math.min(...result.messages.map((message) => message.id));
            if (!Number.isFinite(nextOffset) || nextOffset <= seen) break;
            offsetId = nextOffset;
        }
        if (recovered > 0) {
            this.client._log.debug(`Channel ${channelId} recovered ${recovered} missed messages after a long difference`);
        }
        return recovered;
    }

    private scheduleRetry(channelId: string, tracker: ChannelTracker) {
        tracker.retryDelayS = nextRetryDelaySeconds(tracker.retryDelayS);
        const delayMs = Math.max(
            tracker.retryDelayS * 1000 * (0.8 + Math.random() * 0.4),
            (this.scheduler.state.pausedUntil ?? 0) - Date.now()
        );
        tracker.nextPollAt = Date.now() + delayMs;
        tracker.retryTimer = setTimeout(() => {
            tracker.retryTimer = undefined;
            void this.fetchDifference(channelId);
        }, delayMs);
    }

    private schedulePoll(channelId: string, tracker: ChannelTracker, serverTimeoutS?: number) {
        if (!this.watched.has(channelId)) return;
        clearTimeout(tracker.pollTimer);
        const baseMs = serverTimeoutS && serverTimeoutS > 0 ? serverTimeoutS * 1000 : this.client._channelPollInterval;
        const delayMs = tracker.joined ? Math.max(baseMs, JOINED_POLL_MS) : baseMs;
        tracker.nextPollAt = Date.now() + delayMs;
        tracker.pollTimer = setTimeout(() => {
            tracker.pollTimer = undefined;
            void this.fetchDifference(channelId);
        }, delayMs);
    }

    private async resolve(channelId: string, tracker: ChannelTracker): Promise<ChannelResolution> {
        if (tracker.inputChannel) return { kind: "ok", input: tracker.inputChannel };
        try {
            const input = await this.client.getInputEntity(new Api.PeerChannel({ channelId: returnBigInt(channelId) }));
            if (input instanceof Api.InputPeerChannel) {
                return {
                    kind: "ok",
                    input: new Api.InputChannel({ channelId: input.channelId, accessHash: input.accessHash }),
                };
            }
            return { kind: "transient" };
        } catch (error) {
            const failure = error as { errorMessage?: string; cause?: { errorMessage?: string } };
            const reason = failure.cause?.errorMessage ?? failure.errorMessage;
            if (reason === "CHANNEL_INVALID" || reason === "CHANNEL_PRIVATE") {
                return { kind: "invalid", reason };
            }
            return { kind: "transient" };
        }
    }

    private drop(channelId: string) {
        this.watched.delete(channelId);
        this.scheduler.cancel(channelId);
        this.stored.delete(channelId);
        this.storedLastMessageIds.delete(channelId);
        const tracker = this.trackers.get(channelId);
        if (!tracker) return;
        clearTimeout(tracker.gapTimer);
        clearTimeout(tracker.pollTimer);
        clearTimeout(tracker.retryTimer);
        tracker.pts.clearSkippedUpdates();
        this.trackers.delete(channelId);
        this.host.saveState();
    }
}
