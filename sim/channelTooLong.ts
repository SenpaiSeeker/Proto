import assert from "node:assert/strict";
import bigInt from "big-integer";
import { Api } from "../teleproto/tl";
import { ChannelUpdates } from "../teleproto/client/updates/ChannelUpdates";

type Tracker = {
    pts: {
        init: (pts: number, force?: boolean) => void;
        current: () => number;
    };
    lastMessageId?: number;
    retryTimer?: NodeJS.Timeout;
};

type Internals = {
    trackers: Map<string, Tracker>;
    watched: Map<string, number>;
    tracker: (channelId: string) => Tracker;
    invoke: (channelId: string, create: () => unknown, poll?: boolean) => Promise<unknown>;
};

const logs: string[] = [];

function makeUpdates(dispatched: number[]) {
    const client = {
        _channelPollRequestInterval: 10,
        _channelPollConcurrency: 4,
        _channelPollInterval: 1000,
        _bot: false,
        _destroyed: false,
        _log: {
            debug: (message: string) => logs.push(message),
            info: (message: string) => logs.push(message),
            warn: (message: string) => logs.push(message),
            error: (message: string) => logs.push(message),
        },
        updates: {
            authorizationError: undefined,
            _suspendAuthorization: () => false,
        },
        _entityCache: {
            add: () => {},
        },
        getInputEntity: async () => {
            throw new Error("unexpected getInputEntity");
        },
    };
    const host = {
        client,
        generation: 1,
        isCurrent: (generation: number) => generation === 1,
        dispatch: (update: Api.TypeUpdate) => {
            const id = (update as unknown as { message?: { id?: number } }).message?.id;
            if (id !== undefined) dispatched.push(id);
        },
        saveEntities: async () => {},
        saveState: () => {},
        requestDifference: () => {},
    };
    const updates = new ChannelUpdates(host as never);
    return { client, updates, internals: updates as unknown as Internals };
}

function message(id: number, channelId: string): Api.Message {
    return new Api.Message({
        id,
        peerId: new Api.PeerChannel({ channelId: bigInt(channelId) }),
        date: 1,
        message: `m${id}`,
    } as never);
}

function stubTooLongRequests(channelId: string, historyIds: number[]): Internals["invoke"] {
    return async (_channelId, create) => {
        const request = create() as { className?: string };
        if (request instanceof Api.updates.GetChannelDifference) {
            return new Api.updates.ChannelDifferenceTooLong({
                final: true,
                pts: 600,
                timeout: 0,
                dialog: new Api.Dialog({ pts: 1200, topMessage: 600 } as never),
                messages: [message(600, channelId)],
                chats: [],
                users: [],
            } as never);
        }
        if (request instanceof Api.messages.GetHistory) {
            return new Api.messages.ChannelMessages({
                messages: historyIds.map((id) => message(id, channelId)),
                chats: [],
                users: [],
                pts: 1200,
                count: historyIds.length,
            } as never);
        }
        throw new Error(`unexpected request ${request.className ?? "unknown"}`);
    };
}

function stubFullDifferenceAfterRetry(channelId: string): Internals["invoke"] {
    return async (_channelId, create) => {
        const request = create() as { className?: string; limit?: number };
        if (request instanceof Api.updates.GetChannelDifference) {
            if ((request.limit ?? 0) <= 100) {
                return new Api.updates.ChannelDifferenceTooLong({
                    final: true,
                    pts: 600,
                    timeout: 0,
                    dialog: new Api.Dialog({ pts: 1200, topMessage: 600 } as never),
                    messages: [],
                    chats: [],
                    users: [],
                } as never);
            }
            return new Api.updates.ChannelDifference({
                final: true,
                pts: 900,
                timeout: 0,
                newMessages: [message(502, channelId), message(501, channelId)],
                otherUpdates: [],
                chats: [],
                users: [],
            } as never);
        }
        throw new Error(`unexpected request ${request.className ?? "unknown"}`);
    };
}

async function testRecoversWithBaseline(): Promise<void> {
    const dispatched: number[] = [];
    const { client, updates, internals } = makeUpdates(dispatched);
    const channelId = "555555555";
    const tracker = internals.tracker(channelId);
    tracker.pts.init(100);
    tracker.lastMessageId = 500;
    internals.watched.set(channelId, 1);
    client.getInputEntity = async () =>
        new Api.InputPeerChannel({ channelId: bigInt(channelId), accessHash: bigInt(0) });
    internals.invoke = stubTooLongRequests(channelId, [590, 580]);

    await internals.fetchDifferenceOnce(channelId, tracker);

    assert.deepEqual(dispatched, [580, 590, 600]);
    assert.equal(tracker.lastMessageId, 600);
    assert.equal(tracker.pts.current(), 1200);
    assert.ok(logs.some((entry) => entry.includes("recovered 2 missed messages")));
    updates.stop();
}

async function testRecoversWithoutBaseline(): Promise<void> {
    const dispatched: number[] = [];
    const { client, updates, internals } = makeUpdates(dispatched);
    const channelId = "555555556";
    const tracker = internals.tracker(channelId);
    tracker.pts.init(100);
    internals.watched.set(channelId, 1);
    client.getInputEntity = async () =>
        new Api.InputPeerChannel({ channelId: bigInt(channelId), accessHash: bigInt(0) });
    internals.invoke = stubTooLongRequests(channelId, [590, 580]);

    await internals.fetchDifferenceOnce(channelId, tracker);

    assert.deepEqual(dispatched, [580, 590, 600]);
    assert.equal(tracker.lastMessageId, 600);
    assert.equal(tracker.pts.current(), 1200);
    updates.stop();
}

function testPersistsLastMessageId(): void {
    const first = makeUpdates([]);
    const tracker = first.internals.tracker("555555557");
    tracker.pts.init(10);
    tracker.lastMessageId = 42;
    const snapshot = first.updates.snapshot();
    assert.equal(snapshot.channels["555555557"], 10);
    assert.equal(snapshot.lastMessageIds["555555557"], 42);

    const second = makeUpdates([]);
    second.updates.restore(snapshot.channels, snapshot.lastMessageIds);
    assert.equal(second.internals.tracker("555555557").lastMessageId, 42);
    first.updates.stop();
    second.updates.stop();
}

async function testFullDifferenceAfterRetry(): Promise<void> {
    logs.length = 0;
    const dispatched: number[] = [];
    const { client, updates, internals } = makeUpdates(dispatched);
    const channelId = "555555558";
    const tracker = internals.tracker(channelId);
    tracker.pts.init(100);
    tracker.lastMessageId = 500;
    internals.watched.set(channelId, 1);
    client.getInputEntity = async () =>
        new Api.InputPeerChannel({ channelId: bigInt(channelId), accessHash: bigInt(0) });
    internals.invoke = stubFullDifferenceAfterRetry(channelId);

    await internals.fetchDifferenceOnce(channelId, tracker);

    assert.deepEqual(dispatched, [501, 502]);
    assert.equal(tracker.lastMessageId, 502);
    assert.equal(tracker.pts.current(), 900);
    assert.ok(!logs.some((entry) => entry.includes("difference is too long")));
    updates.stop();
}

async function main(): Promise<void> {
    await testRecoversWithBaseline();
    await testRecoversWithoutBaseline();
    testPersistsLastMessageId();
    await testFullDifferenceAfterRetry();
    console.log("channel too long recovery: OK");
}

void main();
