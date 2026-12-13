import assert from 'node:assert/strict';
import { test } from 'node:test';
import { SocketClient } from '../../src/client.js';

test('reconnect scheduling deduplicates timers, stays capped, and resets on connect', async () => {
    const original = {
        setTimeout: globalThis.setTimeout,
        clearTimeout: globalThis.clearTimeout,
        create: SocketClient.create,
        Message: SocketClient.Message,
        socketConfig: SocketClient.socketConfig,
        checkMessageQueue: SocketClient.checkMessageQueue
    };
    const timers = [];
    const connection = {};
    const url = `ws://reconnect-test-${Date.now()}`;
    const sockets = [];
    globalThis.setTimeout = (callback, delay) => {
        const timer = { callback, delay, cleared: false };
        timers.push(timer);
        return timer;
    };
    globalThis.clearTimeout = timer => { if (timer) timer.cleared = true; };
    SocketClient.socketConfig = { reconnect: { delay: 100, maxDelay: 200, multiplier: 2, jitter: 0 } };
    SocketClient.Message = async () => {};
    SocketClient.checkMessageQueue = () => {};
    SocketClient.create = async () => {
        const socket = { url, id: `reconnect-${sockets.length}`, readyState: 3 };
        sockets.push(socket);
        SocketClient.set(socket);
    };
    try {
        const first = { url, id: 'reconnect-first', readyState: 3 };
        sockets.push(first);
        SocketClient.set(first);
        SocketClient.reconnect(connection, first);
        SocketClient.reconnect(connection, first);
        assert.deepEqual(timers.map(timer => timer.delay), [100]);

        for (const expected of [200, 200]) {
            timers.at(-1).callback();
            await Promise.resolve();
            SocketClient.reconnect(connection, sockets.at(-1));
            assert.equal(timers.at(-1).delay, expected);
        }
        timers.at(-1).callback();
        await Promise.resolve();
        SocketClient.reconnect(connection, sockets.at(-1));
        assert.equal(timers.at(-1).delay, 200);
        timers.at(-1).callback();
        await Promise.resolve();
        assert.deepEqual(timers.map(timer => timer.delay), [100, 200, 200, 200]);

        const connected = sockets.at(-1);
        connected.receiveEnvelope = () => ({ value: { execute: 'connect' } });
        await SocketClient.onMessage(connected, 'ready', connection);
        SocketClient.reconnect(connection, connected);
        assert.equal(timers.at(-1).delay, 100);
    } finally {
        for (const socket of sockets) SocketClient.delete(socket.url);
        globalThis.setTimeout = original.setTimeout;
        globalThis.clearTimeout = original.clearTimeout;
        SocketClient.create = original.create;
        SocketClient.Message = original.Message;
        SocketClient.socketConfig = original.socketConfig;
        SocketClient.checkMessageQueue = original.checkMessageQueue;
    }
});
