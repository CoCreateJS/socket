import assert from 'node:assert/strict';
import { test } from 'node:test';
import { EventEmitter } from 'node:events';
import { SocketServer } from '../src/server.js';
import { defaultSocketConfig, resolveSocketConfig } from '../src/core/config.js';
import { createBackoff } from '../src/core/backoff.js';

test('socket configuration merges defaults, shared get, then organization query', async () => {
    assert.deepEqual(defaultSocketConfig.retry, { delay: 100, maxDelay: 2000, multiplier: 2, timeout: 10000 });
    const calls = [];
    const config = {
        get: async key => { calls.push(`get:${key}`); return { reconnect: { delay: 50 }, retry: { timeout: 5000 } }; },
        query: async key => { calls.push(`query:${key}`); return { retry: { maxDelay: 500 } }; }
    };
    const resolved = await resolveSocketConfig(config, 'org');
    assert.deepEqual(calls, ['get:socket', 'query:socket']);
    assert.deepEqual(resolved, {
        ...defaultSocketConfig,
        reconnect: { ...defaultSocketConfig.reconnect, delay: 50 },
        retry: { ...defaultSocketConfig.retry, timeout: 5000, maxDelay: 500 }
    });
});

test('socket configuration skips organization query without organization and preserves partial defaults', async () => {
    let queried = false;
    const resolved = await resolveSocketConfig({
        get: async () => ({ defer: { duration: 9000 } }),
        query: async () => { queried = true; return { retry: { delay: 1 } }; }
    });
    assert.equal(queried, false);
    assert.deepEqual(resolved.defer, { memory: { on: 85, off: 80 }, duration: 9000 });
    assert.deepEqual(resolved.retry, defaultSocketConfig.retry);
});

test('Socket Server passes its resolved shared config to the embedded Socket Client', () => {
    const server = Object.assign(new EventEmitter(), {
        id: 'server', workerId: 1,
        config: { get: () => undefined },
        organizationId: 'org'
    });
    const resolved = { defer: { duration: 500 }, retry: { delay: 20 } };
    const socket = new SocketServer(server, resolved);
    assert.strictEqual(socket.client.socketConfig, resolved);
    socket.close();
});

test('backoff grows exponentially, stays capped with jitter, and resets', () => {
    const backoff = createBackoff({ delay: 100, maxDelay: 2000, multiplier: 2, jitter: 0.2 });
    const values = Array.from({ length: 12 }, () => backoff.next());
    assert.ok(values.every(value => value >= 80 && value <= 2000));
    assert.ok(values.slice(5).every(value => value <= 2000));
    backoff.reset();
    assert.ok(backoff.next() >= 80 && backoff.next() <= 240);
});
