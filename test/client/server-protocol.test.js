import assert from 'node:assert/strict';
import { test } from 'node:test';
import { SocketClient } from '../../src/client.js';

const context = { organizationId: async () => 'org', get: () => false, delete() {} };

test('server protocol selection retains WSS default and loopback WS behavior', async () => {
    const endpoint = async host => SocketClient.getUrls.call(context, {
        host,
        organizationId: 'org',
        balancer: 'mesh'
    });

    assert.deepEqual(await endpoint('dev.example.test'), ['wss://dev.example.test/org']);
    assert.deepEqual(await endpoint('dev.example.test:8443'), ['wss://dev.example.test:8443/org']);
    assert.deepEqual(await endpoint('127.0.0.1:3000'), ['ws://127.0.0.1:3000/org']);
    assert.deepEqual(await endpoint('wss://dev.example.test:8443'), ['wss://dev.example.test:8443/org']);
});
