import assert from 'node:assert/strict';
import { test } from 'node:test';
import { SocketClient } from '../../src/client.js';

const requestStateKey = (destination, uuid) => JSON.stringify([destination, uuid]);

test('unavailable peer sends queue without an implicit delivery deadline or retry loop', async () => {
    const original = {
        getSockets: SocketClient.getSockets,
        getUrls: SocketClient.getUrls,
        organizationId: SocketClient.organizationId,
        socketConfig: SocketClient.socketConfig
    };
    const uuid = 'queued-peer-request';
    const destination = 'ws://retry-peer/retry-org';
    const key = requestStateKey(destination, uuid);
    let lookups = 0;
    SocketClient.socketConfig = { retry: { delay: 1, maxDelay: 1, multiplier: 1, timeout: 1 } };
    SocketClient.organizationId = async () => 'retry-org';
    SocketClient.getUrls = async () => [destination];
    SocketClient.getSockets = async () => { lookups++; return []; };
    try {
        const pending = SocketClient.send({ execute: 'db.object.read', uuid });
        await new Promise(resolve => setTimeout(resolve, 20));

        assert.equal(lookups, 1);
        assert.ok(SocketClient.pendingRequests.has(key));
        assert.ok(SocketClient.messageQueue.has(key));
        SocketClient.rejectPendingMessage(key, new Error('test cleanup'));
        await assert.rejects(pending, /test cleanup/);
    } finally {
        SocketClient.getSockets = original.getSockets;
        SocketClient.getUrls = original.getUrls;
        SocketClient.organizationId = original.organizationId;
        SocketClient.socketConfig = original.socketConfig;
    }
});
