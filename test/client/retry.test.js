import assert from 'node:assert/strict';
import { test } from 'node:test';
import { SocketClient } from '../../src/client.js';

test('expired peer delivery does not look up or create another socket', async () => {
    const original = SocketClient.getSockets;
    let lookups = 0;
    SocketClient.getSockets = async () => { lookups++; return []; };
    try {
        assert.equal(await SocketClient.transmit({ execute: 'db.object.update' }, Date.now() - 1), false);
        assert.equal(lookups, 0);
    } finally {
        SocketClient.getSockets = original;
    }
});

test('peer delivery retries unavailable sockets within its deadline and ordinary sends do not retry', async () => {
    const original = {
        getSockets: SocketClient.getSockets,
        organizationId: SocketClient.organizationId,
        clientInfo: SocketClient.clientInfo,
        socketConfig: SocketClient.socketConfig,
        serverOrganization: SocketClient.serverOrganization,
        serverStorage: SocketClient.serverStorage,
        organizationBalance: SocketClient.organizationBalance
    };
    let lookups = 0;
    let writes = 0;
    const socket = { id: 'retry-peer', url: 'ws://retry-peer', readyState: 1, connected: true,
        sendEnvelope: async payload => {
            writes++;
            await SocketClient.Message(socket, { ...payload, response: true, broadcastSender: false });
            return 100;
        } };
    SocketClient.clientInfo = { type: 'server' };
    SocketClient.socketConfig = { retry: { delay: 5, maxDelay: 10, multiplier: 2, timeout: 250, jitter: 0 } };
    SocketClient.serverOrganization = SocketClient.serverStorage = SocketClient.organizationBalance = true;
    SocketClient.organizationId = async () => 'retry-org';
    SocketClient.getSockets = async () => ++lookups < 3 ? [] : [socket];
    try {
        const response = await SocketClient.send({ execute: 'db.object.read', organizationId: 'retry-org' });
        assert.equal(response.response, true);
        assert.equal(lookups, 3);
        assert.equal(writes, 1);

        SocketClient.clientInfo = { type: 'browser' };
        lookups = 0;
        SocketClient.getSockets = async () => { lookups++; return []; };
        const pending = SocketClient.send({ execute: 'db.object.read', organizationId: 'retry-org' });
        await new Promise(resolve => setTimeout(resolve, 15));
        const [uuid] = SocketClient.pendingRequests.keys();
        assert.equal(lookups, 1);
        assert.ok(SocketClient.messageQueue.has(uuid));
        SocketClient.rejectPendingMessage(uuid, new Error('test cleanup'));
        await assert.rejects(pending, /test cleanup/);
    } finally {
        SocketClient.getSockets = original.getSockets;
        SocketClient.organizationId = original.organizationId;
        SocketClient.clientInfo = original.clientInfo;
        SocketClient.socketConfig = original.socketConfig;
        SocketClient.serverOrganization = original.serverOrganization;
        SocketClient.serverStorage = original.serverStorage;
        SocketClient.organizationBalance = original.organizationBalance;
    }
});

test('concurrent peer deliveries expire without leaving pending messages or a retry queue', async () => {
    const original = {
        getSockets: SocketClient.getSockets,
        organizationId: SocketClient.organizationId,
        clientInfo: SocketClient.clientInfo,
        socketConfig: SocketClient.socketConfig
    };
    const pendingBefore = SocketClient.pendingRequests.size;
    const messagesBefore = SocketClient.pendingMessages.size;
    SocketClient.clientInfo = { type: 'server' };
    SocketClient.socketConfig = { retry: { delay: 5, maxDelay: 10, multiplier: 2, timeout: 80, jitter: 0 } };
    SocketClient.organizationId = async () => 'retry-org';
    SocketClient.getSockets = async () => [];
    try {
        const deliveries = Array.from({ length: 100 }, (_, index) =>
            SocketClient.send({ execute: 'db.object.read', organizationId: 'retry-org', index }));
        await new Promise(resolve => setTimeout(resolve, 10));
        assert.equal(SocketClient.pendingRequests.size, pendingBefore + deliveries.length);
        assert.equal(SocketClient.pendingMessages.size, messagesBefore + deliveries.length);
        assert.equal(SocketClient.messageQueue.size, 0);
        const results = await Promise.allSettled(deliveries);
        assert.ok(results.every(result => result.status === 'rejected'));
        assert.equal(SocketClient.pendingRequests.size, pendingBefore);
        assert.equal(SocketClient.pendingMessages.size, messagesBefore);
        assert.equal(SocketClient.messageQueue.size, 0);
    } finally {
        SocketClient.getSockets = original.getSockets;
        SocketClient.organizationId = original.organizationId;
        SocketClient.clientInfo = original.clientInfo;
        SocketClient.socketConfig = original.socketConfig;
    }
});
