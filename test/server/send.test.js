import { test } from 'node:test';
import assert from 'node:assert/strict';
import { SocketServer } from '../../src/server.js';
import { decodeSegments } from '@cocreate/coson';
import { receiveSocketSegment, releaseSocketSegments } from '../../src/core/transport.js';

function fixture() {
    const manager = Object.create(SocketServer.prototype);
    const attempts = [];
    const usage = [];
    manager.config = { retry: { timeout: 100 } };
    manager.pendingRequests = new Map();
    manager.organizations = new Map();
    manager.sockets = new Map();
    manager.authorize = { request: async () => true };
    manager.server = {
        id: 'server', workerId: 1,
        config: { get: () => undefined },
        usage: { send: data => usage.push(data) },
        emit: (...args) => manager.emit(...args),
        api: { send: data => manager.emit('api', data) },
        db: { execute: async data => ({ ...data, success: true }) }
    };

    function socket(id, clientId = 'client', failure) {
        const connection = {
            id, clientId, organizationId: 'org', readyState: 1,
            send(payload, callback) {
                attempts.push(id);
                if (failure === 'throw') throw new Error('write failed');
                const complete = receiveSocketSegment(connection, payload, typeof payload !== 'string');
                if (complete) {
                    connection.lastMessage = decodeSegments(complete, { operators: false });
                    releaseSocketSegments(connection, complete);
                }
                setImmediate(() => callback?.(failure ? new Error('write failed') : undefined));
            }
        };
        manager.sockets.set(id, connection);
        return connection;
    }

    async function send(sockets, data = {}) {
        return manager.send(sockets, { execute: 'db.object.read', organizationId: 'org', ...data });
    }
    return { manager, attempts, usage, socket, send };
}

test('send writes only to explicit recipients and removes the broadcast transport option', async () => {
    const f = fixture();
    const ignored = f.socket('ignored', 'other-client');
    const origin = f.socket('origin');

    const result = await f.send([origin], {
        broadcast: true,
        nested: { value: 'preserved' }
    });

    assert.equal(result.socket, origin);
    assert.ok(result.bytes > 0);
    assert.deepEqual(f.attempts, ['origin']);
    assert.equal('broadcast' in origin.lastMessage, false);
    assert.deepEqual(origin.lastMessage.nested, { value: 'preserved' });
    assert.equal(ignored.lastMessage, undefined);
    assert.equal(f.usage.length, 1);
});

for (const failure of ['closed', 'callback', 'throw']) {
    test(`send tries the next explicit recipient after ${failure} failure`, async t => {
        t.mock.method(console, 'error', () => {});
        const f = fixture();
        const fallback = f.socket('fallback');
        const first = f.socket('first', 'client', failure);
        if (failure === 'closed') first.readyState = 3;

        const result = await f.send([first, fallback]);

        assert.equal(result.socket, fallback);
        assert.deepEqual(f.attempts, failure === 'closed' ? ['fallback'] : ['first', 'fallback']);
        assert.equal(f.usage.length, 1);
    });
}

test('failed writes are not counted as delivery', async t => {
    t.mock.method(console, 'error', () => {});
    const f = fixture();
    const first = f.socket('first', 'client', 'callback');
    const second = f.socket('second', 'client', 'callback');

    assert.equal(await f.send([first, second]), false);
    assert.deepEqual(f.attempts, ['first', 'second']);
    assert.equal(f.usage.length, 0);
});

test('SocketServer sends the response directly on the accepted socket', async () => {
    const f = fixture();
    const socket = f.socket('requester');
    f.manager.authorize = { request: async () => true };
    f.manager.server.db.execute = async request => ({
        ...request,
        success: true,
        object: [{ uuid: 'record' }]
    });

    await f.manager.Message(socket, {
        execute: 'db.object.read', uuid: 'request-id', object: { uuid: 'record' }
    });

    assert.equal(socket.lastMessage.execute, 'db.object.read');
    assert.equal(socket.lastMessage.uuid, 'request-id');
    assert.equal(socket.lastMessage.response, true);
    assert.equal(socket.lastMessage.object[0].uuid, 'record');
    assert.deepEqual(f.attempts, ['requester']);
});

test('ambiguous duplicate peer requests execute once and replay the correlated response', async () => {
    const f = fixture();
    const peer = f.socket('peer-socket', 'peer-server');
    peer.clientInfo = { type: 'server', serverId: 'remote-server', workerId: 2 };
    let executions = 0;
    f.manager.server.operation = { execute: async () => {
        executions++;
        await new Promise(resolve => setTimeout(resolve, 10));
        return { result: 'completed-once' };
    } };
    const request = { execute: 'operation.run', uuid: 'ambiguous-peer-request', organizationId: 'org' };

    await Promise.all([f.manager.Message(peer, { ...request }), f.manager.Message(peer, { ...request })]);

    assert.equal(executions, 1);
    assert.equal(peer.lastMessage.uuid, request.uuid);
    assert.equal(peer.lastMessage.result, 'completed-once');
    assert.equal(peer.lastMessage.response, true);
});

test('worker presence fallback maps worker IDs directly from workerBase', () => {
    const f = fixture();
    const presence = [];
    Object.assign(f.manager, {
        client: { clientId: 'server-a', clientInfo: {} },
        saveClientPresence: (socket, active, firstSocket) => presence.push({ socket, active, firstSocket })
    });
    Object.assign(f.manager.server, {
        config: { get: key => key === 'ports.workerBase' ? 8000 : undefined },
        id: 'server-a', workerId: 2, host: 'example.test'
    });

    f.manager.setWorkerPresence('org', true);

    assert.equal(f.manager.client.clientInfo.workerHttpsPort, 8002);
    assert.equal(presence[0].socket.socketUrl, 'https://example.test:8002/org');
});

test('client presence includes the runtime clusterId when available and omits it standalone', async () => {
    for (const clusterId of ['cluster-a', undefined]) {
        const f = fixture();
        const writes = [];
        f.manager.clientWrites = new Map();
        f.manager.serverId = 'server-a';
        f.manager.workerId = 2;
        f.manager.server.clusterId = clusterId;
        f.manager.server.db.execute = async request => {
            writes.push(request);
            return { ...request, success: true, object: [request.object] };
        };
        await f.manager.saveClientPresence({ clientId: 'client-a', organizationId: 'org', host: 'example.test' }, true, true);
        const registration = writes.find(request => request.execute === 'db.object.update').object;
        if (clusterId === undefined) assert.equal('clusterId' in registration, false);
        else assert.equal(registration.clusterId, clusterId);
    }
});

test('authorized request responses reach the origin without a second keyless authorization', async () => {
    const f = fixture();
    const socket = f.socket('requester');
    const checks = [];
    f.manager.authorize = {
        request: async data => {
            checks.push({ execute: data.execute, hasApiKey: Boolean(data.apiKey) });
            return data.apiKey === 'valid-key';
        }
    };

    await f.manager.Message(socket, {
        execute: 'db.object.update', array: 'files', uuid: 'request-id', apiKey: 'valid-key'
    });

    assert.deepEqual(checks, [{ execute: 'db.object.update', hasApiKey: true }]);
    assert.equal(socket.lastMessage.response, true);
    assert.equal(socket.lastMessage.success, true);
    assert.equal(socket.lastMessage.uuid, 'request-id');
});

test('incoming messages replace client-supplied identity with accepted socket values', async () => {
    const f = fixture();
    const socket = f.socket('trusted-socket', 'trusted-client');
    Object.assign(socket, { userId: 'trusted-user', host: 'trusted.example' });
    const received = [];
    f.manager.authorize = {
        request: async data => {
            received.push({ data, userId: data.userId });
            return true;
        }
    };
    f.manager.on('api', data => received.push({ routed: data }));
    const data = {
        execute: 'api.example',
        userId: 'forged-user',
        socketId: 'forged-socket',
        clientId: 'forged-client',
        organizationId: 'forged-org',
        host: 'forged.example',
        socket: { userId: 'forged-socket-user', id: 'forged-socket' }
    };

    await f.manager.Message(socket, data);

    assert.equal(received[0].userId, 'trusted-user');
    assert.equal(received[0].data.userId, 'trusted-user');
    assert.equal(received[0].data.socketId, 'trusted-socket');
    assert.equal(received[0].data.clientId, 'trusted-client');
    assert.equal(received[0].data.organizationId, 'org');
    assert.equal(received[0].data.host, 'trusted.example');
    assert.deepEqual(received[0].data.socket, { userId: 'forged-socket-user', id: 'forged-socket' });
    assert.equal(received[1].routed, data);
    assert.equal(received[1].routed.socket, data.socket);
});

test('incoming unauthenticated messages cannot retain a supplied user ID', async () => {
    const f = fixture();
    const socket = f.socket('anonymous-socket', 'anonymous-client');
    const received = [];
    f.manager.authorize = {
        request: async data => {
            received.push({ data, userId: data.userId });
            return true;
        }
    };
    f.manager.on('api', data => received.push({ routed: data }));

    await f.manager.Message(socket, { execute: 'api.example', userId: 'forged-user' });

    assert.equal(received[0].userId, undefined);
    assert.equal('userId' in received[0].data, false);
    assert.equal(received[0].data.socketId, 'anonymous-socket');
    assert.equal(received[0].data.clientId, 'anonymous-client');
    assert.equal(received[0].data.organizationId, 'org');
});

test('authorization requests remain scoped to the accepted tenant', async () => {
    const f = fixture();
    const socket = f.socket('socket');
    const checked = [];
    f.manager.authorize = { request: async data => {
        checked.push({ organizationId: data.organizationId, database: data.database });
        return true;
    } };
    let received;
    f.manager.on('db.object.read', data => { received = data; });

    await f.manager.Message(socket, { execute: 'db.object.read', array: 'files' });

    assert.equal(received.organizationId, 'org');
    assert.equal(received.database, undefined);
    assert.deepEqual(checked, [{ organizationId: 'org', database: undefined }]);
});
