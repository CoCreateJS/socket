import { test } from 'node:test';
import assert from 'node:assert/strict';
import { EventEmitter } from 'node:events';
import { SocketServer } from '../../src/server/index.js';
import { decodeSegments } from '@cocreate/coson';
import { receiveSocketSegment, releaseSocketSegments } from '../../src/transport.js';

function fixture() {
    const manager = new EventEmitter();
    Object.setPrototypeOf(manager, SocketServer.prototype);
    const attempts = [];
    const usage = [];
    const clients = new Map();
    manager.awareness = new Map();
    manager.organizations = new Map([['org', { clients }]]);
    manager.sockets = new Map();
    manager.server = {
        config: { get: () => undefined },
        usage: { send: data => usage.push(data) }, send() {},
        emit: (...args) => manager.emit(...args),
        api: { send: data => manager.emit('api', data) },
        db: { execute: async data => { manager.emit(data.execute, data); return { ...data, success: true }; } }
    };
    function socket(id, clientId = 'client', failure) {
        const socket = {
            id, clientId, organizationId: 'org', readyState: 1,
            send(payload, callback) {
                attempts.push(id);
                if (failure === 'throw') throw new Error('write failed');
                const complete = receiveSocketSegment(socket, payload, typeof payload !== 'string');
                if (complete) {
                    socket.lastMessage = decodeSegments(complete, { operators: false });
                    releaseSocketSegments(socket, complete);
                }
                setImmediate(() => callback?.(failure ? new Error('write failed') : undefined));
            }
        };
        if (!clients.has(clientId)) clients.set(clientId, new Map());
        clients.get(clientId).set(id, socket);
        manager.sockets.set(id, socket);
        return socket;
    }
    async function send(extra = {}) {
        let notification;
        manager.once('notification', (data) => { notification = data; });
        await manager.send({ execute: 'db.object.read', organizationId: 'org', ...extra });
        return notification.sent;
    }
    return { manager, attempts, usage, clients, socket, send };
}

test('requesting socket wins over older tabs, with one write per client', async () => {
    const f = fixture();
    f.socket('older');
    const origin = f.socket('origin');
    f.socket('other', 'other-client');
    assert.deepEqual(await f.send({ socketId: origin.id, broadcast: true }), ['client', 'other-client']);
    assert.deepEqual(f.attempts, ['origin', 'other']);
    assert.equal(f.usage.length, 2);
});

for (const failure of ['closed', 'callback', 'throw']) {
    test(`falls back after ${failure} failure and stops after success`, async (t) => {
        t.mock.method(console, 'error', () => {});
        const f = fixture();
        f.socket('fallback');
        f.socket('unused');
        const origin = f.socket('origin', 'client', failure);
        if (failure === 'closed') origin.readyState = 3;
        assert.deepEqual(await f.send({ socketId: origin.id }), ['client']);
        assert.deepEqual(f.attempts, failure === 'closed' ? ['fallback'] : ['origin', 'fallback']);
        assert.equal(f.usage.length, 1);
    });
}

test('awareness delivery includes the origin and uses other tabs as fallback', async () => {
    const f = fixture();
    f.socket('fallback');
    const origin = f.socket('origin', 'client', 'callback');
    f.socket('registered', 'other-client');
    f.socket('unrelated', 'unrelated-client');
    f.manager.setAwareness(f.manager.sockets.get('registered'), ['updates']);
    assert.deepEqual(await f.send({ execute: 'db.object.update', socketId: origin.id, awareness: ['updates'] }), ['other-client', 'client']);
    assert.deepEqual(f.attempts, ['registered', 'origin', 'fallback']);
});

test('awareness ordering cannot select an older tab before the origin', async () => {
    const f = fixture();
    f.socket('older');
    const origin = f.socket('origin');
    f.manager.setAwareness(origin, ['updates']);
    await f.send({ execute: 'db.object.update', socketId: origin.id, awareness: ['updates'] });
    assert.deepEqual(f.attempts, ['origin']);
});

test('failed writes are not counted as delivery', async () => {
    const f = fixture();
    const origin = f.socket('origin', 'client', 'callback');
    f.socket('fallback', 'client', 'callback');
    assert.deepEqual(await f.send({ socketId: origin.id }), []);
    assert.equal(f.usage.length, 0);
});

test('direct client ID delivery also stops after the first success', async () => {
    const f = fixture();
    f.socket('first');
    f.socket('unused');
    assert.deepEqual(await f.send({ clientId: 'client' }), ['client']);
    assert.deepEqual(f.attempts, ['first']);
});

test('socket payload data is preserved without participating in recipient selection', async () => {
    const f = fixture();
    const origin = f.socket('origin', 'client');
    f.socket('other', 'other-client');
    let delivered;
    const write = origin.send;
    origin.send = (payload, callback) => { write(payload, callback); delivered = origin.lastMessage; };
    const socket = { id: 'other', organizationId: 'another-org', purpose: 'application data' };
    await f.send({ socketId: 'origin', socket });
    assert.deepEqual(f.attempts, ['origin']);
    assert.deepEqual(delivered.socket, socket);
});

for (const lookup of ['no matches', 'no awareness', 'no organization', 'unregistered broadcast']) {
    test(`requester remains a recipient with ${lookup}`, async () => {
        const f = fixture();
        const origin = f.socket('origin');
        const data = { socketId: origin.id, awareness: ['missing'] };
        if (lookup === 'no awareness') {
            delete f.manager.awareness;
        } else if (lookup === 'no organization') {
            f.manager.organizations.clear();
        } else if (lookup === 'unregistered broadcast') {
            f.clients.clear();
            delete data.awareness;
            data.broadcast = true;
        }
        assert.deepEqual(await f.send(data), ['client']);
        assert.deepEqual(f.attempts, ['origin']);
    });
}

test('socket send is local-only, resolves undefined, and preserves the routing envelope', async () => {
    const f = fixture();
    const socket = f.socket('one');
    Object.assign(f.manager.server, { id: 'node', workerId: 1, cluster_id: 'local-cluster' });
    const write = socket.send;
    socket.send = (payload, callback) => {
        const complete = receiveSocketSegment(socket, payload, typeof payload !== 'string');
        const message = complete && decodeSegments(complete, { operators: false });
        if (complete) releaseSocketSegments(socket, complete);
        if (!message) return write(payload, callback);
        for (const field of ['serverId', 'workerId', 'clusterId']) assert.equal(field in message, false);
        write(payload, callback);
    };
    f.manager.server.send = () => assert.fail('Socket transport must never call server.send');
    const data = { execute: 'db.object.read', organizationId: 'org', clientId: 'client',
        filter: { query: { _id: { $eq: '$userId' } } } };
    assert.equal(await f.manager.send(data), undefined);
    assert.deepEqual(data.filter.query, { _id: { $eq: '$userId' } });
    assert.deepEqual(f.attempts, ['one']);
});

test('incoming cursor dispatch enters server.send instead of raw socket delivery', async () => {
    const f = fixture();
    const socket = f.socket('one');
    const routed = [];
    f.manager.server.send = data => routed.push(data);
    f.manager.send = () => assert.fail('Incoming component messages must enter server.send');
    const data = { execute: 'cursor', organizationId: 'org' };
    await f.manager.Message(socket, data);
    assert.deepEqual(routed, [data]);
});

test('Socket dispatch preserves DB methods through authorization and delivery', async () => {
    const f = fixture();
    const socket = f.socket('requester');
    const checked = [], requests = [];
    f.manager.authorize = {
        check: async data => { checked.push(data.execute); return true; }
    };
    f.manager.server.db.execute = async (request, options) => {
        assert.deepEqual(options, { send: true });
        requests.push(request);
        await f.manager.send({ ...request, success: true, awareness: ['record'], object: [{ uuid: 'record' }] });
    };

    await f.manager.Message(socket, {
        execute: 'db.object.read', uuid: 'request-id', object: { uuid: 'record' }
    });
    assert.equal(requests.length, 1);
    assert.equal(requests[0].execute, 'db.object.read');
    assert.deepEqual(checked, ['db.object.read', 'db.object.read']);
    assert.equal(socket.lastMessage.execute, 'db.object.read');
    assert.equal(socket.lastMessage.uuid, 'request-id');
    assert.equal(socket.lastMessage.object[0].uuid, 'record');

    await f.manager.Message(socket, { execute: 'db.object.read', array: 'records', uuid: 'next-request-id' });
    assert.equal(requests.length, 2);
    assert.equal(requests[1].array, 'records');
    assert.equal(socket.lastMessage.uuid, 'next-request-id');
});

test('incoming messages replace client-supplied identity with accepted socket values', async () => {
    const f = fixture();
    const socket = f.socket('trusted-socket', 'trusted-client');
    Object.assign(socket, { userId: 'trusted-user', host: 'trusted.example' });
    const received = [];
    f.manager.authorize = {
        check: async (data, userId) => {
            received.push({ data, userId });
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
        check: async (data, userId) => {
            received.push({ data, userId });
            return true;
        }
    };
    f.manager.on('api', data => received.push({ routed: data }));
    const data = { execute: 'api.example', userId: 'forged-user' };

    await f.manager.Message(socket, data);

    assert.equal(received[0].userId, undefined);
    assert.equal('userId' in received[0].data, false);
    assert.equal(received[0].data.socketId, 'anonymous-socket');
    assert.equal(received[0].data.clientId, 'anonymous-client');
    assert.equal(received[0].data.organizationId, 'org');
});

test('activity records terminate their own logging flow', async () => {
    const f = fixture();
    const activities = [];
    const pending = [];
    f.manager.on('db.object.create', request => {
        activities.push(request);
        // Bound a regression instead of allowing it to recurse indefinitely.
        if (activities.length < 3) pending.push(f.manager.send({ ...request, object: [{ _id: 'activity' }] }));
    });
    await f.manager.send({ execute: 'db.object.create', array: 'users', organizationId: 'org', object: [{ _id: 'user' }] });
    await Promise.all(pending);
    assert.equal(activities.length, 1);
    assert.equal(activities[0].log, false);
    await f.manager.send({ execute: 'db.object.create', array: 'activities', organizationId: 'org', object: [{ _id: 'manual-activity' }] });
    assert.equal(activities.length, 1, 'Activity writes do not generate more activity writes');
});

test('missing external storage keeps the request tenant-scoped and does not retry on the platform', async () => {
    const f = fixture();
    const socket = f.socket('socket');
    const checked = [];
    f.manager.authorize = { check: async data => {
        checked.push({ organizationId: data.organizationId, database: data.database });
        return { serverStorage: false };
    } };
    let received;
    f.manager.on('db.object.read', data => { received = data; });
    await f.manager.Message(socket, {
        execute: 'db.object.read', array: 'files'
    });
    assert.equal(received.organizationId, 'org');
    assert.equal(received.database, undefined);
    assert.equal('replyOrganizationId' in received, false);
    assert.deepEqual(checked, [{ organizationId: 'org', database: undefined }]);
});
