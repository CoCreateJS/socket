import assert from 'node:assert/strict';
import { EventEmitter } from 'node:events';
import test from 'node:test';
import authenticate from '../../../authenticate/src/index.js';
import { SocketServer } from '../../src/server/index.js';

function fixture(record) {
    const events = [];
    const dbRequests = [];
    const server = new EventEmitter();
    server.db = { execute: async request => {
        dbRequests.push(request);
        return { object: record ? [record] : [] };
    } };
    server.kms = { security: { verifyApiKey: (token, hash) => token === 'opaque-token' && hash === 'stored-hash' } };
    const manager = Object.create(SocketServer.prototype);
    Object.assign(manager, {
        server,
        authenticate: authenticate.init(server),
        organizations: new Map(),
        organizationBalances: new Map(),
        wss: { handleUpgrade: (_request, _transport, _head, callback) => {
            manager.pendingHandshake = callback(new EventEmitter());
        } },
        onWebSocket(socket) { this.accepted = socket; }
    });
    server.on('userStatus', event => events.push(event));
    return { manager, events, dbRequests };
}

async function handshake(f, { userId = 'user-key', token = 'opaque-token' } = {}) {
    const query = new URLSearchParams({ socketId: 'socket-a', clientId: 'client-a', userId, token });
    f.manager.upgrade({
        url: `/org-a?${query}`,
        headers: { host: 'app.example.test' }
    }, {}, Buffer.alloc(0), 'wss');
    await f.manager.pendingHandshake;
    return f.manager.accepted;
}

test('successful WebSocket handshake passes token separately and trusts verified identity', async () => {
    const expires = new Date(Date.now() + 60_000).toISOString();
    const f = fixture({
        uuid: 'user-key', type: 'user',
        clients: { 'client-a': { session: { token: 'stored-hash', expires } } }
    });
    const socket = await handshake(f);
    assert.equal(socket.userId, 'user-key');
    assert.equal(socket.expires, Date.parse(expires));
    assert.equal(f.events[0].userId, 'user-key');
    assert.equal(f.events[0].userStatus, 'on');
    assert.equal(f.dbRequests[0].object.uuid, 'user-key');
    assert.equal(f.dbRequests[0].host, 'app.example.test');
});

test('invalid and expired WebSocket sessions initialize anonymously without stale identity', async () => {
    for (const [record, token] of [
        [{ uuid: 'user-key', type: 'user', clients: { 'client-a': { session: { token: 'stored-hash', expires: new Date(Date.now() - 1).toISOString() } } } }, 'opaque-token'],
        [{ uuid: 'user-key', type: 'user', clients: { 'client-a': { session: { token: 'stored-hash', expires: new Date(Date.now() + 60_000).toISOString() } } } }, 'wrong-token']
    ]) {
        const f = fixture(record);
        const socket = await handshake(f, { token });
        assert.equal(socket.userId, null);
        assert.equal(socket.expires, null);
        assert.equal(f.events[0].userId, undefined);
        assert.equal(f.events[0].userStatus, 'off');
    }
});

test('established socket expiration clears identity before processing an application message', async () => {
    const sent = [];
    let authorized = false;
    const manager = Object.create(SocketServer.prototype);
    Object.assign(manager, {
        server: { send: async payload => sent.push(payload), usage: { send() {} } },
        authorize: { check: async () => { authorized = true; return true; } },
        organizations: new Map(),
        users: new Map()
    });
    const socket = {
        id: 'socket-a', clientId: 'client-a', organizationId: 'org-a', host: 'app.example.test',
        userId: 'user-key', expires: Date.now() - 1
    };
    await manager.Message(socket, { execute: 'db.object.read', userId: 'forged-user' });
    assert.equal(socket.userId, null);
    assert.equal(socket.expires, null);
    assert.equal(authorized, false);
    assert.equal(sent[0].execute, 'updateUserStatus');
    assert.equal(sent[0].userId, 'user-key');
});

test('session invalidation retires matching client sockets and clears the preserved sign-out socket', () => {
    const closed = [];
    const manager = Object.create(SocketServer.prototype);
    const current = { id: 'current', userId: 'user-key', expires: Date.now() + 10000 };
    const old = { id: 'old', userId: 'user-key', expires: Date.now() + 10000 };
    const anotherUser = { id: 'other-user', userId: 'other', expires: Date.now() + 10000 };
    const clientSockets = new Map([[current.id, current], [old.id, old], [anotherUser.id, anotherUser]]);
    Object.assign(manager, {
        organizations: new Map([['org-a', { clients: new Map([['client-a', clientSockets]]) }]]),
        delete(id) { closed.push(id); clientSockets.delete(id); }
    });
    manager.invalidateClientSession({
        organizationId: 'org-a', clientId: 'client-a', userId: 'user-key',
        preserveSocketId: 'current', clearPreservedSocket: true
    });
    assert.equal(current.userId, null);
    assert.equal(current.expires, null);
    assert.deepEqual(closed, ['old']);
    assert.equal(clientSockets.has('other-user'), true);
});
