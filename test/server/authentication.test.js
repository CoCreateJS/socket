import assert from 'node:assert/strict';
import { EventEmitter } from 'node:events';
import test from 'node:test';
import authenticate from '../../../authenticate/src/server.js';
import { SocketServer } from '../../src/server.js';

function fixture(record) {
    const events = [];
    const dbRequests = [];
    const server = new EventEmitter();
    server.db = { execute: async request => {
        dbRequests.push(request);
        return { object: record ? Array.isArray(record) ? record : [record] : [] };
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

async function handshake(f, { userId = 'user-key', clientId = 'client-a', token = 'opaque-token', serverId, headers = {} } = {}) {
    const query = new URLSearchParams({ socketId: 'socket-a', token,
        ...(clientId !== undefined ? { clientId } : {}),
        ...(userId !== undefined ? { userId } : {}), ...(serverId ? { serverId } : {}) });
    f.manager.upgrade({
        url: `/org-a?${query}`,
        headers: { host: 'app.example.test', ...headers }
    }, {}, Buffer.alloc(0), 'wss');
    await f.manager.pendingHandshake;
    return f.manager.accepted;
}

test('successful WebSocket handshake passes token separately and trusts verified identity', async () => {
    const expires = new Date(Date.now() + 60_000).toISOString();
    const f = fixture({
        uuid: 'independent-key-record', type: 'user', userId: 'user-key',
        clients: { 'client-a': { session: { token: 'stored-hash', expires } } }
    });
    const socket = await handshake(f);
    assert.equal(socket.userId, 'user-key');
    assert.equal(socket.expires, Date.parse(expires));
    assert.equal(f.events[0].userId, 'user-key');
    assert.equal(f.events[0].userStatus, 'on');
    assert.deepEqual(f.dbRequests[0].filter.query, { type: 'user', userId: 'user-key' });
    assert.equal(f.dbRequests[0].host, 'app.example.test');
});

test('standalone server token ignores API-key metadata and keeps header API key as transport state', async () => {
    const expires = new Date(Date.now() + 60_000).toISOString();
    const f = fixture({ uuid: 'token-record', type: 'token', serverId: 'server-a', token: 'stored-hash', expires, apiKey: 'associated-key' });
    const socket = await handshake(f, {
        userId: '', clientId: undefined, serverId: 'server-a',
        headers: { 'x-api-key': 'header-key', cookie: 'apiKey=cookie-key' }
    });
    assert.equal(socket.userId, null);
    assert.equal(socket.apiKey, 'header-key');
    assert.ok(f.dbRequests.some(request => request.filter?.query?.type === 'token' && request.filter.query.serverId === 'server-a'));
    assert.equal(f.dbRequests.some(request => request.filter?.query?.type === 'apiKey'), false);
});

test('invalid and expired WebSocket sessions initialize anonymously without stale identity', async () => {
    for (const [record, token] of [
        [{ uuid: 'independent-key-record', userId: 'user-key', type: 'user', clients: { 'client-a': { session: { token: 'stored-hash', expires: new Date(Date.now() - 1).toISOString() } } } }, 'opaque-token'],
        [{ uuid: 'independent-key-record', userId: 'user-key', type: 'user', clients: { 'client-a': { session: { token: 'stored-hash', expires: new Date(Date.now() + 60_000).toISOString() } } } }, 'wrong-token']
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
        userId: 'user-key', expires: Date.now() - 1, authenticated: true
    };
    await manager.Message(socket, { execute: 'db.object.read', userId: 'forged-user' });
    assert.equal(socket.userId, null);
    assert.equal(socket.expires, null);
    assert.equal(authorized, false);
    assert.equal(sent[0].execute, 'updateUserStatus');
    assert.equal(sent[0].userId, 'user-key');
});

test('standalone authenticated socket expires without a user status update', async () => {
    const sent = [];
    const manager = Object.create(SocketServer.prototype);
    Object.assign(manager, {
        server: { send: async payload => sent.push(payload), usage: { send() {} } },
        authorize: { request: async () => { assert.fail('Expired identity must be cleared before authorization'); } },
        organizations: new Map(), users: new Map()
    });
    const socket = {
        id: 'socket-a', clientId: 'client-a', organizationId: 'org-a', host: 'app.example.test',
        userId: null, apiKey: 'transport-key', authenticated: true, expires: Date.now() - 1
    };
    await manager.Message(socket, { execute: 'db.object.read' });
    assert.equal(socket.authenticated, false);
    assert.equal(socket.apiKey, 'transport-key');
    assert.deepEqual(sent, []);
});

test('session invalidation retires matching client sockets and clears the preserved sign-out socket', () => {
    const closed = [];
    const manager = Object.create(SocketServer.prototype);
    const current = { id: 'current', userId: 'user-key', expires: Date.now() + 10000, apiKey: 'transport-key' };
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
    assert.equal(current.apiKey, 'transport-key');
    assert.deepEqual(closed, ['old']);
    assert.equal(clientSockets.has('other-user'), true);
});
