import assert from 'node:assert/strict';
import { EventEmitter } from 'node:events';
import test from 'node:test';
import authenticate from '../../../authenticate/src/server.js';
import { SocketServer } from '../../src/server.js';

function fixture(record) {
    const dbRequests = [];
    const server = new EventEmitter();
    server.db = { execute: async request => {
        dbRequests.push(request);
        return { object: record ? Array.isArray(record) ? record : [record] : [] };
    } };
    server.kms = { security: { verifyApiKey: (token, hash) => token === 'opaque-token' && hash === 'stored-hash' } };
    server.send = async () => true;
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
    return { manager, dbRequests };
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
    }
});

test('established socket expiration clears identity before processing an application message', async () => {
    const sent = [];
    let authorized = false;
    const manager = Object.create(SocketServer.prototype);
    Object.assign(manager, {
        server: { send: async payload => sent.push(payload), usage: { send() {} } },
        authenticate: { execute: async payload => payload },
        authorize: { check: async () => { authorized = true; return true; } },
        organizations: new Map([['org-a', { host: 'app.example.test', clients: new Map([['client-a', new Map()]]) }]]),
        users: new Map()
    });
    const socket = {
        id: 'socket-a', clientId: 'client-a', organizationId: 'org-a', host: 'app.example.test',
        userId: 'user-key', expires: Date.now() - 1, authenticated: true
    };
    manager.organizations.get('org-a').clients.get('client-a').set(socket.id, socket);
    manager.users.set('user-key', { sockets: new Map([[socket.id, socket]]) });
    await manager.Message(socket, { execute: 'db.object.read', userId: 'forged-user' });
    assert.equal(socket.userId, null);
    assert.equal(socket.expires, null);
    assert.equal(authorized, false);
    assert.equal(sent[0].execute, 'session');
    assert.equal(sent[0].userId, 'user-key');
    assert.deepEqual(sent[0].session, { scope: 'client', status: false });
});

test('standalone authenticated socket expires through the session event', async () => {
    const sent = [];
    const manager = Object.create(SocketServer.prototype);
    Object.assign(manager, {
        server: { send: async payload => sent.push(payload), usage: { send() {} } },
        authenticate: { execute: async payload => payload },
        authorize: { request: async () => { assert.fail('Expired identity must be cleared before authorization'); } },
        organizations: new Map([['org-a', { host: 'app.example.test', clients: new Map([['client-a', new Map()]]) }]]), users: new Map()
    });
    const socket = {
        id: 'socket-a', clientId: 'client-a', organizationId: 'org-a', host: 'app.example.test',
        userId: null, apiKey: 'transport-key', authenticated: true, expires: Date.now() - 1
    };
    manager.organizations.get('org-a').clients.get('client-a').set(socket.id, socket);
    await manager.Message(socket, { execute: 'db.object.read' });
    assert.equal(socket.authenticated, false);
    assert.equal(socket.apiKey, 'transport-key');
    assert.deepEqual(sent[0], {
        execute: 'session', organizationId: 'org-a', clientId: 'client-a', userId: null,
        session: { scope: 'client', status: false }
    });
});

test('session invalidation clears matching client sockets without closing them', async () => {
    const closed = [];
    const sent = [];
    const manager = Object.create(SocketServer.prototype);
    const current = { id: 'current', userId: 'user-key', expires: Date.now() + 10000, apiKey: 'transport-key' };
    const old = { id: 'old', userId: 'user-key', expires: Date.now() + 10000 };
    const anotherUser = { id: 'other-user', userId: 'other', expires: Date.now() + 10000 };
    const clientSockets = new Map([[current.id, current], [old.id, old], [anotherUser.id, anotherUser]]);
    Object.assign(manager, {
        server: { send: async payload => sent.push(payload) },
        authenticate: { execute: async payload => payload },
        users: new Map(),
        organizations: new Map([['org-a', { host: 'app.example.test', clients: new Map([['client-a', clientSockets]]) }]]),
        delete(id) { closed.push(id); clientSockets.delete(id); }
    });
    const invalidated = await manager.session({
        organizationId: 'org-a', clientId: 'client-a', userId: 'user-key',
        session: { scope: 'client', status: false }
    });
    assert.equal(current.userId, null);
    assert.equal(current.expires, null);
    assert.equal(current.apiKey, 'transport-key');
    assert.equal(old.userId, null);
    assert.equal(old.expires, null);
    assert.equal(invalidated.success, true);
    assert.equal(invalidated.invalidated, 2);
    assert.deepEqual(closed, []);
    assert.equal(clientSockets.has('other-user'), true);
    assert.deepEqual(sent[0], {
        execute: 'session', organizationId: 'org-a', clientId: 'client-a', userId: 'user-key',
        session: { scope: 'client', status: false }
    });
});

test('session invalidation by client clears every session on that client only', async () => {
    const manager = Object.create(SocketServer.prototype);
    const clientAUser = { userId: 'user-a', expires: 10, authenticated: true };
    const clientAOtherUser = { userId: 'user-b', expires: 20, authenticated: true };
    const clientBUser = { userId: 'user-a', expires: 30, authenticated: true };
    const clients = new Map([
        ['client-a', new Map([['socket-a1', clientAUser], ['socket-a2', clientAOtherUser]])],
        ['client-b', new Map([['socket-b1', clientBUser]])]
    ]);
    const sent = [];
    manager.server = { send: async payload => sent.push(payload) };
    manager.authenticate = { execute: async payload => payload };
    manager.users = new Map();
    manager.organizations = new Map([['org-a', { host: 'app.example.test', clients }]]);

    const result = await manager.session({
        organizationId: 'org-a', clientId: 'client-a',
        session: { scope: 'client', status: false }
    });
    assert.equal(result.invalidated, 2);
    assert.equal(clientAUser.authenticated, false);
    assert.equal(clientAOtherUser.userId, null);
    assert.equal(clientBUser.userId, 'user-a');
    assert.deepEqual(sent.map(message => message.clientId), ['client-a']);
});

test('session invalidation by user clears that user across clients only', async () => {
    const manager = Object.create(SocketServer.prototype);
    const userAClientA = { userId: 'user-a', expires: 10, authenticated: true };
    const userAClientB = { userId: 'user-a', expires: 20, authenticated: true };
    const userBClientA = { userId: 'user-b', expires: 30, authenticated: true };
    const sent = [];
    manager.server = { send: async payload => sent.push(payload) };
    manager.authenticate = { execute: async payload => payload };
    manager.users = new Map();
    manager.organizations = new Map([['org-a', { host: 'app.example.test', clients: new Map([
        ['client-a', new Map([['socket-a1', userAClientA], ['socket-a2', userBClientA]])],
        ['client-b', new Map([['socket-b1', userAClientB]])]
    ]) }]]);

    const result = await manager.session({
        organizationId: 'org-a', userId: 'user-a',
        session: { scope: 'user', status: false }
    });
    assert.equal(result.invalidated, 2);
    assert.equal(userAClientA.authenticated, false);
    assert.equal(userAClientB.userId, null);
    assert.equal(userBClientA.userId, 'user-b');
    assert.deepEqual(sent.map(message => message.clientId), ['client-a', 'client-b']);
});

test('incoming session execute is authorized before Socket handles it', async () => {
    const order = [];
    const responses = [];
    const manager = Object.create(SocketServer.prototype);
    Object.assign(manager, {
        server: { config: { get: () => 1024 }, usage: { send() {} } },
        authorize: { request: async () => { order.push('authorize'); return true; } },
        organizations: new Map(),
        pendingRequests: new Map(),
        async session(payload) {
            order.push('session');
            assert.equal(payload.clientId, 'client-a');
            assert.equal(payload.userId, 'user-a');
            return { success: true, invalidated: 1 };
        }
    });
    const socket = {
        id: 'socket-a', clientId: 'client-a', organizationId: 'org-a', host: 'app.example.test',
        userId: 'user-a', authenticated: true, expires: Date.now() + 60_000,
        async sendEnvelope(payload) { responses.push(payload); }
    };

    await manager.Message(socket, {
        execute: 'session', uuid: 'session-request', userId: 'forged-user', clientId: 'forged-client',
        session: { scope: 'client', status: false }
    });

    assert.deepEqual(order, ['authorize', 'session']);
    assert.equal(responses[0].response, true);
    assert.equal(responses[0].success, true);
    assert.deepEqual(responses[0].session, { scope: 'client', status: false });
});
