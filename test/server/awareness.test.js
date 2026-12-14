import assert from 'node:assert/strict';
import { EventEmitter } from 'node:events';
import { mkdtemp, rm } from 'node:fs/promises';
import { join } from 'node:path';
import { tmpdir } from 'node:os';
import test from 'node:test';
import { createRuntime } from '../../../db/test-support/runtime.mjs';
import { SocketServer } from '../../src/server.js';
import { decodeSegments } from '@cocreate/coson';
import { getAwareness } from '@cocreate/utils/awareness';
import { receiveSocketSegment, releaseSocketSegments } from '../../src/core/transport.js';

const organizationId = '000000000000000000000001';
const scope = { organizationId, storage: 'production', database: 'app', array: 'items' };
async function fixture(t) {
    const previous = new Map(['socket.destroyAll', 'socket.destroyOrgs', 'organization.balance'].map(event => [event, process.listeners(event)]));
    const directory = await mkdtemp(join(tmpdir(), 'socket-awareness-'));
    const server = Object.assign(new EventEmitter(), { id: 'node', workerId: 1, isPrimary: true, workers: new Map(),
        cluster: Object.assign(new EventEmitter(), { send() {} }), usage: { send() {} },
        config: { prompt: async () => ({}), get: () => undefined } });
    server.workers.awareness = new Map();
    const requests = [];
    server.send = async payload => payload;
    const db = await createRuntime(server, { config: { persistencePath: directory } });
    const socket = new SocketServer(server);
    server.socket = socket;
    const messages = new Map();
    const clients = new Map();
    socket.organizations.set(organizationId, { clients });
    function client(id) {
        const connection = { id: `${id}-socket`, clientId: id, organizationId, host: 'localhost', readyState: 1,
            send(payload, callback) {
                const complete = receiveSocketSegment(connection, payload, typeof payload !== 'string');
                if (complete) {
                    messages.get(id).push(decodeSegments(complete, { operators: false }));
                    releaseSocketSegments(connection, complete);
                }
                callback?.();
            } };
        messages.set(id, []);
        clients.set(id, new Map([[connection.id, connection]]));
        socket.sockets.set(connection.id, connection);
        return connection;
    }
    server.db = { execute: async request => {
        assert.equal(request.subscription, undefined);
        requests.push(request);
        const result = await db.execute({ ...request, ...scope });
        await socket.send({ ...result, log: false, socketId: request.socketId, clientId: request.clientId,
            serverId: server.id, workerId: server.workerId });
    } };
    t.after(async () => {
        socket.close();
        await db.persistence?.close();
        await db.trees.close();
        for (const [event, listeners] of previous)
            for (const listener of process.listeners(event)) if (!listeners.includes(listener)) process.removeListener(event, listener);
        await rm(directory, { recursive: true, force: true });
    });
    return { server, db, socket, client, messages, requests, clear() { for (const values of messages.values()) values.length = 0; } };
}

test('CRUD awareness references index clients and route matching changes', async t => {
    const f = await fixture(t);
    await f.db.execute({ organizationId, storage: 'production', database: 'app', execute: 'db.array.create', array: { name: 'items' } });
    const created = await f.db.execute({ ...scope, execute: 'db.object.create', object: [{ value: 1 }, { value: 2 }] });
    const [first, second] = created.object;
    const a = f.client('a'), b = f.client('b'), c = f.client('c');
    f.client('unused');
    await f.socket.Message(a, { execute: 'db.object.read', object: { uuid: first.uuid } });
    const reference = f.messages.get('a')[0].awareness[0];
    assert.deepEqual([...getAwareness(f.socket.awareness, organizationId, [reference])], ['a']);
    await f.socket.Message(b, { execute: 'db.object.read', object: { uuid: first.uuid } });
    await f.socket.Message(c, { execute: 'db.object.read', object: { uuid: second.uuid } });
    assert.deepEqual([...getAwareness(f.socket.awareness, organizationId, [reference])], ['a', 'b']);
    assert.equal(f.messages.get('a').length, 1, 'another read returns only to its requester');
    f.clear();
    await f.socket.Message(a, { execute: 'db.object.update', object: { uuid: first.uuid, $inc: { value: 2 } } });
    assert.equal(f.messages.get('a').length, 1);
    assert.equal(f.messages.get('b').length, 1);
    assert.equal(f.messages.get('c').length, 1, 'reading a sibling registers the shared parent branch');
    assert.equal(f.messages.get('unused').length, 0);
    assert.equal(f.messages.get('b')[0].execute, 'db.object.update');
    assert.equal(f.messages.get('b')[0].object[0].value, 3);
});

test('empty filtered reads do not register unseen object awareness references', async t => {
    const f = await fixture(t);
    await f.db.execute({ organizationId, storage: 'production', database: 'app', execute: 'db.array.create', array: { name: 'items' } });
    const a = f.client('a'), b = f.client('b'), c = f.client('c');
    await f.socket.Message(b, { execute: 'db.object.read', filter: { query: { value: 5 } } });
    await f.socket.Message(c, { execute: 'db.object.read', filter: { query: { value: 5 } } });
    assert.equal(f.socket.awareness.get(organizationId)?.size ?? 0, 0);
    b.userId = 'allowed'; c.userId = 'denied';
    f.socket.authorize = { request: async data => data.userId !== 'denied' };
    f.clear();
    await f.socket.Message(a, { execute: 'db.object.create', object: { value: 5 } });
    assert.equal(f.messages.get('a').length, 1);
    assert.equal(f.messages.get('b').length, 0);
    assert.equal(f.messages.get('c').length, 0);
});

test('clients cannot forge awareness references or choose a worker', async t => {
    const f = await fixture(t);
    await f.db.execute({ organizationId, storage: 'production', database: 'app', execute: 'db.array.create', array: { name: 'items' } });
    const a = f.client('a');
    await f.socket.Message(a, { execute: 'db.object.create', array: 'items', worker: 99, workerId: 99,
        awareness: ['forged-reference'], object: { value: 1 } });
    assert.equal(f.requests[0].worker, undefined);
    assert.equal(f.requests[0].workerId, undefined);
    assert.equal(f.requests[0].awareness, undefined);
    assert.equal(getAwareness(f.socket.awareness, organizationId, ['forged-reference']).size, 0);
    assert.equal(f.messages.get('a')[0].success, true);
});

test('Socket stores awareness without legacy subscription methods', async t => {
    const f = await fixture(t);
    assert.ok(f.socket.awareness instanceof Map);
    for (const method of ['subscribe', 'unsubscribe', 'removeSubscriptions', 'getSubscribers']) {
        assert.equal(method in f.socket, false);
    }
});
