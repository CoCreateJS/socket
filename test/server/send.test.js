import { test } from 'node:test';
import assert from 'node:assert/strict';
import { EventEmitter } from 'node:events';
import { SocketServer } from '../../src/server.js';
import Sockets from '../../src/core/sockets.js';
import { decodeSegments } from '@cocreate/coson';
import { receiveSocketSegment, releaseSocketSegments } from '../../src/core/transport.js';

function fixture() {
    const manager = new EventEmitter();
    Object.setPrototypeOf(manager, SocketServer.prototype);
    const attempts = [];
    const usage = [];
    const clients = new Map();
    manager.awareness = new Map();
    manager.organizations = new Map([['org', { clients }]]);
    manager.sockets = new Map();
    manager.socketViews = new Sockets(manager);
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

test('unaddressed sends respond only to the requesting socket; broadcast is ignored', async () => {
    const f = fixture();
    f.socket('older');
    const origin = f.socket('origin');
    f.socket('other', 'other-client');
    assert.deepEqual(await f.send({ socketId: origin.id, broadcast: true }), ['client']);
    assert.deepEqual(f.attempts, ['origin']);
    assert.equal(f.usage.length, 1);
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
    Object.assign(f.manager, { serverId: 'server-a', workerId: 0 });
    Object.assign(f.manager.server, { id: 'server-a', workerId: 0, clusterId: 'cluster-a' });
    f.socket('fallback');
    const origin = f.socket('origin', 'client', 'callback');
    f.socket('registered', 'other-client');
    f.socket('unrelated', 'unrelated-client');
    f.manager.server.db.execute = async request => request.array === 'awareness'
        ? { success: true, object: [{ serverId: 'server-a', leafId: 'updates', workers: [0] }] }
        : request.array === 'clients'
            ? { success: true, object: [{ clientId: 'other-client', active: true, serverId: 'server-a',
                clusterId: 'cluster-a', workerId: 0 }] }
            : { ...request, success: true };
    assert.deepEqual(await f.send({ execute: 'db.object.update', socketId: origin.id, awareness: ['updates'] }), ['other-client', 'client']);
    assert.deepEqual(f.attempts, ['registered', 'origin', 'fallback']);
});

test('awareness ordering cannot select an older tab before the origin', async () => {
    const f = fixture();
    Object.assign(f.manager, { serverId: 'server-a', workerId: 0 });
    Object.assign(f.manager.server, { id: 'server-a', workerId: 0, clusterId: 'cluster-a' });
    f.socket('older');
    const origin = f.socket('origin');
    f.manager.server.db.execute = async request => request.array === 'awareness'
        ? { success: true, object: [{ serverId: 'server-a', leafId: 'updates', workers: [0] }] }
        : request.array === 'clients'
            ? { success: true, object: [{ clientId: 'client', active: true, serverId: 'server-a',
                clusterId: 'cluster-a', workerId: 0 }] }
            : { ...request, success: true };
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

test('direct client selector delivery also stops after the first success', async () => {
    const f = fixture();
    f.socket('first');
    f.socket('unused');
    assert.deepEqual(await f.send({ client: 'client' }), ['client']);
    assert.deepEqual(f.attempts, ['first']);
});

test('client empty array selects all eligible organization clients and empty string selects one', async () => {
    const f = fixture();
    Object.assign(f.manager, { serverId: 'server-a', workerId: 0 });
    Object.assign(f.manager.server, { id: 'server-a', workerId: 0, clusterId: 'cluster-a' });
    f.socket('one', 'one');
    f.socket('two', 'two');
    f.manager.server.db.execute = async request => request.array === 'clients'
        ? { success: true, object: ['one', 'two'].map(clientId => ({ clientId, active: true,
            serverId: 'server-a', clusterId: 'cluster-a', workerId: 0 })) }
        : { success: true, object: [] };

    assert.deepEqual(await f.send({ client: [] }), ['one', 'two']);
    assert.deepEqual(f.attempts, ['one', 'two']);
    f.attempts.length = 0;
    assert.deepEqual(await f.send({ client: '' }), ['one']);
    assert.deepEqual(f.attempts, ['one']);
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

for (const lookup of ['no matches', 'no awareness']) {
    test(`requester remains a recipient with ${lookup}`, async () => {
        const f = fixture();
        const origin = f.socket('origin');
        const data = { socketId: origin.id, awareness: ['missing'] };
        if (lookup === 'no awareness') {
            f.manager.server.db.execute = async () => ({ success: true, object: [] });
        }
        assert.deepEqual(await f.send(data), ['client']);
        assert.deepEqual(f.attempts, ['origin']);
    });
}

test('socket send is local-only, resolves undefined, and preserves the routing envelope', async () => {
    const f = fixture();
    const socket = f.socket('one');
    Object.assign(f.manager.server, { id: 'node', workerId: 1, clusterId: 'local-cluster' });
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
    const data = { execute: 'db.object.read', organizationId: 'org', client: 'client',
        filter: { query: { _id: { $eq: '$userId' } } } };
    assert.equal(await f.manager.send(data), undefined);
    assert.deepEqual(data.filter.query, { _id: { $eq: '$userId' } });
    assert.deepEqual(f.attempts, ['one']);
});

for (const lookup of ['no organization', 'unregistered broadcast']) {
    test(`requester is not delivered without an indexed organization recipient (${lookup})`, async () => {
        const f = fixture();
        const origin = f.socket('origin');
        if (lookup === 'no organization') f.manager.organizations.clear();
        else f.clients.clear();
        assert.deepEqual(await f.send({ socketId: origin.id }), []);
        assert.deepEqual(f.attempts, []);
    });
}

test('destination resolution sends a remote worker through Socket Client with server hostname and port', async () => {
    const f = fixture();
    Object.assign(f.manager, { serverId: 'origin-server', workerId: 1, client: { send: async data => { f.outbound = data; } } });
    Object.assign(f.manager.server, { id: 'origin-server', workerId: 1, host: 'example.test' });
    f.manager.server.db.execute = async request => request.array === 'clients'
        ? { success: true, object: [{ uuid: 'remote-client', clientId: 'remote-client', active: true,
            serverId: 'remote-server', workerId: 2, workerHttpsPort: 8002, host: 'example.test' }] }
        : { success: true, object: [] };

    assert.deepEqual(await f.send({ client: 'remote-client' }), ['remote-client']);
    assert.equal(f.outbound.host, 'wss://remote-server.example.test:8002');
    assert.equal(f.outbound.server, 'remote-server');
    assert.equal(f.outbound.worker, undefined);
});

test('an existing active peer socket is reused instead of opening a Socket Client connection', async () => {
    const f = fixture();
    Object.assign(f.manager, { serverId: 'origin-server', workerId: 0, client: {
        send: async () => assert.fail('an active peer socket should be reused')
    } });
    Object.assign(f.manager.server, { id: 'origin-server', workerId: 0, clusterId: 'cluster-a', host: 'example.test' });
    const peer = f.socket('peer-socket', 'peer-client');
    peer.clientInfo = { type: 'server', serverId: 'remote-server', workerId: 2 };
    f.manager.server.db.execute = async request => request.array === 'clients'
        ? { success: true, object: [{ clientId: 'remote-client', active: true, type: 'server',
            serverId: 'remote-server', clusterId: 'cluster-a', workerId: 2, workerHttpsPort: 8002 }] }
        : { success: true, object: [] };

    await f.send({ client: 'remote-client' });
    assert.equal(peer.lastMessage.server, 'remote-server');
    assert.equal(peer.lastMessage.worker, undefined);
    assert.equal(peer.lastMessage.client, 'remote-client');
});

test('requests complete over an existing active peer socket', async () => {
    const f = fixture();
    Object.assign(f.manager, { serverId: 'origin-server', workerId: 0, pendingRequests: new Map(), client: {
        send: async () => assert.fail('an active peer socket should be reused')
    } });
    Object.assign(f.manager.server, { id: 'origin-server', workerId: 0, clusterId: 'cluster-a', host: 'example.test' });
    const peer = f.socket('peer-socket', 'peer-client');
    peer.clientInfo = { type: 'server', serverId: 'remote-server', workerId: 2 };
    const write = peer.send;
    peer.send = (payload, callback) => {
        write(payload, callback);
        const request = peer.lastMessage;
        if (request.response !== true) {
            setImmediate(() => f.manager.Message(peer, { ...request, result: 'direct-result', response: true }));
        }
    };
    f.manager.server.db.execute = async request => request.array === 'clients'
        ? { success: true, object: [{ clientId: 'remote-server-peer', active: true, type: 'server',
            serverId: 'remote-server', clusterId: 'cluster-a', workerId: 2, workerHttpsPort: 8002 }] }
        : { success: true, object: [] };

    const response = await f.manager.request({ execute: 'db.object.read', organizationId: 'org',
        server: 'remote-server', worker: 2 }, { timeoutMs: 500 });
    assert.equal(response.result, 'direct-result');
});

test('a peer that is only an entry point forwards without executing the delegated operation', async () => {
    const f = fixture();
    f.manager.server.clusterId = 'cluster-a';
    f.manager.serverId = 'server-a';
    const peer = f.socket('peer-socket', 'peer-client');
    peer.clientInfo = { type: 'server', serverId: 'origin-server', workerId: 0 };
    const forwarded = [];
    f.manager.send = async data => { forwarded.push(data); };
    let executions = 0;
    f.manager.server.db.execute = async () => { executions++; return { success: true }; };

    await f.manager.Message(peer, { execute: 'db.object.update', organizationId: 'org',
        cluster: 'cluster-a', server: 'target-server', worker: 2, object: { uuid: 'record' } });

    assert.equal(executions, 0);
    assert.equal(forwarded.length, 1);
    assert.equal(forwarded[0].server, 'target-server');
    assert.equal(forwarded[0].worker, 2);
    assert.ok(peer.lastMessage.response);
});

test('DB awareness routes the update to workers registered for the referenced leaves', async () => {
    const f = fixture();
    Object.assign(f.manager, { serverId: 'origin-server', workerId: 1, client: { send: async data => { f.outbound = data; } } });
    Object.assign(f.manager.server, { id: 'origin-server', workerId: 1, host: 'example.test' });
    f.manager.server.db.execute = async request => {
        if (request.array === 'awareness') return { success: true, object: [
            { serverId: 'remote-server', leafId: 'leaf-a', workers: [2] }
        ] };
        if (request.array === 'clients') return { success: true, object: [
            { uuid: 'remote-client', clientId: 'remote-client', active: true,
                serverId: 'remote-server', workerId: 2, workerHttpsPort: 8002, host: 'example.test' }
        ] };
        return { success: true, object: [] };
    };

    assert.deepEqual(await f.send({ execute: 'db.object.update', awareness: ['leaf-a'] }), ['remote-client']);
    assert.equal(f.outbound.host, 'wss://remote-server.example.test:8002');
});

test('worker zero is an explicit destination and empty selectors narrow hierarchically', async () => {
    const f = fixture();
    Object.assign(f.manager, { serverId: 's1', workerId: 1 });
    Object.assign(f.manager.server, { id: 's1', workerId: 1, clusterId: 'c1', host: 'example.test' });
    const rows = [
        { clientId: 's1w0', type: 'server', active: true, serverId: 's1', clusterId: 'c1', workerId: 0, workerHttpsPort: 8000 },
        { clientId: 's1w1', type: 'server', active: true, serverId: 's1', clusterId: 'c1', workerId: 1, workerHttpsPort: 8001 },
        { clientId: 's2w0', type: 'server', active: true, serverId: 's2', clusterId: 'c1', workerId: 0, workerHttpsPort: 8000 },
        { clientId: 's2w1', type: 'server', active: true, serverId: 's2', clusterId: 'c1', workerId: 1, workerHttpsPort: 8001 },
        { clientId: 's3w0', type: 'server', active: true, serverId: 's3', clusterId: 'c2', workerId: 0, workerHttpsPort: 8000 },
        { clientId: 's3w1', type: 'server', active: true, serverId: 's3', clusterId: 'c2', workerId: 1, workerHttpsPort: 8001 }
    ];
    f.manager.server.db.execute = async () => ({ success: true, object: rows });

    const zero = await f.manager.resolveDestinations({ organizationId: 'org', server: 's1', worker: 0 });
    assert.deepEqual(zero.map(({ serverId, workerId }) => [serverId, workerId]), [['s1', '0']]);

    const onePerServer = await f.manager.resolveDestinations({ organizationId: 'org', cluster: [], server: [], worker: '' });
    assert.deepEqual(onePerServer.map(({ clusterId, serverId, workerId }) => [clusterId, serverId, workerId]), [
        ['c1', 's1', '1'], ['c1', 's2', '0'], ['c2', 's3', '0']
    ]);

    const allWorkers = await f.manager.resolveDestinations({ organizationId: 'org', server: 's1', worker: [] });
    assert.deepEqual(allWorkers.map(({ workerId }) => workerId), ['0', '1']);
});

test('external cluster routes use one entry point and keep downstream selectors', async () => {
    const f = fixture();
    Object.assign(f.manager, { serverId: 's1', workerId: 0, client: { send: async data => { f.outbound = data; } } });
    Object.assign(f.manager.server, { id: 's1', workerId: 0, clusterId: 'c1', host: 'example.test' });
    const rows = [
        { clientId: 'remote0', type: 'server', active: true, serverId: 's2', clusterId: 'c2', workerId: 0, workerHttpsPort: 8000 },
        { clientId: 'remote1', type: 'server', active: true, serverId: 's3', clusterId: 'c2', workerId: 1, workerHttpsPort: 8001 }
    ];
    f.manager.server.db.execute = async () => ({ success: true, object: rows });
    await f.manager.send({ execute: 'db.object.read', organizationId: 'org', cluster: [], server: [], worker: '' });
    assert.equal(f.outbound.cluster, 'c2');
    assert.deepEqual(f.outbound.server, []);
    assert.equal(f.outbound.worker, '');
    assert.match(f.outbound.host, /^wss:\/\/s2\.example\.test:8000$/);
});

test('same-cluster server delegation uses one entry point and preserves worker selection', async () => {
    const f = fixture();
    let connections = 0;
    Object.assign(f.manager, { serverId: 's1', workerId: 0, client: { send: async data => {
        connections++;
        f.outbound = data;
    } } });
    Object.assign(f.manager.server, { id: 's1', workerId: 0, clusterId: 'c1', host: 'example.test' });
    f.manager.server.db.execute = async request => request.array === 'clients'
        ? { success: true, object: [0, 1].map(workerId => ({ clientId: `s2w${workerId}`, type: 'server',
            active: true, serverId: 's2', clusterId: 'c1', workerId, workerHttpsPort: 8000 + workerId })) }
        : { success: true, object: [] };

    await f.manager.send({ execute: 'db.object.read', organizationId: 'org', server: 's2', worker: [] });
    assert.equal(connections, 1);
    assert.equal(f.outbound.cluster, 'c1');
    assert.equal(f.outbound.server, 's2');
    assert.deepEqual(f.outbound.worker, []);
});

test('a resolved route is not selected again during circular propagation', async () => {
    const f = fixture();
    Object.assign(f.manager, { serverId: 's1', workerId: 0 });
    Object.assign(f.manager.server, { id: 's1', workerId: 0, clusterId: 'c1' });
    f.manager.server.db.execute = async request => request.array === 'clients'
        ? { success: true, object: [{ clientId: 's2w0', type: 'server', active: true,
            serverId: 's2', clusterId: 'c1', workerId: 0 }] }
        : { success: true, object: [] };

    const destinations = await f.manager.resolveDestinations({ organizationId: 'org', server: 's2',
        _socketRoute: ['c1:s2:0'] });
    assert.deepEqual(destinations, []);
});

test('same-server destinations use localhost and active local sockets are delivered directly', async () => {
    const f = fixture();
    Object.assign(f.manager, { serverId: 'origin-server', workerId: 1, client: { send: async data => { f.outbound = data; } } });
    Object.assign(f.manager.server, { id: 'origin-server', workerId: 1, host: 'example.test' });
    f.socket('local-peer-socket', 'local-peer');
    f.manager.server.db.execute = async request => request.array === 'clients'
        ? { success: true, object: [
            { uuid: 'local-peer', clientId: 'local-peer', active: true, serverId: 'origin-server', workerId: 1, workerHttpsPort: 8001 },
            { uuid: 'other-worker', clientId: 'other-worker', active: true, serverId: 'origin-server', workerId: 2, workerHttpsPort: 8002 }
        ] }
        : { success: true, object: [] };

    await f.manager.send({ execute: 'db.object.read', organizationId: 'org', client: ['local-peer', 'other-worker'] });
    assert.deepEqual(f.attempts, ['local-peer-socket']);
    assert.equal(f.outbound.host, 'wss://localhost:8002');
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

test('remote Socket Client responses complete the original Socket Server request', async () => {
    const f = fixture();
    Object.assign(f.manager, { serverId: 'origin-server', workerId: 1, pendingRequests: new Map(), client: {
        send: async data => ({ ...data, result: 'remote-result', response: true })
    } });
    Object.assign(f.manager.server, { id: 'origin-server', workerId: 1, host: 'example.test' });
    f.manager.server.db.execute = async request => request.array === 'clients'
        ? { success: true, object: [{ uuid: 'remote-client', clientId: 'remote-client', active: true,
            serverId: 'remote-server', workerId: 2, workerHttpsPort: 8002, host: 'example.test' }] }
        : { success: true, object: [] };

    const response = await f.manager.request({ execute: 'db.object.read', organizationId: 'org',
        client: 'remote-client', uuid: 'request-uuid' }, { timeoutMs: 500 });
    assert.equal(response.result, 'remote-result');
    assert.equal(response.uuid, 'request-uuid');
});

test('server-peer response is delivered locally and acknowledged without redistributing', async () => {
    const f = fixture();
    let outbound = 0;
    f.manager.client = { send: async () => { outbound++; } };
    const peer = f.socket('peer-socket', 'peer-server');
    peer.clientInfo = { type: 'server', serverId: 'peer-server-id', workerId: 2 };
    const target = f.socket('target-socket', 'target-client');

    await f.manager.Message(peer, { execute: 'db.object.update', uuid: 'peer-response', response: true,
        organizationId: 'org', client: target.clientId, clientId: 'peer-server', object: { uuid: 'record' } });

    assert.equal(target.lastMessage.uuid, 'peer-response');
    assert.equal(peer.lastMessage.uuid, 'peer-response');
    assert.equal(peer.lastMessage.response, true);
    assert.equal(outbound, 0);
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
        request: async data => { checked.push(data.execute); return true; }
    };
    f.manager.server.db.execute = async (request, options) => {
        requests.push(request);
        if (request.array) {
            assert.deepEqual(options, { send: false });
            return { ...request, success: true, object: [] };
        }
        assert.deepEqual(options, { send: false, socket });
        return { ...request, success: true, awareness: ['record'], object: [{ uuid: 'record' }] };
    };

    await f.manager.Message(socket, {
        execute: 'db.object.read', uuid: 'request-id', object: { uuid: 'record' }
    });
    assert.equal(requests.filter(request => !['awareness', 'clients'].includes(request.array)).length, 1);
    assert.equal(requests[0].execute, 'db.object.read');
    assert.deepEqual(checked, ['db.object.read']);
    assert.equal(socket.lastMessage.execute, 'db.object.read');
    assert.equal(socket.lastMessage.uuid, 'request-id');
    assert.equal(socket.lastMessage.object[0].uuid, 'record');

    await f.manager.Message(socket, { execute: 'db.object.read', array: 'records', uuid: 'next-request-id' });
    assert.equal(requests.filter(request => !['awareness', 'clients'].includes(request.array)).length, 2);
    assert.ok(requests.some(request => request.array === 'records'));
    assert.equal(socket.lastMessage.uuid, 'next-request-id');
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
    await f.manager.Message(socket, {
        execute: 'db.object.read', array: 'files'
    });
    assert.equal(received.organizationId, 'org');
    assert.equal(received.database, undefined);
    assert.deepEqual(checked, [{ organizationId: 'org', database: undefined }]);
});
