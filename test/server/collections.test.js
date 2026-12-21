import { test } from 'node:test';
import assert from 'node:assert/strict';
import { EventEmitter } from 'node:events';
import { SocketServer } from '../../src/server.js';
import Sockets from '../../src/core/sockets.js';

function fixture(t) {
    t.mock.timers.enable({ apis: ['setTimeout'] });
    const manager = new EventEmitter();
    Object.setPrototypeOf(manager, SocketServer.prototype);
    Object.assign(manager, {
        server: { config: { get: () => undefined }, usage: { send() {} }, emit() {} }, workerId: 1,
        organizations: new Map(), organizationBalances: new Map(), awareness: new Map(),
        clients: new Map(), sockets: new Map(), users: new Map()
    });
    const sockets = new Sockets(manager);
    function socket(id, clientId = 'client', organizationId = 'org') {
        const socket = new EventEmitter();
        Object.assign(socket, {
            id, clientId, organizationId, readyState: 1,
            send() {}, close(code) { this.closeCode = code; this.emit('close'); },
            terminate() { this.emit('close'); }
        });
        return socket;
    }
    return { manager, sockets, socket };
}

test('socket collection shares indexes, protects identity, and preserves metadata references', t => {
    const f = fixture(t);
    const socket = f.socket('one');
    assert.equal(f.sockets.add(socket), socket);
    assert.equal(f.sockets.add(socket), socket);
    assert.equal(f.sockets.size, 1);
    f.sockets.set('one', { label: 'first', id: 'wrong', clientId: 'wrong', userId: 'wrong', close: null });
    f.sockets.set('one', { label: 'second' });
    assert.equal(socket.label, 'second');
    assert.equal(socket.id, 'one');
    assert.equal(socket.clientId, 'client');
    assert.equal(socket.userId, undefined);
    assert.equal(typeof socket.close, 'function');
    assert.equal(f.manager.sockets.get('one'), socket);
    assert.deepEqual([...f.sockets], [['one', socket]]);
    assert.equal(f.sockets.clients.get('client').get('one'), socket);
    assert.equal(f.sockets.organizations.get('org').clients.get('client').get('one'), socket);
    assert.throws(() => f.sockets.add(f.socket('one')), /already exists/);
    assert.equal(f.sockets.size, 1);
});

test('nested client deletion preserves sockets belonging to another organization', t => {
    const f = fixture(t);
    const first = f.socket('one');
    const other = f.socket('two', 'client', 'other');
    f.sockets.clients.add(first);
    const org = f.sockets.organizations.add(other);
    assert.equal(org, f.sockets.organizations.get('other'));
    const clients = f.sockets.organizations.get('org').clients;
    assert.throws(() => clients.add(f.socket('wrong', 'client', 'other')), /does not belong/);
    clients.delete('client');
    assert.equal(first.closeCode, 1000);
    assert.equal(f.sockets.get('one'), undefined);
    assert.equal(f.sockets.get('two'), other);
    assert.equal(f.sockets.clients.get('client').size, 1);
    t.mock.timers.tick(60000);
    assert.equal(f.sockets.organizations.has('org'), false);
    assert.equal(f.sockets.organizations.has('other'), true);
});

test('organization deletion closes all its sockets and emits one disconnect', async t => {
    const f = fixture(t);
    const events = [];
    const listener = id => events.push(id);
    process.on('orgDisconnected', listener);
    t.after(() => process.off('orgDisconnected', listener));
    f.sockets.add(f.socket('one'));
    f.sockets.add(f.socket('two', 'other-client'));
    f.sockets.organizations.delete('org');
    assert.equal(f.sockets.size, 0);
    assert.equal(f.sockets.clients.size, 0);
    assert.equal(f.sockets.organizations.size, 0);
    f.sockets.organizations.delete('org');
    t.mock.timers.tick(60000);
    await new Promise(resolve => setImmediate(resolve));
    assert.deepEqual(events, ['org']);
});

test('natural close and reconnect retain one presence transition through the grace period', t => {
    const f = fixture(t);
    const events = [];
    const listener = id => events.push(id);
    process.on('orgConnected', listener);
    t.after(() => process.off('orgConnected', listener));
    const first = f.socket('one');
    f.sockets.add(first);
    first.emit('close');
    assert.equal(f.sockets.size, 0);
    f.sockets.add(f.socket('two'));
    t.mock.timers.tick(60000);
    assert.deepEqual(events, ['org']);
    assert.equal(f.sockets.organizations.size, 1);
    assert.equal(f.sockets.organizations.get('org').clients.get('client').size, 1);
});

test('organization teardown waits for awaited client disconnect cleanup', async t => {
    const f = fixture(t);
    const finishCleanup = [];
    const events = [];
    f.manager.server = {
        emit(event, payload) {
            if (event === 'clientDisconnected') {
                assert.equal(payload.await, true);
                events.push(`client:${payload.clientId}`);
                return new Promise(resolve => { finishCleanup.push(resolve); });
            }
            return true;
        }
    };
    const a1 = f.socket('a1', 'client-a');
    const a2 = f.socket('a2', 'client-a');
    const b1 = f.socket('b1', 'client-b');
    f.manager.organizations.set('org', {
        clients: new Map([
            ['client-a', new Map([['a1', a1], ['a2', a2]])],
            ['client-b', new Map([['b1', b1]])]
        ])
    });
    f.manager.clients = new Map();
    f.manager.sockets = new Map();
    f.manager.saveClientPresence = () => Promise.resolve();
    f.manager.emitOrganizationDisconnected = id => events.push(`organization:${id}`);

    f.manager.destroyOrganizations('org');
    assert.deepEqual(events, ['client:client-a', 'client:client-b']);

    for (const finish of finishCleanup) finish();
    await Promise.resolve();
    await Promise.resolve();
    assert.deepEqual(events, ['client:client-a', 'client:client-b', 'organization:org']);
});

test('failed client awareness cleanup is reported and blocks organization teardown', async t => {
    const f = fixture(t);
    const error = new Error('awareness cleanup failed');
    let teardown = false;
    const report = t.mock.method(console, 'error', () => {});
    f.manager.server = {
        emit(event) { return event === 'clientDisconnected' ? Promise.reject(error) : true; }
    };
    const socket = f.socket('one');
    f.manager.organizations.set('org', { clients: new Map([['client', new Map([['one', socket]])]]) });
    f.manager.clients = new Map();
    f.manager.sockets = new Map();
    f.manager.saveClientPresence = () => Promise.resolve();
    f.manager.emitOrganizationDisconnected = () => { teardown = true; };

    f.manager.destroyOrganizations('org');
    await new Promise(resolve => setImmediate(resolve));
    assert.equal(teardown, false);
    assert.equal(report.mock.calls.length, 1);
    assert.match(report.mock.calls[0].arguments[1].message, /awareness cleanup failed/);
});
