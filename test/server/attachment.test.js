import assert from 'node:assert/strict';
import { EventEmitter } from 'node:events';
import test from 'node:test';
import { SocketServer } from '../../src/server/index.js';

test('SocketServer attaches upgrades only after the consumer assigns its application servers', () => {
    const server = Object.assign(new EventEmitter(), {
        id: 'server', workerId: 1,
        config: { prompt() {} }
    });
    const socket = new SocketServer(server, undefined, { deferAttach: true });

    assert.equal(server.http, undefined);
    assert.equal(server.https, undefined);

    server.http = new EventEmitter();
    server.https = new EventEmitter();
    server.socket = socket;
    server.socket.attach();

    assert.deepEqual(server.http.listeners('upgrade'), [socket.upgradeWs]);
    assert.deepEqual(server.https.listeners('upgrade'), [socket.upgradeWss]);
    socket.close();
    server.http.off('upgrade', socket.upgradeWs);
    server.https.off('upgrade', socket.upgradeWss);

    const defaultSocket = new SocketServer(server);
    assert.deepEqual(server.http.listeners('upgrade'), [defaultSocket.upgradeWs]);
    assert.deepEqual(server.https.listeners('upgrade'), [defaultSocket.upgradeWss]);
    defaultSocket.close();
});
