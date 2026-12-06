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

    server.http = {
        80: new EventEmitter(),
        443: Object.assign(new EventEmitter(), { secure: true })
    };
    server.socket = socket;
    server.socket.attach();

    assert.deepEqual(server.http[80].listeners('upgrade'), [socket.upgradeWs]);
    assert.deepEqual(server.http[443].listeners('upgrade'), [socket.upgradeWss]);
    socket.close();

    const defaultSocket = new SocketServer(server);
    assert.deepEqual(server.http[80].listeners('upgrade'), [defaultSocket.upgradeWs]);
    assert.deepEqual(server.http[443].listeners('upgrade'), [defaultSocket.upgradeWss]);
    defaultSocket.close();
});
