import assert from 'node:assert/strict';
import { EventEmitter } from 'node:events';
import { createServer } from 'node:http';
import { once } from 'node:events';
import test from 'node:test';
import { SocketClient } from '../src/client.js';
import { WebSocketServer } from '../src/core/index.js';
import { SocketServer } from '../src/server.js';

function listen(server) {
    return new Promise((resolve, reject) => {
        server.once('error', reject);
        server.listen(0, '127.0.0.1', () => {
            server.off('error', reject);
            resolve(server.address().port);
        });
    });
}

test('native browser-style WebSocket interoperates with the Core upgrade server', { timeout: 5000 }, async t => {
    const server = new WebSocketServer({ port: 0, host: '127.0.0.1' });
    await once(server, 'listening');
    const client = new globalThis.WebSocket(`ws://127.0.0.1:${server.address().port}/native-client`);
    t.after(async () => {
        if (client.readyState < globalThis.WebSocket.CLOSING) {
            const closed = new Promise(resolve => client.addEventListener('close', resolve, { once: true }));
            client.close();
            await closed;
        }
        await new Promise(resolve => server.close(resolve));
    });

    const accepted = once(server, 'connection');
    await new Promise((resolve, reject) => {
        client.addEventListener('open', resolve, { once: true });
        client.addEventListener('error', reject, { once: true });
    });
    const [serverSocket] = await accepted;
    const serverReceived = once(serverSocket, 'message');
    const clientReceived = new Promise((resolve, reject) => {
        client.addEventListener('message', resolve, { once: true });
        client.addEventListener('error', reject, { once: true });
    });
    client.send('native browser message');
    assert.deepEqual(await serverReceived, [Buffer.from('native browser message'), false]);
    serverSocket.send('Core response');
    assert.equal((await clientReceived).data, 'Core response');
    const closed = new Promise(resolve => client.addEventListener('close', resolve, { once: true }));
    client.close(1000, 'done');
    await closed;
});

test('Node server-side client connects through Core to SocketServer and exchanges an application response', { timeout: 5000 }, async t => {
    const http = createServer();
    const port = await listen(http);
    const manager = new EventEmitter();
    Object.assign(manager, {
        id: 'socket-core-test', workerId: 0,
        http: { [port]: http },
        config: { prompt() {}, get() { return undefined; } },
        usage: { send() {} },
        db: { execute: async () => ({}) },
        echo: { execute: async payload => ({ success: true, result: payload.value }) }
    });
    const socketServer = new SocketServer(manager);
    const host = `127.0.0.1:${port}`;
    const organizationId = `core-integration-${Date.now()}`;
    const url = `ws://${host}/${organizationId}`;

    t.after(async () => {
        const socket = SocketClient.get(url);
        if (socket) {
            socket.onclose = null;
            socket.onerror = null;
            const closed = once(socket, 'close');
            socket.terminate();
            await closed;
            SocketClient.delete(url);
        }
        const serverSockets = [...socketServer.sockets.values()];
        const serverClosures = serverSockets.map(socket => once(socket, 'close'));
        for (const socket of serverSockets) socket.terminate();
        await Promise.all(serverClosures);
        socketServer.close();
        if (http.listening) {
            http.close();
            http.closeAllConnections?.();
            http.unref();
        }
    });

    await SocketClient.init();
    const response = await SocketClient.send({
        execute: 'echo.roundtrip', value: 'core owns this connection',
        host, organizationId
    }, { timeoutMs: 3000 });
    assert.equal(response.success, true);
    assert.equal(response.result, 'core owns this connection');
    assert.equal(response.organizationId, organizationId);
});
