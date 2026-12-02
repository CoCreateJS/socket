import { test } from 'node:test';
import assert from 'node:assert/strict';
import { WebSocketServer } from 'ws';
import { SocketClient } from '../../src/client/index.js';
import { encodeSegments, decodeSegments } from '@cocreate/coson';
import { receiveSocketSegment, releaseSocketSegments, sendSocketSegments } from '../../src/transport.js';

const sendEncoded = (socket, value, options) => sendSocketSegments(socket, encodeSegments(value, options));

test('client indexes the same socket by URL and ID and deletes both references', () => {
    const socket = {
        id: 'indexed-socket', url: 'ws://localhost/indexed-test', readyState: 1,
        close() { this.readyState = 3; }
    };
    try {
        SocketClient.set(socket);
        assert.equal(SocketClient.get(socket.id), socket);
        assert.equal(SocketClient.get(socket.url), socket);
        SocketClient.delete(socket.id);
        assert.equal(socket.readyState, 3);
        assert.equal(SocketClient.has(socket.id), false);
        assert.equal(SocketClient.has(socket.url), false);
    } finally {
        SocketClient.delete(socket.url);
    }
});

for (const denied of [false, true]) {
    test(`client waits for the ready frame and ${denied ? 'returns the error envelope' : 'resolves its correlated response'}`, { timeout: 5000 }, async t => {
        await SocketClient.init();
        if (denied) t.mock.method(console, 'error', () => {});
        const server = new WebSocketServer({ port: 0, host: '127.0.0.1' });
        await new Promise(resolve => server.once('listening', resolve));
        const host = `ws://127.0.0.1:${server.address().port}`;
        const organization_id = `client-test-${denied}`;
        const url = `${host}/${organization_id}`;
        t.after(async () => {
            const socket = SocketClient.get(url);
            if (socket) {
                // Teardown must not start a reconnect cycle after the test.
                socket.onclose = null;
                socket.onerror = null;
                socket.terminate();
                SocketClient.delete(url);
            }
            for (const socket of server.clients) socket.terminate();
            await new Promise(resolve => server.close(resolve));
        });
        const requests = [];
        let earlyRequests = 0;
        server.on('connection', socket => {
            let ready = false;
            const timer = setTimeout(() => {
                ready = true;
                sendEncoded(socket, { method: 'connect', connectedKey: `/${organization_id}` }, { operators: false });
            }, 30);
            socket.on('close', () => clearTimeout(timer));
            const receiver = {};
            socket.on('message', (message, isBinary) => {
                if (!ready) earlyRequests++;
                const complete = receiveSocketSegment(receiver, message, isBinary);
                if (!complete) return;
                const request = decodeSegments(complete, { operators: false });
                releaseSocketSegments(receiver, complete);
                requests.push(request);
                sendEncoded(socket, {
                    ...request, broadcastSender: false,
                    ...(denied ? { error: 'read denied' } : { object: [{ _id: 'local-test', file: 'binary[0]', binary: [{ $Uint8Array: new Uint8Array([4, 5, 6]) }] }] })
                }, { operators: false });
            });
        });
        const pending = SocketClient.send({
            method: 'db.object.read', host, organization_id,
            array: 'socket_test', broadcast: false
        });
        const response = await pending;
        if (denied) {
            assert.equal(response.error, 'read denied');
        } else {
            assert.deepEqual(response.object, [{ _id: 'local-test', file: new Uint8Array([4, 5, 6]) }]);
        }
        assert.equal(response.uuid, requests[0].uuid);
        assert.equal(earlyRequests, 0);
        assert.equal(requests.length, 1);
        assert.equal(requests[0].organization_id, organization_id);
        assert.equal(requests[0].clientId, SocketClient.clientId);
        assert.equal(requests[0].frameId, SocketClient.frameId);
        assert.equal(typeof requests[0].uuid, 'string');
        const socket = SocketClient.get(url);
        assert.equal(SocketClient.get(socket.id), socket);
    });
}

test('client holds all app messages, retries one deferred request, then drains on recovery', { timeout: 5000 }, async t => {
    await SocketClient.init();
    const server = new WebSocketServer({ port: 0, host: '127.0.0.1' });
    await new Promise(resolve => server.once('listening', resolve));
    const host = `ws://127.0.0.1:${server.address().port}`;
    const organization_id = 'client-defer-test';
    const url = `${host}/${organization_id}`;
    const requests = [];
    let firstDefers = 0;
    let firstDeferred;
    const firstDeferredPromise = new Promise(resolve => { firstDeferred = resolve; });

    t.after(async () => {
        clearTimeout(SocketClient.deferTimer);
        SocketClient.deferTimer = null;
        SocketClient.deferActive = false;
        SocketClient.deferredMessages.clear();
        SocketClient.deferredBytes = 0;
        const socket = SocketClient.get(url);
        if (socket) {
            socket.onclose = null;
            socket.onerror = null;
            socket.terminate();
            SocketClient.delete(url);
        }
        for (const socket of server.clients) socket.terminate();
        await new Promise(resolve => server.close(resolve));
    });

    server.on('connection', socket => {
        sendEncoded(socket, { method: 'connect', connectedKey: `/${organization_id}` }, { operators: false });
        const receiver = {};
        socket.on('message', async (frame, isBinary) => {
            const complete = receiveSocketSegment(receiver, frame, isBinary);
            if (!complete) return;
            const request = decodeSegments(complete, { operators: false });
            releaseSocketSegments(receiver, complete);
            requests.push(request.method);
            if (request.method === 'first' && firstDefers < 2) {
                firstDefers++;
                await sendEncoded(socket, {
                    method: 'defer', uuid: request.uuid, duration: 100,
                    broadcastSender: false
                }, { operators: false });
                if (firstDefers === 1) firstDeferred();
                return;
            }
            await sendEncoded(socket, { ...request, broadcastSender: false, accepted: true }, { operators: false });
        });
    });

    const first = SocketClient.send({ method: 'first', host, organization_id });
    await firstDeferredPromise;
    for (let attempt = 0; attempt < 100 && !SocketClient.deferActive; attempt++)
        await new Promise(resolve => setTimeout(resolve, 1));
    assert.equal(SocketClient.deferActive, true);

    const second = SocketClient.send({ method: 'second', host, organization_id });
    await new Promise(resolve => setTimeout(resolve, 10));
    assert.deepEqual(requests, ['first'], 'new application messages stay held during the defer window');

    const [firstResponse, secondResponse] = await Promise.all([first, second]);
    assert.equal(firstResponse.accepted, true);
    assert.equal(secondResponse.accepted, true);
    assert.deepEqual(requests, ['first', 'first', 'first', 'second']);
    assert.equal(SocketClient.deferActive, false);
});
