import { test } from 'node:test';
import assert from 'node:assert/strict';
import { WebSocketServer } from '../../src/core/index.js';
import { SocketClient } from '../../src/client.js';
import { encodeSegments, decodeSegments } from '@cocreate/coson';
import { receiveSocketSegment, releaseSocketSegments, sendSocketSegments } from '../../src/core/transport.js';

const sendEncoded = (socket, value, options) => sendSocketSegments(socket, encodeSegments(value, options));
const requestStateKey = (url, uuid) => JSON.stringify([url, uuid]);
const waitFor = async (predicate, timeout = 1000) => {
    const start = Date.now();
    while (!predicate()) {
        if (Date.now() - start > timeout) throw new Error('condition timed out');
        await new Promise(resolve => setTimeout(resolve, 2));
    }
};

async function createDestination(t, organizationId, name, responseDelay = 0) {
    const server = new WebSocketServer({ port: 0, host: '127.0.0.1' });
    await new Promise(resolve => server.once('listening', resolve));
    const host = `ws://127.0.0.1:${server.address().port}`;
    const requests = [];
    server.on('connection', socket => {
        const receiver = {};
        sendEncoded(socket, { execute: 'connect', connectedKey: `/${organizationId}` }, { operators: false });
        socket.on('message', async (frame, isBinary) => {
            const complete = receiveSocketSegment(receiver, frame, isBinary);
            if (!complete) return;
            const request = decodeSegments(complete, { operators: false });
            releaseSocketSegments(receiver, complete);
            requests.push(request);
            await new Promise(resolve => setTimeout(resolve, responseDelay));
            await sendEncoded(socket, {
                ...request, destination: name, response: true, broadcastSender: false
            }, { operators: false });
        });
    });
    t.after(async () => {
        const url = `${host}/${organizationId}`;
        const clientSocket = SocketClient.get(url);
        if (clientSocket) {
            clientSocket.onclose = null;
            clientSocket.onerror = null;
            clientSocket.terminate();
            SocketClient.delete(url);
        }
        for (const socket of server.clients) socket.terminate();
        await new Promise(resolve => server.close(resolve));
    });
    return { host, name, requests, url: `${host}/${organizationId}` };
}

function assertRequestStateCleared(url, uuid) {
    const key = requestStateKey(url, uuid);
    assert.equal(SocketClient.pendingRequests.has(key), false);
    assert.equal(SocketClient.pendingMessages.has(key), false);
    assert.equal(SocketClient.messageQueue.has(key), false);
    assert.equal(SocketClient.deferredMessages.has(key), false);
}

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
        const organizationId = `client-test-${denied}`;
        const url = `${host}/${organizationId}`;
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
                sendEncoded(socket, { execute: 'connect', connectedKey: `/${organizationId}` }, { operators: false });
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
                    ...(denied ? { error: 'read denied' } : { object: [{ _id: 'local-test', file: new Uint8Array([4, 5, 6]) }] })
                }, { operators: true });
            });
        });
        const pending = SocketClient.send({
            execute: 'db.object.read', host, organizationId,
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
        assert.equal(requests[0].organizationId, organizationId);
        assert.equal(requests[0].clientId, SocketClient.clientId);
        assert.equal(requests[0].frameId, SocketClient.frameId);
        assert.equal(typeof requests[0].uuid, 'string');
        const socket = SocketClient.get(url);
        assert.equal(SocketClient.get(socket.id), socket);
    });
}

test('same UUID requests remain independent across destinations and duplicate same-destination requests are rejected', { timeout: 5000 }, async t => {
    await SocketClient.init();
    const previousClientInfo = SocketClient.clientInfo;
    const previousFlags = [SocketClient.serverOrganization, SocketClient.serverStorage, SocketClient.organizationBalance];
    SocketClient.clientInfo = { type: 'browser' };
    SocketClient.serverOrganization = SocketClient.serverStorage = SocketClient.organizationBalance = true;
    t.after(() => {
        SocketClient.clientInfo = previousClientInfo;
        [SocketClient.serverOrganization, SocketClient.serverStorage, SocketClient.organizationBalance] = previousFlags;
    });

    const organizationId = `socket-scoped-${Date.now()}`;
    const slow = await createDestination(t, organizationId, 'slow', 70);
    const fast = await createDestination(t, organizationId, 'fast', 10);
    const uuid = `shared-${Date.now()}`;
    const publicResponses = [];
    const listener = message => publicResponses.push(message.destination);
    SocketClient.on(uuid, listener);
    t.after(() => SocketClient.off(uuid, listener));

    const slowPending = SocketClient.send({
        execute: 'echo.request', host: slow.host, organizationId, balancer: 'mesh', uuid
    }, { timeoutMs: 1000 });
    await waitFor(() => slow.requests.length === 1);
    await assert.rejects(SocketClient.send({
        execute: 'echo.request', host: slow.host, organizationId, balancer: 'mesh', uuid
    }, { timeoutMs: 1000 }), /already pending/);

    const fastPending = SocketClient.send({
        execute: 'echo.request', host: fast.host, organizationId, balancer: 'mesh', uuid
    }, { timeoutMs: 1000 });
    const [slowResponse, fastResponse] = await Promise.all([slowPending, fastPending]);
    await waitFor(() => publicResponses.length === 2);

    assert.equal(slowResponse.uuid, uuid);
    assert.equal(fastResponse.uuid, uuid);
    assert.equal(slowResponse.destination, 'slow');
    assert.equal(fastResponse.destination, 'fast');
    assert.deepEqual(publicResponses, ['fast', 'slow']);
    assert.equal(slow.requests.length, 1);
    assert.equal(fast.requests.length, 1);
    assert.equal(slow.requests[0].uuid, uuid);
    assert.equal(fast.requests[0].uuid, uuid);
    assertRequestStateCleared(slow.url, uuid);
    assertRequestStateCleared(fast.url, uuid);
});

test('multi-destination send resolves on first response, clears all state, and ignores late responses', { timeout: 5000 }, async t => {
    await SocketClient.init();
    const previousClientInfo = SocketClient.clientInfo;
    const previousFlags = [SocketClient.serverOrganization, SocketClient.serverStorage, SocketClient.organizationBalance];
    SocketClient.clientInfo = { type: 'browser' };
    SocketClient.serverOrganization = SocketClient.serverStorage = SocketClient.organizationBalance = true;
    t.after(() => {
        SocketClient.clientInfo = previousClientInfo;
        [SocketClient.serverOrganization, SocketClient.serverStorage, SocketClient.organizationBalance] = previousFlags;
    });

    const organizationId = `socket-fanout-${Date.now()}`;
    const first = await createDestination(t, organizationId, 'first', 10);
    const late = await createDestination(t, organizationId, 'late', 100);
    const uuid = `fanout-${Date.now()}`;
    const publicResponses = [];
    const listener = message => publicResponses.push(message.destination);
    SocketClient.on(uuid, listener);
    t.after(() => SocketClient.off(uuid, listener));

    const response = await SocketClient.send({
        execute: 'echo.fanout',
        host: `${first.host},${late.host}`,
        organizationId,
        balancer: 'mesh',
        uuid
    }, { timeoutMs: 1000 });

    assert.equal(response.uuid, uuid);
    assert.equal(response.destination, 'first');
    assert.equal(first.requests.length, 1);
    assert.equal(late.requests.length, 1);
    assertRequestStateCleared(first.url, uuid);
    assertRequestStateCleared(late.url, uuid);

    await new Promise(resolve => setTimeout(resolve, 130));
    assert.deepEqual(publicResponses, ['first']);
    assertRequestStateCleared(first.url, uuid);
    assertRequestStateCleared(late.url, uuid);
});

test('client holds all app messages, retries one deferred request, then drains on recovery', { timeout: 5000 }, async t => {
    await SocketClient.init();
    const server = new WebSocketServer({ port: 0, host: '127.0.0.1' });
    await new Promise(resolve => server.once('listening', resolve));
    const host = `ws://127.0.0.1:${server.address().port}`;
    const organizationId = 'client-defer-test';
    const url = `${host}/${organizationId}`;
    const requests = [];
    const receivedFiles = [];
    const deferredBytes = Uint8Array.from({ length: 100_000 }, (_, index) => index & 255);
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
        sendEncoded(socket, { execute: 'connect', connectedKey: `/${organizationId}` }, { operators: false });
        const receiver = {};
        socket.on('message', async (frame, isBinary) => {
            const complete = receiveSocketSegment(receiver, frame, isBinary);
            if (!complete) return;
            const request = decodeSegments(complete, { operators: true });
            releaseSocketSegments(receiver, complete);
            requests.push(request.execute);
            if (request.file) receivedFiles.push(request.file);
            if (request.execute === 'first' && firstDefers < 2) {
                firstDefers++;
                await sendEncoded(socket, {
                    execute: 'defer', uuid: request.uuid, duration: 100,
                    broadcastSender: false
                }, { operators: false });
                if (firstDefers === 1) firstDeferred();
                return;
            }
            await sendEncoded(socket, { ...request, broadcastSender: false, accepted: true }, { operators: false });
        });
    });

    const first = SocketClient.send({ execute: 'first', host, organizationId, file: new Blob([deferredBytes]) });
    await firstDeferredPromise;
    for (let attempt = 0; attempt < 100 && !SocketClient.deferActive; attempt++)
        await new Promise(resolve => setTimeout(resolve, 1));
    assert.equal(SocketClient.deferActive, true);

    const second = SocketClient.send({ execute: 'second', host, organizationId });
    await new Promise(resolve => setTimeout(resolve, 10));
    assert.deepEqual(requests, ['first'], 'new application messages stay held during the defer window');

    const [firstResponse, secondResponse] = await Promise.all([first, second]);
    assert.equal(firstResponse.accepted, true);
    assert.equal(secondResponse.accepted, true);
    assert.deepEqual(requests, ['first', 'first', 'first', 'second']);
    assert.equal(receivedFiles.length, 3);
    for (const file of receivedFiles) assert.deepEqual(file, deferredBytes);
    assert.equal(SocketClient.deferActive, false);
});

test('client-to-server and server-to-client Socket messages carry bounded Blob sections', { timeout: 10000 }, async t => {
    await SocketClient.init();
    const organizationId = `client-blob-${Date.now()}`;
    const server = new WebSocketServer({ port: 0, host: '127.0.0.1' });
    await new Promise(resolve => server.once('listening', resolve));
    const host = `ws://127.0.0.1:${server.address().port}`;
    const url = `${host}/${organizationId}`;
    const received = [];
    server.on('connection', socket => {
        sendEncoded(socket, { execute: 'connect', connectedKey: `/${organizationId}` }, { operators: false });
        const receiver = {};
        socket.on('message', async (frame, isBinary) => {
            const complete = receiveSocketSegment(receiver, frame, isBinary);
            if (!complete) return;
            const request = decodeSegments(complete, { operators: true });
            releaseSocketSegments(receiver, complete);
            received.push(request);
            await sendEncoded(socket, {
                ...request,
                response: true,
                broadcastSender: false,
                file: new Blob([request.file])
            }, { operators: true });
        });
    });
    t.after(async () => {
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

    const expected = Uint8Array.from({ length: 100_000 }, (_, index) => index & 255);
    const response = await SocketClient.send({
        execute: 'echo.blob', host, organizationId, broadcast: false, file: new Blob([expected])
    });
    assert.equal(response.response, true);
    assert.deepEqual(received[0].file, expected);
    assert.deepEqual(response.file, expected);
});
