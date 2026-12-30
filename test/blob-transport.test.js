import assert from 'node:assert/strict';
import test from 'node:test';
import { encodeSegments, decodeSegments } from '@cocreate/coson';
import { createBlobSegments, createSegments } from '../src/core/segments.js';
import { clearSocketSegments, receiveSocketSegment, releaseSocketSegments, sendSocketSegments } from '../src/core/transport.js';
import { WebSocket, WebSocketServer } from '../src/core/index.js';

function captureSocket({ onSend } = {}) {
    const frames = [];
    return {
        frames,
        socket: {
            readyState: 1,
            bufferedAmount: 0,
            send(data, _options, callback) {
                frames.push(data);
                try {
                    const result = onSend?.(data, frames.length - 1);
                    if (result instanceof Error) callback(result);
                    else callback();
                } catch (error) { callback(error); }
            }
        }
    };
}

function reconstruct(frames) {
    const state = {};
    let result;
    for (const frame of frames) {
        result = receiveSocketSegment(state, frame, typeof frame !== 'string') || result;
    }
    if (result) releaseSocketSegments(state, result);
    return { state, result };
}

function bytes(value) {
    if (value instanceof Uint8Array) return value;
    return new Uint8Array(value);
}

test('Blob framing preserves empty, sub-frame, boundary, and multi-frame bytes', async () => {
    const frameSize = 16;
    const values = [
        new Uint8Array(0),
        Uint8Array.from({ length: 7 }, (_, index) => index + 3),
        Uint8Array.from({ length: frameSize }, (_, index) => index),
        Uint8Array.from({ length: frameSize * 2 + 5 }, (_, index) => index & 255)
    ];
    for (const expected of values) {
        const { socket, frames } = captureSocket();
        const encoded = encodeSegments({ data: new Blob([expected]) });
        const count = await sendSocketSegments(socket, encoded, { frameSize });
        const { result } = reconstruct(frames);
        assert.deepEqual(bytes(decodeSegments(result, { operators: true }).data), expected);
        assert.equal(count, new TextEncoder().encode(frames[0]).byteLength + frames.slice(1).reduce((sum, frame) => sum + frame.byteLength, 0));
        if (expected.byteLength === 0 || expected.byteLength <= frameSize) assert.equal(frames.length, 2);
        else assert.equal(frames.length, 1 + Math.ceil(expected.byteLength / frameSize));
    }
});

test('File, sliced and multipart Blob, multiple sections, and mixed byte sections round trip', async () => {
    const partA = Uint8Array.from({ length: 23 }, (_, index) => index + 1);
    const partB = Uint8Array.from({ length: 41 }, (_, index) => 255 - index);
    const source = new Blob([partA, new Uint8Array([90]), partB]);
    const file = new File([partA, partB], 'payload.bin', { type: 'application/octet-stream' });
    const sliced = source.slice(9, 52);
    const value = {
        execute: 'db.object.create',
        object: [
            { first: file, second: new Uint8Array([4, 5, 6]) },
            { third: sliced, fourth: new Blob([new Uint8Array([7, 8])]) }
        ]
    };
    const { socket, frames } = captureSocket();
    await sendSocketSegments(socket, encodeSegments(value, { operators: true }), { frameSize: 16 });
    const { result } = reconstruct(frames);
    const decoded = decodeSegments(result, { operators: true });
    assert.deepEqual(bytes(decoded.object[0].first), new Uint8Array(await file.arrayBuffer()));
    assert.deepEqual(decoded.object[0].second, value.object[0].second);
    assert.deepEqual(bytes(decoded.object[1].third), new Uint8Array(await sliced.arrayBuffer()));
    assert.deepEqual(bytes(decoded.object[1].fourth), new Uint8Array([7, 8]));
});

test('Blob extraction reads one bounded slice per frame and does not read ahead during backpressure', async () => {
    const events = [];
    let activeReads = 0;
    let maxActiveReads = 0;
    let frameCallback;
    class TrackedBlob extends Blob {
        slice(start, end, type) {
            const section = super.slice(start, end, type);
            events.push({ kind: 'slice', start, end, size: section.size });
            return {
                arrayBuffer: async () => {
                    activeReads++;
                    maxActiveReads = Math.max(maxActiveReads, activeReads);
                    events.push({ kind: 'read-start', start, end });
                    const value = await section.arrayBuffer();
                    activeReads--;
                    events.push({ kind: 'read-end', start, end });
                    return value;
                }
            };
        }
    }
    const blob = new TrackedBlob([new Uint8Array(100_000)]);
    const frames = [];
    const socket = {
        readyState: 1, bufferedAmount: 0,
        send(data, _options, callback) {
            frames.push(data);
            if (typeof data === 'string') callback();
            else {
                events.push({ kind: 'write-start', frame: frames.length - 1 });
                frameCallback = () => {
                    events.push({ kind: 'write-end', frame: frames.length - 1 });
                    callback();
                };
            }
        }
    };
    const pending = sendSocketSegments(socket, encodeSegments({ data: blob }), { frameSize: 16_384 });
    while (!frameCallback) await new Promise(resolve => setImmediate(resolve));
    assert.equal(events.filter(event => event.kind === 'read-start').length, 1);
    assert.equal(maxActiveReads, 1);
    frameCallback();
    frameCallback = null;
    while (!frameCallback) await new Promise(resolve => setImmediate(resolve));
    assert.equal(events.filter(event => event.kind === 'read-start').length, 2);
    frameCallback();
    frameCallback = null;
    while (frames.length < 4) await new Promise(resolve => setImmediate(resolve));
    assert.equal(events.filter(event => event.kind === 'read-start').length, 3);
    // Finish each serialized frame write. The next slice is not read until its predecessor completes.
    while (true) {
        const callback = frameCallback;
        if (!callback) break;
        frameCallback = null;
        callback();
        await new Promise(resolve => setImmediate(resolve));
    }
    await pending;
    assert.equal(maxActiveReads, 1);
    const reads = events.filter(event => event.kind === 'slice');
    assert.equal(reads.length, Math.ceil(blob.size / 16_384));
    assert.deepEqual(reads.map(event => [event.start, event.size]), Array.from({ length: reads.length }, (_, index) => [index * 16_384, Math.min(16_384, blob.size - index * 16_384)]));
    assert.ok(reads.every(event => event.size <= 16_384));
    assert.ok(reads.every(event => event.size < blob.size));
    const lastWriteEndBeforeRead = events.filter(event => event.kind === 'read-start').slice(1).map(read => {
        const readIndex = events.indexOf(read);
        return events.slice(0, readIndex).some(event => event.kind === 'write-end');
    });
    assert.ok(lastWriteEndBeforeRead.every(Boolean));
    for (const read of events.filter(event => event.kind === 'read-start').slice(1)) {
        const readIndex = events.indexOf(read);
        const lastWriteEnd = events.map((event, index) => event.kind === 'write-end' && index < readIndex ? index : -1).filter(index => index >= 0).pop();
        assert.ok(lastWriteEnd < readIndex);
    }
});

test('Blob reads stop after a failed write or a closed connection', async () => {
    let reads = 0;
    class CountedBlob extends Blob {
        slice(start, end) {
            const part = super.slice(start, end);
            return { arrayBuffer: () => { reads++; return part.arrayBuffer(); } };
        }
    }
    const value = encodeSegments({ data: new CountedBlob([new Uint8Array(40)]) });
    const failed = captureSocket({ onSend: (_data, index) => index === 1 ? new Error('write failed') : undefined });
    await assert.rejects(sendSocketSegments(failed.socket, value, { frameSize: 16 }), /write failed/);
    assert.equal(reads, 1);

    reads = 0;
    const closed = captureSocket({ onSend: (_data, index) => {
        if (index === 1) closed.socket.readyState = 3;
    } });
    await assert.rejects(sendSocketSegments(closed.socket, value, { frameSize: 16 }), /Socket is not open/);
    assert.equal(reads, 1);
});

test('Blob extraction waits for existing socket backpressure before reading the next chunk', async () => {
    let reads = 0;
    class CountedBlob extends Blob {
        slice(start, end) {
            const part = super.slice(start, end);
            return { arrayBuffer: () => { reads++; return part.arrayBuffer(); } };
        }
    }
    const frames = [];
    const socket = {
        readyState: 1, bufferedAmount: 0,
        send(data, _options, callback) {
            frames.push(data);
            if (typeof data !== 'string' && frames.length === 2) this.bufferedAmount = 200_000;
            callback();
        }
    };
    const pending = sendSocketSegments(socket, encodeSegments({ data: new CountedBlob([new Uint8Array(40)]) }), { frameSize: 16 });
    while (frames.length < 2) await new Promise(resolve => setImmediate(resolve));
    assert.equal(reads, 1);
    await new Promise(resolve => setTimeout(resolve, 25));
    assert.equal(reads, 1);
    socket.bufferedAmount = 0;
    await pending;
    assert.equal(reads, 3);
});

test('Blob read failures preserve send error propagation and expire the pending receiver description', async t => {
    const server = new WebSocketServer({ port: 0, host: '127.0.0.1' });
    await new Promise(resolve => server.once('listening', resolve));
    let receiver;
    let serverSocket;
    let receivedEnvelope;
    const envelopeReceived = new Promise(resolve => { receivedEnvelope = resolve; });
    server.on('connection', socket => {
        serverSocket = socket;
        receiver = {};
        socket.on('message', (frame, isBinary) => {
            receiveSocketSegment(receiver, frame, isBinary);
            receivedEnvelope();
        });
    });
    const client = new WebSocket(`ws://127.0.0.1:${server.address().port}`);
    await new Promise((resolve, reject) => {
        client.once('open', resolve);
        client.once('error', reject);
    });
    const timeout = t.mock.timers;
    assert.ok(timeout);
    class ReadFailureBlob extends Blob {
        slice() { return { arrayBuffer: async () => { throw new Error('blob read failed'); } }; }
    }
    timeout.enable({ apis: ['setTimeout', 'Date'] });
    try {
        await assert.rejects(sendSocketSegments(client, encodeSegments({ data: new ReadFailureBlob([new Uint8Array([1])]) }), { frameSize: 16 }), /blob read failed/);
        await envelopeReceived;
        assert.equal(receiver.segmentAssembler.messages.size, 1);
        timeout.tick(60_000);
        assert.equal(receiver.segmentAssembler.messages.size, 0);
        assert.equal(receiver.segmentAssembler.payloads.size, 0);
        assert.equal(receiver.segmentAssembler.receiver.transfers.size, 0);
        assert.equal(receiver.segmentAssembler.receiver.bufferedBytes, 0);
    } finally {
        timeout.reset();
        client.terminate();
        serverSocket?.terminate();
        await new Promise(resolve => server.close(resolve));
    }
});

test('an abandoned message expires its completed section and active partial transfer', t => {
    t.mock.timers.enable({ apis: ['setTimeout', 'Date'] });
    const receiver = {};
    const [full] = [...createSegments(new Uint8Array([1, 2, 3]), 16, { id: 501 })];
    const [partial] = [...createSegments(new Uint8Array(40), 16, { id: 502 })];
    receiveSocketSegment(receiver, full, true);
    receiveSocketSegment(receiver, partial, true);
    const message = { $cosonSegments: 1, messageId: 500, binaryIds: [501, 502], flags: 0, index: null, value: {} };
    assert.equal(receiveSocketSegment(receiver, JSON.stringify(message), false), null);
    assert.equal(receiver.segmentAssembler.messages.size, 1);
    assert.equal(receiver.segmentAssembler.payloads.size, 1);
    assert.equal(receiver.segmentAssembler.receiver.transfers.size, 1);
    assert.ok(receiver.segmentAssembler.receiver.bufferedBytes > 0);
    t.mock.timers.tick(60_000);
    assert.equal(receiver.segmentAssembler.messages.size, 0);
    assert.equal(receiver.segmentAssembler.payloads.size, 0);
    assert.equal(receiver.segmentAssembler.receiver.transfers.size, 0);
    assert.equal(receiver.segmentAssembler.receiver.bufferedBytes, 0);
    assert.equal(receiver.segmentAssembler.expirationTimer, null);
    clearSocketSegments(receiver);
});

test('multiple incomplete message descriptions expire independently by last activity', t => {
    t.mock.timers.enable({ apis: ['setTimeout', 'Date'] });
    const state = {};
    const envelope = messageId => JSON.stringify({
        $cosonSegments: 1, messageId, flags: 0, index: null, binaryIds: [messageId + 1], value: {}
    });
    receiveSocketSegment(state, envelope(850), false);
    t.mock.timers.tick(30_000);
    receiveSocketSegment(state, envelope(860), false);
    t.mock.timers.tick(30_000);
    assert.equal(state.segmentAssembler.messages.has(850), false);
    assert.equal(state.segmentAssembler.messages.has(860), true);
    t.mock.timers.tick(30_000);
    assert.equal(state.segmentAssembler.messages.size, 0);
    assert.equal(state.segmentAssembler.expirationTimer, null);
    clearSocketSegments(state);
});

test('completed sections received before their envelope expire without retaining buffered bytes', t => {
    t.mock.timers.enable({ apis: ['setTimeout', 'Date'] });
    const state = {};
    const [section] = [...createSegments(new Uint8Array([2, 4, 6]), 16, { id: 701 })];
    assert.equal(receiveSocketSegment(state, section, true), null);
    assert.equal(state.segmentAssembler.payloads.size, 1);
    assert.equal(state.segmentAssembler.receiver.bufferedBytes, 3);
    t.mock.timers.tick(60_000);
    assert.equal(state.segmentAssembler.payloads.size, 0);
    assert.equal(state.segmentAssembler.receiver.bufferedBytes, 0);
    assert.equal(receiveSocketSegment(state, JSON.stringify({
        $cosonSegments: 1, messageId: 700, flags: 0, index: null, binaryIds: [701], value: {}
    }), false), null);
    t.mock.timers.tick(60_000);
    assert.equal(state.segmentAssembler.messages.size, 0);
    clearSocketSegments(state);
});

test('an incomplete binary section without an envelope uses the existing transfer timeout', t => {
    t.mock.timers.enable({ apis: ['setTimeout', 'Date'] });
    const state = {};
    const [first, late] = [...createSegments(new Uint8Array(40), 16, { id: 702 })];
    assert.equal(receiveSocketSegment(state, first, true), null);
    assert.equal(state.segmentAssembler.messages.size, 0);
    assert.equal(state.segmentAssembler.receiver.transfers.size, 1);
    assert.equal(state.segmentAssembler.receiver.bufferedBytes, 40);
    t.mock.timers.tick(60_000);
    assert.equal(state.segmentAssembler.receiver.transfers.size, 0);
    assert.equal(state.segmentAssembler.receiver.bufferedBytes, 0);
    assert.throws(() => receiveSocketSegment(state, late, true), /capacity exceeded|first frame missing/i);
    clearSocketSegments(state);
});

test('repeated connection cleanup and stale release remain idempotent', () => {
    const state = {};
    receiveSocketSegment(state, JSON.stringify({
        $cosonSegments: 1, messageId: 875, flags: 0, index: null, binaryIds: [876], value: {}
    }), false);
    const [section] = [...createSegments(new Uint8Array([1, 2, 3]), 16, { id: 876 })];
    const complete = receiveSocketSegment(state, section, true);
    const assembler = state.segmentAssembler;
    assert.equal(assembler.receiver.bufferedBytes, 3);
    clearSocketSegments(state);
    assembler.release(complete);
    clearSocketSegments(state);
    releaseSocketSegments(state, complete);
    assert.equal(assembler.receiver.bufferedBytes, 0);
    assert.equal(state.segmentAssembler, undefined);
});

test('incomplete messages expire independently while a concurrent message completes', t => {
    t.mock.timers.enable({ apis: ['setTimeout', 'Date'] });
    const state = {};
    const envelope = (messageId, binaryId) => JSON.stringify({
        $cosonSegments: 1, messageId, flags: 0, index: null, binaryIds: [binaryId], value: { messageId }
    });
    receiveSocketSegment(state, envelope(810, 811), false);
    t.mock.timers.tick(30_000);
    receiveSocketSegment(state, envelope(820, 821), false);
    const [completeFrame] = [...createSegments(new Uint8Array([8, 2]), 16, { id: 821 })];
    const complete = receiveSocketSegment(state, completeFrame, true);
    assert.equal(complete.messageId, 820);
    releaseSocketSegments(state, complete);
    t.mock.timers.tick(30_000);
    assert.equal(state.segmentAssembler.messages.has(810), false);
    assert.equal(state.segmentAssembler.messages.has(820), false);
    assert.equal(state.segmentAssembler.receiver.bufferedBytes, 0);
    clearSocketSegments(state);
});

test('valid section progress refreshes the message inactivity lifetime', t => {
    t.mock.timers.enable({ apis: ['setTimeout', 'Date'] });
    const state = {};
    const envelope = JSON.stringify({
        $cosonSegments: 1, messageId: 830, flags: 0, index: null, binaryIds: [831, 832], value: {}
    });
    receiveSocketSegment(state, envelope, false);
    t.mock.timers.tick(30_000);
    const [first] = [...createSegments(new Uint8Array([1]), 16, { id: 831 })];
    assert.equal(receiveSocketSegment(state, first, true), null);
    t.mock.timers.tick(35_000);
    assert.equal(state.segmentAssembler.messages.has(830), true, 'activity moved the message past its initial 60 second age');
    const [second] = [...createSegments(new Uint8Array([2]), 16, { id: 832 })];
    const complete = receiveSocketSegment(state, second, true);
    assert.equal(complete.messageId, 830);
    releaseSocketSegments(state, complete);
    t.mock.timers.tick(60_000);
    assert.equal(state.segmentAssembler.messages.size, 0);
    assert.equal(state.segmentAssembler.payloads.size, 0);
    assert.equal(state.segmentAssembler.receiver.bufferedBytes, 0);
    clearSocketSegments(state);
});

test('the existing binary transfer timeout remains a fixed total lifetime', t => {
    t.mock.timers.enable({ apis: ['setTimeout', 'Date'] });
    const state = {};
    receiveSocketSegment(state, JSON.stringify({
        $cosonSegments: 1, messageId: 835, flags: 0, index: null, binaryIds: [836], value: {}
    }), false);
    const [first, second] = [...createSegments(new Uint8Array(48), 16, { id: 836 })];
    receiveSocketSegment(state, first, true);
    t.mock.timers.tick(30_000);
    receiveSocketSegment(state, second, true);
    t.mock.timers.tick(30_000);
    assert.equal(state.segmentAssembler.receiver.transfers.size, 0, 'the pre-existing transfer timer is not refreshed by activity');
    assert.equal(state.segmentAssembler.messages.has(835), true, 'message cleanup follows the last valid activity');
    t.mock.timers.tick(30_000);
    assert.equal(state.segmentAssembler.messages.size, 0);
    assert.equal(state.segmentAssembler.receiver.bufferedBytes, 0);
    clearSocketSegments(state);
});

test('late continuation and duplicate frames cannot reuse expired partial transfers', t => {
    t.mock.timers.enable({ apis: ['setTimeout', 'Date'] });
    const state = {};
    const [first, late] = [...createSegments(new Uint8Array(40), 16, { id: 841 })];
    receiveSocketSegment(state, JSON.stringify({
        $cosonSegments: 1, messageId: 840, flags: 0, index: null, binaryIds: [841], value: {}
    }), false);
    assert.equal(receiveSocketSegment(state, first, true), null);
    assert.ok(state.segmentAssembler.receiver.bufferedBytes > 0);
    assert.throws(() => receiveSocketSegment(state, first, true), /invalid|duplicated|out of order/i);
    assert.equal(state.segmentAssembler.receiver.bufferedBytes, 0);
    t.mock.timers.tick(60_000);
    assert.equal(state.segmentAssembler.messages.size, 0);
    assert.throws(() => receiveSocketSegment(state, late, true), /capacity exceeded|first frame missing/i);
    assert.equal(state.segmentAssembler.receiver.transfers.size, 0);
    assert.equal(state.segmentAssembler.receiver.bufferedBytes, 0);
    clearSocketSegments(state);
    clearSocketSegments(state);
});

test('a Blob read failure after an earlier section completes expires the retained section', async t => {
    t.mock.timers.enable({ apis: ['setTimeout', 'Date'] });
    class ReadFailureBlob extends Blob {
        slice() { return { arrayBuffer: async () => { throw new Error('later section read failed'); } }; }
    }
    const state = {};
    const socket = {
        readyState: 1, bufferedAmount: 0,
        send(data, _options, callback) {
            receiveSocketSegment(state, data, typeof data !== 'string');
            callback();
        }
    };
    const encoded = encodeSegments({ first: new Blob([new Uint8Array([1, 2])]), second: new ReadFailureBlob([new Uint8Array([3])]) });
    await assert.rejects(sendSocketSegments(socket, encoded, { frameSize: 16 }), /later section read failed/);
    assert.equal(state.segmentAssembler.messages.size, 1);
    assert.equal(state.segmentAssembler.payloads.size, 1);
    assert.equal(state.segmentAssembler.receiver.bufferedBytes, 2);
    t.mock.timers.tick(60_000);
    assert.equal(state.segmentAssembler.messages.size, 0);
    assert.equal(state.segmentAssembler.payloads.size, 0);
    assert.equal(state.segmentAssembler.receiver.bufferedBytes, 0);
    clearSocketSegments(state);
});

test('concurrent Blob and byte-array messages retain independent transport correlation', async () => {
    const { socket, frames } = captureSocket();
    const blobValue = { execute: 'db.object.update', object: new Blob([Uint8Array.from({ length: 19 }, (_, index) => index + 1)]) };
    const byteValue = { execute: 'db.object.update', object: new Uint8Array([90, 91, 92]) };
    await Promise.all([
        sendSocketSegments(socket, encodeSegments(blobValue), { frameSize: 8 }),
        sendSocketSegments(socket, encodeSegments(byteValue), { frameSize: 8 })
    ]);
    const state = {};
    const results = [];
    for (const frame of frames) {
        const result = receiveSocketSegment(state, frame, typeof frame !== 'string');
        if (result) {
            results.push(decodeSegments(result, { operators: true }));
            releaseSocketSegments(state, result);
        }
    }
    assert.equal(results.length, 2);
    const blobResult = results.find(result => result.execute === blobValue.execute && result.object instanceof Uint8Array && result.object.byteLength === 19);
    const byteResult = results.find(result => result.execute === byteValue.execute && result.object instanceof Uint8Array && result.object.byteLength === 3);
    assert.deepEqual(blobResult.object, new Uint8Array(await blobValue.object.arrayBuffer()));
    assert.deepEqual(byteResult.object, byteValue.object);
});

test('one failed message does not prevent an unrelated concurrent message from completing', async t => {
    t.mock.timers.enable({ apis: ['setTimeout', 'Date'] });
    class ReadFailureBlob extends Blob {
        slice() { return { arrayBuffer: async () => { throw new Error('one message failed'); } }; }
    }
    const state = {};
    const socket = {
        readyState: 1, bufferedAmount: 0,
        send(data, _options, callback) {
            const complete = receiveSocketSegment(state, data, typeof data !== 'string');
            if (complete) releaseSocketSegments(state, complete);
            callback();
        }
    };
    const failed = sendSocketSegments(socket, encodeSegments({ message: 'failed', data: new ReadFailureBlob([new Uint8Array([1])]) }), { frameSize: 16 });
    const healthy = sendSocketSegments(socket, encodeSegments({ message: 'healthy', data: new Uint8Array([2, 3]) }), { frameSize: 16 });
    const results = await Promise.allSettled([failed, healthy]);
    assert.equal(results[0].status, 'rejected');
    assert.equal(results[1].status, 'fulfilled');
    assert.equal(state.segmentAssembler.messages.size, 1);
    assert.equal(state.segmentAssembler.payloads.size, 0);
    assert.equal(state.segmentAssembler.receiver.bufferedBytes, 0);
    t.mock.timers.tick(60_000);
    assert.equal(state.segmentAssembler.messages.size, 0);
    clearSocketSegments(state);
});

test('prepared binary collections containing Blob payloads forward through the same transport', async () => {
    const expected = Uint8Array.from([3, 1, 4, 1, 5, 9]);
    const prepared = {
        object: [{ file: 'binary[0]' }],
        binary: [{ $Uint8Array: new Blob([expected]) }]
    };
    const { socket, frames } = captureSocket();
    await sendSocketSegments(socket, encodeSegments(prepared, { operators: true }), { frameSize: 4 });
    const { result } = reconstruct(frames);
    const decoded = decodeSegments(result, { operators: true });
    assert.equal(decoded.object[0].file, 'binary[0]');
    assert.deepEqual(decoded.binary[0].$Uint8Array, expected);
});

test('shared Blob generator uses the existing CCS1 IDs and exact range framing', async () => {
    const blob = new Blob([Uint8Array.from({ length: 35 }, (_, index) => index)]);
    const frames = [];
    for await (const frame of createBlobSegments(blob, 16, { id: 77 })) frames.push(frame);
    assert.equal(frames.length, 3);
    for (let index = 0; index < frames.length; index++) {
        const view = new DataView(frames[index].buffer, frames[index].byteOffset, frames[index].byteLength);
        assert.equal(view.getUint32(5), 77);
        assert.equal(Number(view.getBigUint64(9)), index * 16);
        assert.equal(Number(view.getBigUint64(17)), 35);
    }
});
