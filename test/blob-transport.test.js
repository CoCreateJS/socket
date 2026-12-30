import assert from 'node:assert/strict';
import test from 'node:test';
import { encodeSegments, decodeSegments } from '@cocreate/coson';
import { createBlobSegments } from '../src/core/segments.js';
import { receiveSocketSegment, releaseSocketSegments, sendSocketSegments } from '../src/core/transport.js';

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

test('Blob read failures preserve send error propagation and expose existing pending receiver state', async () => {
    class ReadFailureBlob extends Blob {
        slice() { return { arrayBuffer: async () => { throw new Error('blob read failed'); } }; }
    }
    const { socket, frames } = captureSocket();
    await assert.rejects(sendSocketSegments(socket, encodeSegments({ data: new ReadFailureBlob([new Uint8Array([1])]) }), { frameSize: 16 }), /blob read failed/);
    assert.equal(frames.length, 1); // The preflighted envelope was sent before content extraction.
    const { state, result } = reconstruct(frames);
    assert.equal(result, undefined);
    assert.equal(state.segmentAssembler.messages.size, 1); // Expiration/cleanup remains a later checkpoint.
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
        if (result) results.push(decodeSegments(result, { operators: true }));
    }
    assert.equal(results.length, 2);
    const blobResult = results.find(result => result.execute === blobValue.execute && result.object instanceof Uint8Array && result.object.byteLength === 19);
    const byteResult = results.find(result => result.execute === byteValue.execute && result.object instanceof Uint8Array && result.object.byteLength === 3);
    assert.deepEqual(blobResult.object, new Uint8Array(await blobValue.object.arrayBuffer()));
    assert.deepEqual(byteResult.object, byteValue.object);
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
