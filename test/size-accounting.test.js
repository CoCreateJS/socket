import assert from 'node:assert/strict';
import test from 'node:test';
import { encodeSegments } from '@cocreate/coson';
import { SocketClient } from '../src/client.js';
import { sendSocketSegments } from '../src/core/transport.js';
import { createSegments, getSegmentPayloadSize, validateSegmentSize } from '../src/core/segments.js';

const MAX_TRANSFER_SIZE = 256 * 1024 * 1024;
const MAX_DEFERRED_BYTES = 8 * 1024 * 1024;

function captureSocket() {
    const frames = [];
    return {
        frames,
        socket: { readyState: 1, bufferedAmount: 0, send(data, _options, callback) { frames.push(data); callback?.(); } }
    };
}

function makeDeferredClient() {
    const errors = [];
    const client = Object.create(SocketClient);
    client.deferredMessages = new Map();
    client.deferredBytes = 0;
    client.maxDeferredMessages = SocketClient.maxDeferredMessages;
    client.maxDeferredBytes = SocketClient.maxDeferredBytes;
    client.deferActive = false;
    client.rejectPendingMessage = (_key, error) => errors.push(error);
    return { client, errors };
}

test('section sizing uses byteLength or Blob size without reading contents', () => {
    const backing = new ArrayBuffer(12);
    const view = new Uint8Array(backing, 4, 3);
    const blob = new Blob([new Uint8Array([1, 2, 3, 4])]);
    const file = new File([new Uint8Array([5, 6])], 'two.bin');
    class NoReadBlob extends Blob {
        arrayBuffer() { throw new Error('content must not be read'); }
    }
    const noRead = new NoReadBlob([new Uint8Array([1, 2, 3])]);

    assert.equal(getSegmentPayloadSize(new Uint8Array(3)), 3);
    assert.equal(getSegmentPayloadSize(new DataView(backing, 3, 5)), 5);
    assert.equal(getSegmentPayloadSize(new Uint16Array(2)), 4);
    assert.equal(getSegmentPayloadSize(view), 3);
    assert.equal(getSegmentPayloadSize(backing), 12);
    assert.equal(getSegmentPayloadSize(blob, { allowBlob: true }), 4);
    assert.equal(getSegmentPayloadSize(file, { allowBlob: true }), 2);
    assert.equal(getSegmentPayloadSize(noRead, { allowBlob: true }), 3);
    assert.equal(getSegmentPayloadSize(new Blob([]), { allowBlob: true }), 0);
    assert.equal(getSegmentPayloadSize(new File([], 'empty.bin'), { allowBlob: true }), 0);
    assert.throws(() => getSegmentPayloadSize({ byteLength: 3 }), /Segment payload must be binary/);

    class InvalidSizeBlob extends Blob { get size() { return Number.NaN; } }
    assert.throws(() => getSegmentPayloadSize(new InvalidSizeBlob([]), { allowBlob: true }), /Invalid segment payload size/);
    assert.equal(validateSegmentSize(64 * 1024), 64 * 1024);
    assert.throws(() => validateSegmentSize(0), /positive safe integer/);
});

test('deferred accounting uses exact section sizes and preserves queue lifecycle', async () => {
    const { client, errors } = makeDeferredClient();
    const backing = new Uint8Array([90, 11, 12, 13, 90]);
    const data = { uuid: 'view', execute: 'db.object.create', object: [{ file: backing.subarray(1, 4) }] };
    const encoded = encodeSegments(data, { operators: true });
    const expected = new TextEncoder().encode(encoded.json).byteLength +
        (encoded.index?.byteLength || 0) + encoded.binaries.reduce((sum, section) => sum + section.byteLength, 0);
    assert.equal(client.deferredMessageSize(data), expected);
    assert.equal(Number.isFinite(client.deferredMessageSize(data)), true);

    class NoReadBlob extends Blob { arrayBuffer() { throw new Error('content must not be read'); } }
    const blobData = { uuid: 'blob', execute: 'db.object.create', object: [{ file: new NoReadBlob([new Uint8Array(1024)]) }] };
    const blobSize = client.deferredMessageSize(blobData);
    assert.ok(blobSize >= 1024);
    assert.equal(client.enqueueDeferred(blobData), true);
    assert.equal(client.deferredBytes, blobSize);
    client.removeDeferred('blob');
    assert.equal(client.deferredBytes, 0);

    class NoReadFile extends File { arrayBuffer() { throw new Error('content must not be read'); } }
    const fileData = { uuid: 'file', execute: 'db.object.create', object: [{ file: new NoReadFile([new Uint8Array(2048)], 'file.bin') }] };
    const fileSize = client.deferredMessageSize(fileData);
    assert.ok(fileSize >= 2048);
    assert.equal(client.enqueueDeferred(fileData), true);
    assert.equal(client.deferredBytes, fileSize);
    client.removeDeferred('file');
    assert.equal(client.deferredBytes, 0);

    let transmitted;
    client.transmit = async (value, destinations) => { transmitted = { value, destinations }; return true; };
    const drainData = { uuid: 'drain', execute: 'db.object.create', object: [{ file: new Uint8Array([1, 2]) }] };
    const drainKey = JSON.stringify(['ws://socket.test/org', 'drain']);
    assert.equal(client.enqueueDeferred(drainData, false, drainKey), true);
    const drainSize = client.deferredBytes;
    await client.drainDeferred();
    assert.deepEqual(transmitted.value, drainData);
    assert.deepEqual(transmitted.destinations, ['ws://socket.test/org']);
    assert.equal(client.deferredBytes, 0);
    assert.equal(client.deferredMessages.size, 0);

    const oversizedBlob = new Blob([new Uint8Array(9 * 1024 * 1024)]);
    assert.equal(client.enqueueDeferred({ uuid: 'too-large', execute: 'db.object.create', object: [{ file: oversizedBlob }] }), false);
    assert.equal(client.deferredBytes, 0);
    assert.equal(Number.isFinite(client.deferredBytes), true);
    assert.match(errors.at(-1).message, /capacity exceeded/);
    class InvalidSizeBlob extends Blob { get size() { return Number.NaN; } }
    assert.throws(() => client.deferredMessageSize({ uuid: 'bad-size', execute: 'db.object.create', object: [{ file: new InvalidSizeBlob([]) }] }), /Invalid segment payload size/);
    assert.equal(client.enqueueDeferred({ uuid: 'bad-size', execute: 'db.object.create', object: [{ file: new InvalidSizeBlob([]) }] }), false);
    assert.equal(Number.isFinite(client.deferredBytes), true);
    assert.equal(client.deferredBytes, 0);
    assert.equal(drainSize > 0, true);
    assert.equal(client.maxDeferredBytes, MAX_DEFERRED_BYTES);
    assert.equal(client.maxDeferredMessages, 1000);

    const { client: countClient, errors: countErrors } = makeDeferredClient();
    for (let index = 0; index < 1000; index++) {
        assert.equal(countClient.enqueueDeferred({ uuid: `count-${index}`, execute: 'db.object.read' }), true);
    }
    assert.equal(countClient.enqueueDeferred({ uuid: 'count-overflow', execute: 'db.object.read' }), false);
    assert.equal(countClient.deferredMessages.size, 1000);
    assert.equal(Number.isFinite(countClient.deferredBytes), true);
    assert.match(countErrors.at(-1).message, /capacity exceeded/);
    for (const key of countClient.deferredMessages.keys()) countClient.removeDeferred(key);
    assert.equal(countClient.deferredBytes, 0);
});

test('outgoing segmented preflight rejects invalid sections before writing an envelope', async () => {
    const unsupported = { byteLength: 2 };
    class OversizedView extends Uint8Array { get byteLength() { return MAX_TRANSFER_SIZE + 1; } }
    class InvalidSizeBlob extends Blob { get size() { return Number.NaN; } }
    const badSections = [unsupported, new OversizedView(0)];

    for (const section of badSections) {
        const { socket, frames } = captureSocket();
        const message = { version: 5, flags: 0, index: null, json: '{"value":{"$binary":0}}', binaries: [section] };
        await assert.rejects(sendSocketSegments(socket, message, { frameSize: 64 * 1024 }));
        assert.equal(frames.length, 0);
    }

    const { socket, frames } = captureSocket();
    await assert.rejects(sendSocketSegments(socket, {
        version: 5, flags: 0, index: null, json: '{}', binaries: [new InvalidSizeBlob([])]
    }, { frameSize: 64 * 1024 }));
    assert.equal(frames.length, 0);
    await assert.rejects(sendSocketSegments(socket, {
        version: 3, flags: 0, index: null, json: '{}', binaries: []
    }, { frameSize: 0 }));
    assert.equal(frames.length, 0);
    await assert.rejects(sendSocketSegments(socket, {
        version: 3, flags: 0, index: null, json: '{}', binaries: new Array(1025).fill(new Uint8Array())
    }, { frameSize: 64 * 1024 }));
    assert.equal(frames.length, 0);
});

test('Blob and File sections pass size preflight without reading content', async () => {
    class NoReadBlob extends Blob { arrayBuffer() { throw new Error('preflight read Blob content'); } }
    const { socket, frames } = captureSocket();
    const sections = [new NoReadBlob([new Uint8Array([1, 2])]), new File([new Uint8Array([3])], 'f.bin')];
    const sent = await sendSocketSegments(socket, {
        version: 5, flags: 0, index: null, json: '{}', binaries: sections
    }, { frameSize: 64 * 1024 });
    assert.equal(frames.length, 3);
    assert.equal(sent, new TextEncoder().encode(frames[0]).byteLength + frames[1].byteLength + frames[2].byteLength);
});

test('valid byte sections retain frame order and egress counts UTF-8 bytes plus CCS1 bytes', async () => {
    for (const value of [
        { text: 'ascii' },
        { text: '雪🙂' },
        { text: 'A\u0080\u0800\ud800' },
        { sections: [new Uint8Array([1, 2, 3]), new DataView(new Uint8Array([4, 5]).buffer), new Uint8Array(0)] }
    ]) {
        const segments = encodeSegments(value);
        const { socket, frames } = captureSocket();
        const sent = await sendSocketSegments(socket, segments, { frameSize: 2 });
        const envelope = JSON.parse(frames[0]);
        const expected = new TextEncoder().encode(frames[0]).byteLength +
            frames.slice(1).reduce((sum, section) => sum + section.byteLength, 0);
        assert.equal(sent, expected);
        assert.equal(frames[0], JSON.stringify(envelope));
        assert.equal(envelope.$cosonSegments, 1);
        if (segments.binaries.length) {
            assert.equal(frames.length > 1, true);
            const frameIds = frames.slice(1).map(frame => new DataView(frame.buffer, frame.byteOffset, frame.byteLength).getUint32(5));
            for (const id of envelope.binaryIds) assert.ok(frameIds.includes(id));
        }
    }
});

test('segmented egress counts exact UTF-8 bytes with Node and portable accounting', async () => {
    const values = [
        '',
        'ASCII envelope',
        'é',
        '漢',
        '🙂',
        '\ud800',
        '\udc00',
        'Aé漢🙂\ud800',
        ('é漢🙂\ud800').repeat(64 * 1024),
        JSON.stringify({ escaped: '\n\t\\"' }),
        'x'.repeat(1024 * 1024)
    ];
    const originalBuffer = globalThis.Buffer;

    try {
        for (const usePortableFallback of [false, true]) {
            if (usePortableFallback) globalThis.Buffer = undefined;

            for (const text of values) {
                const { socket, frames } = captureSocket();
                const segments = {
                    version: 5,
                    flags: 0,
                    index: null,
                    json: JSON.stringify({ text }),
                    binaries: []
                };
                const sent = await sendSocketSegments(socket, segments);
                assert.equal(sent, new TextEncoder().encode(frames[0]).byteLength);
            }
        }
    } finally {
        globalThis.Buffer = originalBuffer;
    }
});
