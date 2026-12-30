import { test } from 'node:test';
import assert from 'node:assert/strict';
import Config from '@cocreate/config';
import { encode, decode, encodeSegments, decodeSegments } from '@cocreate/coson';
import { SegmentReceiver, createFrames } from '../src/core/segments.js';
import { clearSocketSegments, getSocketFrameSize, sendSocketSegments } from '../src/core/transport.js';
import { SocketServer } from '../src/server.js';

test('binary serialization preserves nested application values and binary types', () => {
    const typed = new Uint16Array([4, 5]);
    const typedBytes = new Uint8Array(typed.buffer, typed.byteOffset, typed.byteLength);
    const backing = Buffer.from([8, 9, 10, 11]);
    const offsetBuffer = backing.subarray(1, 3);
    const offsetBufferBytes = new Uint8Array(offsetBuffer.buffer, offsetBuffer.byteOffset, offsetBuffer.byteLength);
    const dataViewBuffer = new Uint8Array([12, 13, 14, 15]).buffer;
    const dataView = new DataView(dataViewBuffer, 1, 2);
    const value = {
        string: 'hello', number: 12.5, boolean: true, nil: null, missing: undefined,
        nan: NaN, infinity: Infinity, bigint: 2n ** 80n, date: new Date(1234),
        bytes: new Uint8Array([1, 2, 3]), buffer: typed,
        arrayBuffer: new Uint8Array([6, 7]).buffer,
        offsetBuffer,
        dataView,
        nested: [{ value: 'ok' }]
    };
    const bytes = encode(value, { operators: true });
    assert.ok(bytes instanceof Uint8Array);
    const result = decode(bytes, { operators: true });
    assert.equal(result.string, value.string);
    assert.equal(result.number, value.number);
    assert.equal(result.boolean, value.boolean);
    assert.equal(result.nil, null);
    assert.equal(result.missing, undefined);
    assert.ok(Number.isNaN(result.nan));
    assert.equal(result.infinity, Infinity);
    assert.equal(result.bigint, value.bigint);
    assert.equal(result.date.getTime(), value.date.getTime());
    assert.deepEqual(result.bytes, value.bytes);
    assert.equal(result.bytes.constructor, Uint8Array);
    assert.equal(result.buffer.constructor, Uint8Array);
    assert.deepEqual(result.buffer, typedBytes);
    assert.equal(result.buffer.byteLength, typed.byteLength);
    assert.equal(result.arrayBuffer.constructor, Uint8Array);
    assert.deepEqual(result.arrayBuffer, new Uint8Array([6, 7]));
    assert.equal(result.offsetBuffer.constructor, Uint8Array);
    assert.deepEqual(result.offsetBuffer, offsetBufferBytes);
    assert.equal(result.offsetBuffer.byteLength, 2);
    assert.equal(result.dataView.constructor, Uint8Array);
    assert.deepEqual(result.dataView, new Uint8Array(dataViewBuffer, 1, 2));
    assert.deepEqual(result.nested, value.nested);
});

test('prepared binary references are object-local and ordinary binary-like values stay ordinary', () => {
    const value = {
        execute: 'db.object.create',
        object: [
            {
                src: { $binary: 0 },
                $binary: [new Uint8Array([1, 2, 3])],
                literal: 'binary[0]',
                binary: 'ordinary application property'
            },
            {
                src: { $binary: 0 },
                $binary: [Buffer.from([4, 5, 6])]
            }
        ]
    };
    const encoded = encodeSegments(value, { operators: false });
    assert.deepEqual(encoded.binaries.map(section => [...section]), [[1, 2, 3], [4, 5, 6]]);
    const decoded = decodeSegments(encoded, { operators: true });
    assert.deepEqual(decoded.object[0].src, new Uint8Array([1, 2, 3]));
    assert.deepEqual(decoded.object[1].src, new Uint8Array([4, 5, 6]));
    assert.equal(decoded.object[0].literal, 'binary[0]');
    assert.equal(decoded.object[0].binary, 'ordinary application property');
});

test('socket payloads send a readable JSON message when they have no binary sections', () => {
    const segments = encodeSegments({ execute: 'db.object.read' });
    assert.match(segments.json, /object.read/);
    assert.deepEqual(segments.binaries, []);
});

test('socket chunk size uses the shared config in KiB and rejects invalid values', t => {
    let value = '128';
    t.mock.method(Config, 'get', key => key === 'socket.frameSize' ? value : null);
    assert.equal(getSocketFrameSize(Config.get('socket.frameSize')), 128 * 1024);
    value = 15;
    assert.throws(() => getSocketFrameSize(Config.get('socket.frameSize')), /socket.frameSize/);
});

test('socket chunk frames reassemble multiple interleaved transfers', () => {
    const receiver = new SegmentReceiver();
    const firstValue = { data: 'a'.repeat(20_000) };
    const secondValue = { data: 'b'.repeat(20_000) };
    const firstFrames = [...createFrames(encode(firstValue), 1024)];
    const secondFrames = [...createFrames(encode(secondValue), 1024)];
    assert.ok(firstFrames.length > 1);
    const completed = [];
    for (let i = 0; i < firstFrames.length; i++) {
        const first = receiver.push(firstFrames[i]);
        const second = receiver.push(secondFrames[i]);
        if (first) {
            completed.push(decode(first));
            receiver.release(first);
        }
        if (second) {
            completed.push(decode(second));
            receiver.release(second);
        }
    }
    assert.equal(receiver.transfers.size, 0);
    assert.equal(receiver.bufferedBytes, 0);
    assert.deepEqual(completed, [firstValue, secondValue]);
});

test('socket receiver rejects malformed and incomplete chunk sequences', () => {
    const receiver = new SegmentReceiver();
    const [first] = createFrames(encode({ data: 'x'.repeat(20_000) }), 1024);
    receiver.push(first);
    assert.throws(() => receiver.push(first), /invalid|duplicated|incomplete/i);
    assert.equal(receiver.transfers.size, 0);
    receiver.clear();
});

test('Socket Server reassembles and preserves operators and binary sections', async () => {
    const manager = Object.create(SocketServer.prototype);
    manager.server = { usage: { send() {} } };
    const received = [];
    manager.Message = async (_socket, data) => received.push(data);
    const socket = { organizationId: 'org' };
    const transport = { readyState: 1, bufferedAmount: 0, send(data, _options, callback) {
        manager.onMessage(socket, data, typeof data !== 'string').then(() => callback(), callback);
    } };
    const value = {
        execute: 'db.object.create',
        created: new Date(1234),
        object: [{
            value: '雪🙂'.repeat(20_000),
            image: new Uint8Array([0, 127, 255]),
            preview: new Uint16Array([256, 65535]),
            literal: 'binary[0]',
            binary: 'ordinary application property',
            large: Uint8Array.from({ length: 128 * 1024 }, (_, index) => index & 255)
        }]
    };
    await sendSocketSegments(transport, encodeSegments(value, { operators: true }));
    assert.equal(received.length, 1);
    assert.deepEqual(received[0].created, { $date: 1234 });
    assert.equal(received[0].object[0].value, value.object[0].value);
    assert.deepEqual(received[0].object[0].image, { $binary: 0 });
    assert.deepEqual(received[0].object[0].$binary[0], value.object[0].image);
    assert.deepEqual(received[0].object[0].preview, { $binary: 1 });
    assert.deepEqual(received[0].object[0].$binary[1], new Uint8Array(value.object[0].preview.buffer, value.object[0].preview.byteOffset, value.object[0].preview.byteLength));
    assert.deepEqual(received[0].object[0].large, { $binary: 2 });
    assert.deepEqual(received[0].object[0].$binary[2], value.object[0].large);
    assert.equal(received[0].object[0].literal, 'binary[0]');
    assert.equal(received[0].object[0].binary, 'ordinary application property');
    let forwarded = received[0];
    for (let i = 0; i < 2; i++) {
        forwarded = decode(encode(forwarded, { operators: false }), { operators: false });
    }
    assert.deepEqual(forwarded, received[0]);
    clearSocketSegments(socket);
});

test('CoSON native mode reconstructs supported extended types', () => {
    const value = { when: new Date(1234), bytes: new Uint8Array([1, 2]), unicode: 'Καλημέρα 🌍' };
    const result = decode(encode(value, { operators: true }), { operators: true });
    assert.equal(result.when.getTime(), 1234);
    assert.deepEqual(result.bytes, value.bytes);
    assert.equal(result.unicode, value.unicode);
});

test('prepared binary envelopes reject unsupported root arrays', () => {
    const frame = encode([new Uint8Array([1])], { operators: true });
    assert.throws(() => decode(frame, { operators: false }), /root|binary/i);
});
