import assert from 'node:assert/strict';
import { once } from 'node:events';
import { Duplex } from 'node:stream';
import test from 'node:test';
import { encodeSegments } from '@cocreate/coson';
import WebSocket from '../src/core/index.js';
import { sendSocketSegments } from '../src/core/transport.js';

function pair(t, serverOptions = {}) {
    let left, right;
    const make = peer => new Duplex({
        read() {},
        write(chunk, _encoding, callback) { peer().push(Buffer.from(chunk)); callback(); },
        final(callback) { peer().push(null); callback(); }
    });
    left = make(() => right);
    right = make(() => left);
    const client = new WebSocket(left, { client: true });
    const server = new WebSocket(right, serverOptions);
    t.after(() => { left.destroy(); right.destroy(); });
    return { client, server };
}

function maskedFrame(opcode, final, text) {
    const payload = Buffer.from(text);
    const mask = Buffer.from([0x13, 0x57, 0x9b, 0xdf]);
    const header = Buffer.from([(final ? 0x80 : 0) | opcode, 0x80 | payload.length]);
    const masked = Buffer.from(payload);
    for (let index = 0; index < masked.length; index++) masked[index] ^= mask[index % 4];
    return Buffer.concat([header, mask, masked]);
}

test('Core reassembles fragmented text messages across continuation frames', async t => {
    const { client, server } = pair(t);
    const message = once(server, 'message');
    client.stream.write(Buffer.concat([
        maskedFrame(1, false, 'CoCreate '),
        maskedFrame(0, true, 'Core')
    ]));
    assert.deepEqual(await message, [Buffer.from('CoCreate Core'), false]);
});

test('Core rejects unmasked client frames with close code 1002', async t => {
    const { client, server } = pair(t);
    const closed = once(server, 'close');
    client.stream.write(Buffer.from([0x81, 0x01, 0x78]));
    assert.equal((await closed)[0], 1002);
});

test('Core enforces incoming message payload limits with close code 1009', async t => {
    const { client, server } = pair(t, { maxPayload: 4 });
    const closed = once(server, 'close');
    client.send('12345');
    assert.equal((await closed)[0], 1009);
});

test('Socket transport waits for buffered frames to drain before writing', async () => {
    let bufferedAmount = 131_073;
    let sends = 0;
    const socket = {
        get bufferedAmount() { return bufferedAmount; },
        send(_data, _options, callback) { sends++; setImmediate(callback); }
    };
    const started = Date.now();
    const pending = sendSocketSegments(socket, encodeSegments({ execute: 'backpressure' }), { frameSize: 64 * 1024 });
    setTimeout(() => { bufferedAmount = 0; }, 25);
    await pending;
    assert.ok(Date.now() - started >= 20);
    assert.equal(sends, 1);
});

test('Socket transport releases a stalled frame write at its delivery deadline', async () => {
    const socket = { readyState: 1, send(_data, _options, _callback) {} };
    await assert.rejects(
        sendSocketSegments(socket, encodeSegments({ execute: 'stalled-write' }), {
            frameSize: 64 * 1024, deadline: Date.now() + 25
        }),
        /deadline exceeded/
    );
});

test('Socket transport does not send while backpressure lasts beyond the deadline', async () => {
    let sends = 0;
    const socket = { readyState: 1, bufferedAmount: 200_000, send() { sends++; } };
    await assert.rejects(
        sendSocketSegments(socket, encodeSegments({ execute: 'backpressure-deadline' }), {
            frameSize: 64 * 1024, deadline: Date.now() + 25
        }),
        /deadline exceeded/
    );
    assert.equal(sends, 0);
});
