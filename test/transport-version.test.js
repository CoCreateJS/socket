import assert from 'node:assert/strict';
import test from 'node:test';
import { encodeSegments, decodeSegments } from '@cocreate/coson';
import { sendSocketSegments, receiveSocketSegment, releaseSocketSegments } from '../src/core/transport.js';
import { createSegments } from '../src/core/segments.js';

function captureSocket() {
    const frames = [];
    return {
        frames,
        socket: { readyState: 1, bufferedAmount: 0, send(data, _options, callback) { frames.push(data); callback?.(); } }
    };
}

function receiveCaptured(frames) {
    const state = {};
    let result;
    for (const frame of frames)
        result = receiveSocketSegment(state, frame, typeof frame !== 'string') || result;
    if (result) releaseSocketSegments(state, result);
    return result;
}

test('Socket preserves CoSON versions 3, 4, and 5 through segmented transport', async () => {
    const values = [
        { value: 'plain JSON' },
        { value: new Date(1234) },
        { value: new Uint8Array([4, 5, 6]) }
    ];

    for (const value of values) {
        const encoded = encodeSegments(value);
        assert.ok([3, 4, 5].includes(encoded.version));
        const { socket, frames } = captureSocket();
        await sendSocketSegments(socket, encoded);
        const envelope = JSON.parse(frames[0]);

        assert.equal(envelope.$cosonSegments, 1);
        assert.equal(envelope.version, encoded.version);
        const reconstructed = receiveCaptured(frames);
        assert.equal(reconstructed.version, encoded.version);
        assert.deepEqual(decodeSegments(reconstructed, { operators: true }), value);
    }
});

test('historical envelopes without CoSON version remain unversioned and readable', () => {
    const jsonEnvelope = {
        $cosonSegments: 1, messageId: 101, flags: 0, index: null, binaryIds: [], value: { text: 'legacy' }
    };
    const json = receiveSocketSegment({}, JSON.stringify(jsonEnvelope), false);
    assert.equal(Object.hasOwn(json, 'version'), false);
    assert.deepEqual(decodeSegments(json, { operators: true }), { text: 'legacy' });

    const binaryEnvelope = {
        $cosonSegments: 1,
        messageId: 102,
        flags: 1,
        index: null,
        binaryIds: [103],
        value: { data: { $binary: [0, 2] } }
    };
    const state = {};
    assert.equal(receiveSocketSegment(state, JSON.stringify(binaryEnvelope), false), null);
    const chunk = [...createSegments(new Uint8Array([8, 9]), 64 * 1024, { id: 103 })][0];
    const reconstructed = receiveSocketSegment(state, chunk, true);
    assert.equal(Object.hasOwn(reconstructed, 'version'), false);
    assert.deepEqual([...decodeSegments(reconstructed, { operators: true }).data], [8, 9]);
    releaseSocketSegments(state, reconstructed);
});

test('legacy binary references remain readable with CoSON versions 3 and 4', async () => {
    const legacy3 = {
        version: 3,
        flags: 1,
        index: null,
        json: '{"data":{"$binary":[0,2]}}',
        binaries: [new Uint8Array([8, 9])]
    };
    const normalized = encodeSegments({ data: new Uint8Array([8, 9]) });
    const legacy4 = {
        ...normalized,
        version: 4,
        json: normalized.json.replace('"$binary":0', '"$binary":[0,2]')
    };

    for (const value of [legacy3, legacy4]) {
        const { socket, frames } = captureSocket();
        await sendSocketSegments(socket, value);
        const envelope = JSON.parse(frames[0]);
        assert.equal(envelope.version, value.version);
        const reconstructed = receiveCaptured(frames);
        assert.equal(reconstructed.version, value.version);
        assert.deepEqual([...decodeSegments(reconstructed, { operators: true }).data], [8, 9]);
    }
});

test('Socket passes version/reference mismatches to CoSON validation', () => {
    for (const [version, reference] of [[3, 0], [5, [0, 2]]]) {
        const state = {};
        const envelope = {
            $cosonSegments: 1,
            version,
            messageId: 201 + version,
            flags: 1,
            index: null,
            binaryIds: [301 + version],
            value: { data: { $binary: reference } }
        };
        assert.equal(receiveSocketSegment(state, JSON.stringify(envelope), false), null);
        const chunk = [...createSegments(new Uint8Array([1]), 64 * 1024, { id: 301 + version })][0];
        const reconstructed = receiveSocketSegment(state, chunk, true);
        try {
            assert.throws(
                () => decodeSegments(reconstructed, { operators: true }),
                /invalid binary reference for frame version/
            );
        } finally { releaseSocketSegments(state, reconstructed); }
    }
});
