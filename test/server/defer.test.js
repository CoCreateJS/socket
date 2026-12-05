import { test } from 'node:test';
import assert from 'node:assert/strict';
import { SocketServer } from '../../src/server/index.js';
import { encodeSegments, decodeSegments } from '@cocreate/coson';
import { receiveSocketSegment, releaseSocketSegments, sendSocketSegments } from '../../src/transport.js';

test('server defers app messages at the configured memory threshold and resumes below off', async () => {
    const processed = [];
    const manager = Object.create(SocketServer.prototype);
    Object.assign(manager, {
        deferConfig: { memory: { on: 85, off: 80 }, duration: 3000 },
        isDeferActive: false,
        server: { config: { get: () => undefined }, usage: { send() {} } },
        Message: async (_socket, data) => processed.push(data)
    });
    const responses = [];
    const responseReceiver = {};
    const socket = {
        readyState: 1,
        organizationId: 'org',
        send(data, _options, callback) {
            responses.push(data);
            callback?.();
        }
    };
    const sendRequest = async uuid => {
        const frames = [];
        const sender = {
            bufferedAmount: 0,
            send(data, _options, callback) { frames.push(data); callback?.(); }
        };
        await sendSocketSegments(sender, encodeSegments({ execute: 'db.object.read', uuid }, { operators: false }));
        for (const frame of frames) await manager.onMessage(socket, frame, typeof frame !== 'string');
    };

    manager.updateDeferState({ memory: { min: 84, max: 86 } });
    await sendRequest('deferred-request');
    assert.equal(processed.length, 0);
    let response;
    for (const frame of responses) {
        const complete = receiveSocketSegment(responseReceiver, frame, typeof frame !== 'string');
        if (complete) {
            response = decodeSegments(complete, { operators: false });
            releaseSocketSegments(responseReceiver, complete);
        }
    }
    assert.equal(response.execute, 'defer');
    assert.equal(response.duration, 3000);
    assert.equal(response.uuid, 'deferred-request');

    responses.length = 0;
    manager.updateDeferState({ memory: { min: 79, max: 79 } });
    assert.equal(manager.isDeferActive, false);
    await sendRequest('resumed-request');
    assert.equal(processed.length, 1);
    assert.equal(processed[0].uuid, 'resumed-request');
});
