import config from '@cocreate/config';
import { createFrames, createSegmentId, SegmentReceiver } from '@cocreate/utils/segments';

export function getSocketFrameSize() {
    const kib = Number(config.get('socket.chunkSize') ?? 64);
    if (!Number.isInteger(kib) || kib < 16 || kib > 1024) {
        throw new RangeError('socket.chunkSize must be an integer from 16 to 1024 KiB');
    }
    return kib * 1024;
}

async function sendMessage(socket, data) {
    while ((socket.bufferedAmount || 0) > Math.max(getSocketFrameSize() * 2, 128 * 1024))
        await new Promise(resolve => setTimeout(resolve, 10));
    await new Promise((resolve, reject) => {
        try {
            if (socket.send.length >= 3) socket.send(data, {}, error => error ? reject(error) : resolve());
            else if (socket.send.length === 2) socket.send(data, error => error ? reject(error) : resolve());
            else { socket.send(data); resolve(); }
        } catch (error) { reject(error); }
    });
}

/** Send readable CoSON JSON followed by independently framed native binary messages. */
export async function sendSocketSegments(socket, segments) {
    const messageId = createSegmentId();
    const binaryIds = segments.binaries.map(() => createSegmentId());
    const index = segments.index ? new TextDecoder().decode(segments.index) : null;
    const envelope = JSON.stringify({
        $cosonSegments: 1,
        messageId,
        flags: segments.flags,
        index,
        binaryIds,
        value: JSON.parse(segments.json)
    });
    await sendMessage(socket, envelope);
    const frameSize = getSocketFrameSize();
    let sent = envelope.length;
    for (let i = 0; i < segments.binaries.length; i++) {
        for (const frame of createFrames(segments.binaries[i], frameSize, { id: binaryIds[i] })) {
            await sendMessage(socket, frame);
            sent += frame.byteLength;
        }
    }
    return sent;
}

/** Collect text envelopes and identified binary frames, supporting overlapping messages. */
export function receiveSocketSegment(state, data, isBinary) {
    state.segmentReceiver ||= new SegmentReceiver();
    state.segmentMessages ||= new Map();
    state.segmentPayloads ||= new Map();
    if (isBinary) {
        const complete = state.segmentReceiver.pushSegment(data);
        if (!complete) return null;
        if (complete.id == null) {
            return { legacy: complete.payload };
        }
        state.segmentPayloads.set(complete.id, complete.payload);
        return resolveSocketSegment(state);
    }

    const envelope = JSON.parse(typeof data === 'string' ? data : new TextDecoder().decode(data));
    if (!envelope || envelope.$cosonSegments !== 1 || !Array.isArray(envelope.binaryIds))
        throw new TypeError('Invalid CoSON socket envelope');
    if (!Number.isInteger(envelope.messageId) || envelope.messageId <= 0 || envelope.messageId > 0xffffffff ||
        envelope.binaryIds.length > 1024 || envelope.binaryIds.some(id => !Number.isInteger(id) || id <= 0 || id > 0xffffffff) ||
        new Set(envelope.binaryIds).size !== envelope.binaryIds.length)
        throw new TypeError('Invalid CoSON socket segment identities');
    if (state.segmentMessages.size >= 64)
        throw new RangeError('Too many pending CoSON socket messages');
    const entry = { envelope, binaries: new Array(envelope.binaryIds.length).fill(null) };
    const key = envelope.messageId;
    if (key == null || state.segmentMessages.has(key)) throw new TypeError('Invalid CoSON socket message id');
    state.segmentMessages.set(key, entry);
    const resolved = resolveSocketSegment(state);
    return resolved;
}

function resolveSocketSegment(state) {
    for (const [key, entry] of state.segmentMessages) {
        for (let i = 0; i < entry.envelope.binaryIds.length; i++) {
            const id = entry.envelope.binaryIds[i];
            if (state.segmentPayloads.has(id)) entry.binaries[i] = state.segmentPayloads.get(id);
        }
        if (entry.binaries.every(Boolean)) {
            state.segmentMessages.delete(key);
            return {
                messageId: key,
                json: JSON.stringify(entry.envelope.value),
                flags: entry.envelope.flags,
                index: entry.envelope.index == null ? null : new TextEncoder().encode(entry.envelope.index),
                binaries: entry.binaries
            };
        }
    }
    return null;
}

export function releaseSocketSegments(state, segments) {
    if (segments?.legacy) state.segmentReceiver?.release(segments.legacy);
    for (const bytes of segments?.binaries || []) {
        state.segmentReceiver?.release(bytes);
        for (const [id, payload] of state.segmentPayloads || [])
            if (payload === bytes) state.segmentPayloads.delete(id);
    }
}

export function clearSocketSegments(state) {
    if (!state) return;
    for (const bytes of state.segmentPayloads?.values() || [])
        state.segmentReceiver?.release(bytes);
    state.segmentPayloads?.clear();
    state.segmentMessages?.clear();
    state.segmentReceiver?.clear();
}
