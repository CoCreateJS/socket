import config from '@cocreate/config';
import { encodeSegments } from '@cocreate/coson';
import { createSegments, createSegmentManifest, SegmentAssembler } from './segments.js';

export function getSocketFrameSize(value = config.get('socket.chunkSize')) {
    const kib = Number(value ?? 64);
    if (!Number.isInteger(kib) || kib < 16 || kib > 1024) {
        throw new RangeError('socket.chunkSize must be an integer from 16 to 1024 KiB');
    }
    return kib * 1024;
}

async function sendMessage(socket, data, frameSize) {
    while ((socket.bufferedAmount || 0) > Math.max(frameSize * 2, 128 * 1024))
        await new Promise(resolve => setTimeout(resolve, 10));
    await new Promise((resolve, reject) => {
        try {
            if (socket.send.length >= 3) socket.send(data, {}, error => error ? reject(error) : resolve());
            else if (socket.send.length === 2) socket.send(data, error => error ? reject(error) : resolve());
            else { socket.send(data); resolve(); }
        } catch (error) { reject(error); }
    });
}

/** Send a CoSON envelope and its independently framed binary sections over a WebSocket. */
export async function sendSocketSegments(socket, segments, options = {}) {
    const frameSize = options.frameSize ?? getSocketFrameSize();
    const manifest = createSegmentManifest(segments.binaries);
    const { messageId } = manifest;
    const binaryIds = manifest.segmentIds;
    const index = segments.index ? new TextDecoder().decode(segments.index) : null;
    const envelope = JSON.stringify({
        $cosonSegments: 1,
        messageId,
        flags: segments.flags,
        index,
        binaryIds,
        value: JSON.parse(segments.json)
    });
    await sendMessage(socket, envelope, frameSize);
    let sent = envelope.length;
    for (let i = 0; i < segments.binaries.length; i++) {
        for (const segment of createSegments(segments.binaries[i], frameSize, { id: binaryIds[i] })) {
            await sendMessage(socket, segment, frameSize);
            sent += segment.byteLength;
        }
    }
    return sent;
}

/** Adapt WebSocket messages to the shared segment assembler and CoSON decoder input. */
export function receiveSocketSegment(state, data, isBinary) {
    state.segmentAssembler ||= new SegmentAssembler();
    if (isBinary) {
        const complete = state.segmentAssembler.push(data);
        return complete?.legacy ? complete : toCoSONSegments(complete);
    }

    const envelope = JSON.parse(typeof data === 'string' ? data : new TextDecoder().decode(data));
    if (!envelope || envelope.$cosonSegments !== 1 || !Array.isArray(envelope.binaryIds))
        throw new TypeError('Invalid CoSON socket envelope');
    return toCoSONSegments(state.segmentAssembler.addMessage(envelope));
}

function toCoSONSegments(complete) {
    if (!complete) return null;
    const envelope = complete.message;
    const result = {
        messageId: complete.messageId,
        json: JSON.stringify(envelope.value),
        flags: envelope.flags,
        index: envelope.index == null ? null : new TextEncoder().encode(envelope.index),
        binaries: complete.segments
    };
    Object.defineProperty(result, 'segmentLease', { value: complete });
    return result;
}

export function releaseSocketSegments(state, segments) {
    state.segmentAssembler?.release(segments?.segmentLease || segments);
}

export function clearSocketSegments(state) {
    state?.segmentAssembler?.clear();
    if (state) delete state.segmentAssembler;
}

/** Write one envelope to an open physical socket; report transport failure. */
export async function safeSend(socket, payload, options = { operators: false }, chunkSize) {
    try {
        if (!socket || socket.readyState !== 1) return false;
        const frameSize = getSocketFrameSize(chunkSize);
        if (typeof socket.sendEnvelope === 'function')
            return await socket.sendEnvelope(payload, { ...options, frameSize });
        return await sendSocketSegments(socket, encodeSegments(payload, options), { frameSize });
    } catch (error) {
        console.error('[@cocreate/socket] Error safely writing to socket:', error);
        return false;
    }
}
