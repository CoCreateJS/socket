import config from '@cocreate/config';
import { createSegments, createBlobSegments, createSegmentManifest, getSegmentPayloadSize, isBlobPayload, validateSegmentSize, SegmentAssembler } from './segments.js';

export function getSocketFrameSize(value = config.get('socket.frameSize')) {
    const kib = Number(value ?? 64);
    if (!Number.isInteger(kib) || kib < 16 || kib > 1024) {
        throw new RangeError('socket.frameSize must be an integer from 16 to 1024 KiB');
    }
    return kib * 1024;
}

function utf8ByteLength(value) {
    const nativeByteLength = globalThis.Buffer?.byteLength;
    if (typeof nativeByteLength === 'function') return nativeByteLength(value, 'utf8');
    let byteLength = 0;
    for (let index = 0; index < value.length; index++) {
        const code = value.charCodeAt(index);
        if (code <= 0x7f) byteLength++;
        else if (code <= 0x7ff) byteLength += 2;
        else if (code >= 0xd800 && code <= 0xdbff && index + 1 < value.length &&
            value.charCodeAt(index + 1) >= 0xdc00 && value.charCodeAt(index + 1) <= 0xdfff) {
            byteLength += 4;
            index++;
        } else byteLength += 3;
    }
    return byteLength;
}

function waitForSocketCapacity(socket, frameSize, deadline = Infinity) {
    const limit = Math.max(frameSize * 2, 128 * 1024);
    checkSocketWrite(socket, deadline);
    if ((socket.bufferedAmount || 0) <= limit) return null;
    return (async () => {
        while ((socket.bufferedAmount || 0) > limit) {
            checkSocketWrite(socket, deadline);
            await new Promise(resolve => setTimeout(resolve, Math.min(10, deadline - Date.now())));
        }
        checkSocketWrite(socket, deadline);
    })();
}

async function sendMessage(socket, data, frameSize, deadline = Infinity) {
    const capacity = waitForSocketCapacity(socket, frameSize, deadline);
    if (capacity) await capacity;
    await new Promise((resolve, reject) => {
        let timer;
        const finish = error => {
            clearTimeout(timer);
            if (error) reject(error);
            else resolve();
        };
        if (Number.isFinite(deadline)) timer = setTimeout(() => finish(new Error('Socket write deadline exceeded')), Math.max(0, deadline - Date.now()));
        try {
            if (socket.send.length >= 3) socket.send(data, {}, finish);
            else if (socket.send.length === 2) socket.send(data, finish);
            else { socket.send(data); finish(); }
        } catch (error) { finish(error); }
    });
}

function checkSocketWrite(socket, deadline) {
    if (socket.readyState !== undefined && socket.readyState !== 1) throw new Error('Socket is not open');
    if (Date.now() >= deadline) throw new Error('Socket write deadline exceeded');
}

/** Send a CoSON envelope and its independently framed binary sections over a WebSocket. */
export async function sendSocketSegments(socket, segments, options = {}) {
    const frameSize = options.frameSize ?? getSocketFrameSize();
    validateSegmentSize(frameSize);
    const manifest = createSegmentManifest(segments.binaries);
    for (const section of segments.binaries) getSegmentPayloadSize(section, { allowBlob: true });
    const { messageId } = manifest;
    const binaryIds = manifest.segmentIds;
    const index = segments.index ? new TextDecoder().decode(segments.index) : null;
    const envelope = JSON.stringify({
        $cosonSegments: 1,
        ...(segments.version === undefined ? {} : { version: segments.version }),
        messageId,
        flags: segments.flags,
        index,
        binaryIds,
        value: JSON.parse(segments.json)
    });
    const envelopeBytes = utf8ByteLength(envelope);
    await sendMessage(socket, envelope, frameSize, options.deadline);
    let sent = envelopeBytes;
    for (let i = 0; i < segments.binaries.length; i++) {
        const section = segments.binaries[i];
        if (isBlobPayload(section)) {
            const frames = createBlobSegments(section, frameSize, { id: binaryIds[i] })[Symbol.asyncIterator]();
            while (true) {
                const capacity = waitForSocketCapacity(socket, frameSize, options.deadline);
                if (capacity) await capacity;
                const next = await frames.next();
                if (next.done) break;
                await sendMessage(socket, next.value, frameSize, options.deadline);
                sent += next.value.byteLength;
            }
        } else {
            for (const segment of createSegments(section, frameSize, { id: binaryIds[i] })) {
                await sendMessage(socket, segment, frameSize, options.deadline);
                sent += segment.byteLength;
            }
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
        ...(envelope.version === undefined ? {} : { version: envelope.version }),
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
