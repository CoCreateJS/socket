const MAGIC = new Uint8Array([0x43, 0x43, 0x53, 0x31]); // CCS1
const SINGLE = 0;
const CHUNK = 1;
const HEADER_SIZE = 25;
const MAX_TRANSFER_SIZE = 256 * 1024 * 1024;
const MAX_BUFFERED_SIZE = 512 * 1024 * 1024;
const MAX_CONCURRENT_TRANSFERS = 16;
const TRANSFER_TIMEOUT = 60_000;
let nextTransferId = 1;

export const DEFAULT_SEGMENT_SIZE = 64 * 1024;
export const DEFAULT_FRAME_SIZE = DEFAULT_SEGMENT_SIZE;

export function toUint8Array(value) {
    if (value instanceof Uint8Array) return value;
    if (value instanceof ArrayBuffer) return new Uint8Array(value);
    if (ArrayBuffer.isView(value)) {
        return new Uint8Array(value.buffer, value.byteOffset, value.byteLength);
    }
    throw new TypeError("Segment payload must be binary");
}

export function isBlobPayload(value) {
    return typeof Blob !== 'undefined' && value instanceof Blob;
}

/** Return a supported section's byte size without reading or copying its contents. */
export function getSegmentPayloadSize(value, { allowBlob = false } = {}) {
    let size;
    if (value instanceof ArrayBuffer || ArrayBuffer.isView(value)) size = value.byteLength;
    else if (allowBlob && isBlobPayload(value)) size = value.size;
    else throw new TypeError("Segment payload must be binary");

    if (!Number.isSafeInteger(size) || size < 0) {
        throw new RangeError("Invalid segment payload size");
    }
    if (size > MAX_TRANSFER_SIZE) {
        throw new RangeError(`Segment transfer exceeds ${MAX_TRANSFER_SIZE} bytes`);
    }
    return size;
}

function* segmentRanges(payloadSize, segmentSize) {
    if (payloadSize <= segmentSize) {
        yield { type: SINGLE, offset: 0, length: payloadSize, total: payloadSize };
        return;
    }
    for (let offset = 0; offset < payloadSize; offset += segmentSize) {
        yield { type: CHUNK, offset, length: Math.min(segmentSize, payloadSize - offset), total: payloadSize };
    }
}

function resolveSegmentId(options) {
    const requestedId = options?.id;
    if (requestedId !== undefined && (!Number.isInteger(requestedId) || requestedId <= 0 || requestedId > 0xffffffff)) {
        throw new RangeError("Segment id must be a nonzero uint32");
    }
    return requestedId;
}

export function validateSegmentSize(segmentSize) {
    if (!Number.isSafeInteger(segmentSize) || segmentSize <= 0) {
        throw new RangeError("segmentSize must be a positive safe integer");
    }
    return segmentSize;
}

function frame(payload, type, id = 0, offset = 0, total = payload.byteLength) {
    const result = new Uint8Array(HEADER_SIZE + payload.byteLength);
    result.set(MAGIC);
    result[4] = type;
    const view = new DataView(result.buffer);
    view.setUint32(5, id);
    view.setBigUint64(9, BigInt(offset));
    view.setBigUint64(17, BigInt(total));
    result.set(payload, HEADER_SIZE);
    return result;
}

function segmentIdFromFrame(value) {
    const bytes = toUint8Array(value);
    if (bytes.byteLength < HEADER_SIZE || !MAGIC.every((byte, i) => bytes[i] === byte)) return null;
    return new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength).getUint32(5);
}

/** Create ordered segments from a byte payload. Small payloads pass through unchanged. */
export function createSegmentId() {
    const id = nextTransferId++ >>> 0;
    if (nextTransferId > 0xffffffff) nextTransferId = 1;
    return id || createSegmentId();
}

/** Allocate a message identity and identities for its binary segments. */
export function createSegmentManifest(segments) {
    if (!Array.isArray(segments) || segments.length > 1024) {
        throw new TypeError('Segments must be an array with at most 1024 entries');
    }
    return {
        messageId: createSegmentId(),
        segmentIds: segments.map(() => createSegmentId())
    };
}

export function* createSegments(payload, segmentSize = DEFAULT_SEGMENT_SIZE, options = {}) {
    const payloadSize = getSegmentPayloadSize(payload);
    payload = toUint8Array(payload);
    validateSegmentSize(segmentSize);
    const requestedId = resolveSegmentId(options);
    if (payloadSize <= segmentSize && requestedId === undefined) {
        yield payload;
        return;
    }

    const id = requestedId ?? createSegmentId();
    for (const range of segmentRanges(payloadSize, segmentSize)) {
        yield frame(
            payload.subarray(range.offset, range.offset + range.length),
            range.type,
            id,
            range.offset,
            range.total
        );
    }
}

/** Create the same CCS1 frames as createSegments while reading one Blob slice at a time. */
export async function* createBlobSegments(payload, segmentSize = DEFAULT_SEGMENT_SIZE, options = {}) {
    const payloadSize = getSegmentPayloadSize(payload, { allowBlob: true });
    if (!isBlobPayload(payload)) throw new TypeError("Segment payload must be a Blob or File");
    validateSegmentSize(segmentSize);
    const requestedId = resolveSegmentId(options);
    if (payloadSize <= segmentSize && requestedId === undefined) {
        yield new Uint8Array(await payload.slice(0, payloadSize).arrayBuffer());
        return;
    }

    const id = requestedId ?? createSegmentId();
    for (const range of segmentRanges(payloadSize, segmentSize)) {
        let bytes = new Uint8Array(await payload.slice(range.offset, range.offset + range.length).arrayBuffer());
        const segment = frame(bytes, range.type, id, range.offset, range.total);
        bytes = null;
        yield segment;
    }
}

// Compatibility name for callers using the previous framing terminology.
export const createFrames = createSegments;

/** Reconstruct complete byte payloads from direct messages or ordered CCS1 frames. */
export class SegmentReceiver {
    constructor() {
        this.transfers = new Map();
        this.leases = new WeakMap();
        this.bufferedBytes = 0;
    }

    clear() {
        for (const transfer of this.transfers.values()) clearTimeout(transfer.timeout);
        this.transfers.clear();
        this.leases = new WeakMap();
        this.bufferedBytes = 0;
    }

    push(value) {
        const bytes = toUint8Array(value);
        if (bytes.byteLength < HEADER_SIZE || !MAGIC.every((byte, i) => bytes[i] === byte)) {
            if (!bytes.byteLength || bytes.byteLength > MAX_TRANSFER_SIZE ||
                this.bufferedBytes + bytes.byteLength > MAX_BUFFERED_SIZE) {
                throw new RangeError("Invalid or oversized segment payload");
            }
            this.bufferedBytes += bytes.byteLength;
            this.leases.set(bytes, bytes.byteLength);
            return bytes;
        }
        const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
        const type = bytes[4];
        const id = view.getUint32(5);
        const offset = Number(view.getBigUint64(9));
        const total = Number(view.getBigUint64(17));
        const data = bytes.subarray(HEADER_SIZE);

        if (!Number.isSafeInteger(total) || total > MAX_TRANSFER_SIZE ||
            !Number.isSafeInteger(offset) || offset + data.byteLength > total) {
            throw new RangeError("Invalid segment transfer bounds");
        }
        if (type === SINGLE) {
            if (offset || total !== data.byteLength) throw new TypeError("Invalid single segment frame");
            if (this.bufferedBytes + total > MAX_BUFFERED_SIZE) {
                throw new RangeError("Segment aggregate buffer capacity exceeded");
            }
            this.bufferedBytes += total;
            this.leases.set(data, total);
            return data;
        }
        if (type !== CHUNK || total === 0) throw new TypeError("Invalid segment frame type");

        let transfer = this.transfers.get(id);
        if (!transfer) {
            if (offset !== 0 || this.transfers.size >= MAX_CONCURRENT_TRANSFERS ||
                this.bufferedBytes + total > MAX_BUFFERED_SIZE) {
                throw new RangeError("Segment capacity exceeded or first frame missing");
            }
            transfer = { total, buffer: new Uint8Array(total), received: 0, timeout: null };
            transfer.timeout = setTimeout(() => this.delete(id), TRANSFER_TIMEOUT);
            this.transfers.set(id, transfer);
            this.bufferedBytes += total;
        }
        if (transfer.total !== total || offset !== transfer.received) {
            this.delete(id);
            throw new TypeError("Segments are invalid, duplicated, or out of order");
        }
        transfer.buffer.set(data, offset);
        transfer.received += data.byteLength;
        if (transfer.received < total) return null;
        if (transfer.received !== total) {
            this.delete(id);
            throw new TypeError("Segment transfer length mismatch");
        }
        const result = transfer.buffer;
        clearTimeout(transfer.timeout);
        this.transfers.delete(id);
        this.leases.set(result, transfer.total);
        return result;
    }

    /** Push a frame and retain its transfer id with the reconstructed payload. */
    pushSegment(value) {
        const bytes = toUint8Array(value);
        const framed = bytes.byteLength >= HEADER_SIZE && MAGIC.every((byte, i) => bytes[i] === byte);
        const id = framed ? new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength).getUint32(5) : null;
        const payload = this.push(bytes);
        return payload ? { id, payload } : null;
    }

    release(payload) {
        const size = this.leases.get(payload);
        if (size === undefined) return;
        this.leases.delete(payload);
        this.bufferedBytes -= size;
    }

    delete(id) {
        const transfer = this.transfers.get(id);
        if (!transfer) return;
        clearTimeout(transfer.timeout);
        this.transfers.delete(id);
        this.bufferedBytes -= transfer.total;
    }
}

/** Pair independently received segment payloads with their message descriptions. */
export class SegmentAssembler {
    constructor() {
        this.receiver = new SegmentReceiver();
        this.messages = new Map();
        this.payloads = new Map();
        this.expirationTimer = null;
    }

    addMessage(message, {
        id = message?.messageId,
        segmentIds = message?.segmentIds ?? message?.binaryIds
    } = {}) {
        if (!message || typeof message !== 'object' || Array.isArray(message) ||
            !Number.isInteger(id) || id <= 0 || id > 0xffffffff ||
            !Array.isArray(segmentIds) || segmentIds.length > 1024 ||
            segmentIds.some(segmentId => !Number.isInteger(segmentId) || segmentId <= 0 || segmentId > 0xffffffff) ||
            new Set(segmentIds).size !== segmentIds.length) {
            throw new TypeError('Invalid segment message description');
        }
        if (this.messages.has(id)) throw new TypeError('Duplicate segment message id');
        if (this.messages.size >= 64) throw new RangeError('Too many pending segment messages');
        for (const entry of this.messages.values()) {
            if (segmentIds.some(segmentId => entry.segmentIds.includes(segmentId))) {
                throw new TypeError('Segment id is already owned by another pending message');
            }
        }
        if (segmentIds.some(segmentId => {
            const section = this.payloads.get(segmentId);
            return section?.messageId !== undefined;
        })) throw new TypeError('Segment id is already owned by another message');
        const entry = { id, message, segmentIds, segments: new Array(segmentIds.length).fill(null), lastActivity: Date.now() };
        this.messages.set(id, entry);
        for (const segmentId of segmentIds) {
            const section = this.payloads.get(segmentId);
            if (section) section.messageId = id;
        }
        this.#touchMessage(entry, entry.lastActivity);
        const complete = this.resolve();
        this.#scheduleExpiration();
        return complete;
    }

    push(value) {
        const complete = this.receiver.pushSegment(value);
        if (!complete) {
            const id = segmentIdFromFrame(value);
            if (id !== null) {
                this.#touchSegment(id, Date.now());
                this.#scheduleExpiration();
            }
            return null;
        }
        if (complete.id == null) return { legacy: complete.payload };
        if (this.payloads.has(complete.id)) {
            this.receiver.release(complete.payload);
            throw new TypeError('Duplicate segment id');
        }
        const now = Date.now();
        this.payloads.set(complete.id, { payload: complete.payload, lastActivity: now });
        this.#touchSegment(complete.id, now);
        const message = this.resolve();
        this.#scheduleExpiration();
        return message;
    }

    resolve() {
        for (const [messageId, entry] of this.messages) {
            const ready = entry.segmentIds.every((id, index) => {
                const section = this.payloads.get(id);
                if (!section) return false;
                entry.segments[index] = section.payload;
                return true;
            });
            if (ready) {
                this.messages.delete(messageId);
                return { messageId, message: entry.message, segments: entry.segments };
            }
        }
        return null;
    }

    release(message) {
        if (message?.legacy) this.receiver.release(message.legacy);
        for (const bytes of message?.segments || []) {
            this.receiver.release(bytes);
            for (const [id, section] of this.payloads) {
                if (section.payload === bytes) this.payloads.delete(id);
            }
        }
        this.#scheduleExpiration();
    }

    clear() {
        clearTimeout(this.expirationTimer);
        this.expirationTimer = null;
        for (const section of this.payloads.values()) this.receiver.release(section.payload);
        this.payloads.clear();
        this.messages.clear();
        this.receiver.clear();
    }

    #touchMessage(entry, now) {
        entry.lastActivity = now;
        for (const id of entry.segmentIds) {
            const section = this.payloads.get(id);
            if (section) {
                section.messageId = entry.id;
                section.lastActivity = now;
            }
        }
    }

    #touchSegment(id, now) {
        for (const entry of this.messages.values()) {
            if (entry.segmentIds.includes(id)) this.#touchMessage(entry, now);
        }
    }

    #isReferenced(id) {
        for (const entry of this.messages.values()) if (entry.segmentIds.includes(id)) return true;
        return false;
    }

    #removeMessage(id, entry) {
        this.messages.delete(id);
        for (const segmentId of entry.segmentIds) {
            if (this.#isReferenced(segmentId)) continue;
            const section = this.payloads.get(segmentId);
            if (section) {
                this.payloads.delete(segmentId);
                this.receiver.release(section.payload);
            }
            this.receiver.delete(segmentId);
        }
    }

    #expire() {
        this.expirationTimer = null;
        const now = Date.now();
        for (const [id, entry] of this.messages) {
            if (now - entry.lastActivity >= TRANSFER_TIMEOUT) this.#removeMessage(id, entry);
        }
        for (const [id, section] of this.payloads) {
            if (now - section.lastActivity >= TRANSFER_TIMEOUT && !this.#isReferenced(id)) {
                this.payloads.delete(id);
                this.receiver.release(section.payload);
            }
        }
        this.#scheduleExpiration();
    }

    #scheduleExpiration() {
        clearTimeout(this.expirationTimer);
        this.expirationTimer = null;
        let expiresAt = Infinity;
        for (const entry of this.messages.values()) expiresAt = Math.min(expiresAt, entry.lastActivity + TRANSFER_TIMEOUT);
        for (const section of this.payloads.values()) expiresAt = Math.min(expiresAt, section.lastActivity + TRANSFER_TIMEOUT);
        if (expiresAt !== Infinity) {
            this.expirationTimer = setTimeout(() => this.#expire(), Math.max(0, expiresAt - Date.now()));
        }
    }
}

export { SegmentReceiver as BinaryReceiver };
