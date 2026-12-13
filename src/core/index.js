import { EventEmitter } from 'node:events';
import { randomBytes, createHash } from 'node:crypto';
import { isUtf8 } from 'node:buffer';
import { request as httpRequest, createServer } from 'node:http';
import { request as httpsRequest } from 'node:https';
import { connect as http2Connect } from 'node:http2';
import { URL } from 'node:url';
import { encodeSegments, decode, decodeSegments } from '@cocreate/coson';
import {
    sendSocketSegments,
    receiveSocketSegment,
    releaseSocketSegments,
    clearSocketSegments
} from './transport.js';

const GUID = '258EAFA5-E914-47DA-95CA-C5AB0DC85B11';
const acceptFor = key => createHash('sha1').update(key + GUID).digest('base64');
const eventObject = (type, values = {}) => ({ type, target: null, ...values });

function callHandler(target, name, event) {
    const handler = target[name];
    if (typeof handler === 'function') handler.call(target, event);
}

const validCode = n => Number.isInteger(n) &&
    ((n >= 1000 && n <= 1014 && ![1004,1005,1006].includes(n)) || (n >= 3000 && n <= 4999));
export class WebSocket extends EventEmitter {
    static CONNECTING = 0; static OPEN = 1; static CLOSING = 2; static CLOSED = 3;
    constructor(streamOrUrl, protocolsOrOptions = {}, maybeOptions = {}) {
        super();
        const isStream = streamOrUrl && typeof streamOrUrl.on === 'function' && typeof streamOrUrl.write === 'function';
        const options = isStream ? protocolsOrOptions : maybeOptions;
        this.client = isStream ? Boolean(options.client) : true;
        this.maxPayload = options.maxPayload ?? 16 * 1024 * 1024;
        this.closeTimeout = options.closeTimeout ?? 5000;
        this.readyState = isStream ? WebSocket.OPEN : WebSocket.CONNECTING;
        this.url = isStream ? undefined : String(streamOrUrl);
        this.protocol = '';
        this.binaryType = 'nodebuffer';
        this.stream = isStream ? streamOrUrl : null;
        this.buffer = Buffer.alloc(0); this.fragments = []; this.length = 0; this.opcode = 0;
        this.closeCode = 1006; this.closeReason = Buffer.alloc(0);
        if (isStream) this.attach(streamOrUrl, options.head);
        else this.connect(streamOrUrl, protocolsOrOptions, options);
    }
    attach(stream, head) {
        this.stream = stream;
        stream.on('data', chunk => this.receive(chunk));
        stream.on('error', error => { this.dispatch('error', { error, message: error.message }); this.terminate(); });
        stream.on('end', () => { if (!stream.destroyed) stream.end(); });
        stream.on('close', () => {
            clearTimeout(this.timer); clearInterval(this.heartbeat);
            clearSocketSegments(this);
            this.readyState = WebSocket.CLOSED;
            const reason = Buffer.isBuffer(this.closeReason) ? this.closeReason.toString() : String(this.closeReason || '');
            const event = eventObject('close', { code: this.closeCode, reason, wasClean: this.closeCode !== 1006 });
            this.emit('close', this.closeCode, reason); callHandler(this, 'onclose', event);
        });
        if (this.readyState !== WebSocket.CLOSED) {
            this.readyState = WebSocket.OPEN;
            this.dispatch('open');
        }
        if (head?.length) queueMicrotask(() => this.receive(head));
    }
    dispatch(type, values = {}) {
        const event = eventObject(type, values); event.target = this;
        if (type === 'message') {
            this.emit('message', values.data, values.isBinary);
            callHandler(this, 'onmessage', eventObject(type, {
                data: values.isBinary ? values.data : values.data.toString('utf8'),
                isBinary: values.isBinary,
                target: this
            }));
        } else {
            if (type !== 'error' || this.listenerCount('error')) this.emit(type, event);
            callHandler(this, `on${type}`, event);
        }
        return event;
    }
    connect(address, protocols = {}, options = {}) {
        let url;
        try {
            url = new URL(address);
            if (!['ws:', 'wss:'].includes(url.protocol)) throw new TypeError('WebSocket URL must use ws: or wss:');
        } catch (error) { queueMicrotask(() => this.dispatch('error', { error, message: error.message })); return; }
        const protocolList = Array.isArray(protocols) ? protocols : (typeof protocols === 'string' && protocols ? [protocols] : []);
        if (url.protocol === 'wss:' && options.http2 !== false) {
            this.connectHttp2(url, protocolList, options);
            return;
        }
        this.connectHttp1(url, protocolList, options);
    }
    connectHttp2(url, protocolList, options) {
        const authority = url.host;
        const session = http2Connect(`https://${authority}`, {
            rejectUnauthorized: options.rejectUnauthorized,
            ca: options.ca,
            cert: options.cert,
            key: options.key,
            servername: options.servername || url.hostname,
            settings: { enableConnectProtocol: true }
        });
        this.session = session;
        let settled = false;
        const fallback = () => {
            if (settled || this.readyState !== WebSocket.CONNECTING) return;
            settled = true;
            session.close();
            this.session = null;
            this.connectHttp1(url, protocolList, options);
        };
        const fail = error => {
            if (settled || this.readyState !== WebSocket.CONNECTING) return;
            // A server that does not negotiate HTTP/2 should still be reachable
            // through the HTTP/1.1 WebSocket handshake.
            if (!session.remoteSettings?.enableConnectProtocol) return fallback();
            settled = true;
            session.close();
            this.failConnection(error);
        };
        const start = () => {
            if (settled) return;
            if (!session.remoteSettings?.enableConnectProtocol) return fallback();
            const headers = {
                ...options.headers,
                ':method': 'CONNECT', ':protocol': 'websocket', ':scheme': 'https',
                ':authority': authority, ':path': `${url.pathname}${url.search}`,
                'sec-websocket-version': '13'
            };
            if (protocolList.length) headers['sec-websocket-protocol'] = protocolList.join(', ');
            let stream;
            try { stream = session.request(headers); }
            catch (error) { return fail(error); }
            stream.once('response', response => {
                if (response[':status'] !== 200) {
                    stream.close();
                    return fail(new Error(`WebSocket HTTP/2 handshake failed with HTTP ${response[':status']}`));
                }
                const selected = response['sec-websocket-protocol'] || '';
                if (selected && !protocolList.includes(selected)) {
                    stream.close();
                    return fail(new Error('Server selected an unrequested WebSocket protocol'));
                }
                settled = true;
                this.protocol = selected;
                this.attach(stream);
                this.once('close', () => session.close());
            });
            stream.once('error', fail);
        };
        session.once('remoteSettings', start);
        session.once('error', fail);
        session.once('close', () => {
            if (!settled && this.readyState === WebSocket.CONNECTING) {
                fail(new Error('HTTP/2 session closed during WebSocket negotiation'));
            }
        });
    }
    connectHttp1(url, protocolList, options) {
        const key = randomBytes(16).toString('base64');
        const headers = {
            Connection: 'Upgrade', Upgrade: 'websocket', 'Sec-WebSocket-Version': '13',
            'Sec-WebSocket-Key': key, ...options.headers
        };
        if (protocolList.length) headers['Sec-WebSocket-Protocol'] = protocolList.join(', ');
        const request = (url.protocol === 'wss:' ? httpsRequest : httpRequest)({
            protocol: url.protocol === 'wss:' ? 'https:' : 'http:', hostname: url.hostname,
            port: url.port || (url.protocol === 'wss:' ? 443 : 80), path: `${url.pathname}${url.search}`,
            headers, agent: options.agent, rejectUnauthorized: options.rejectUnauthorized
        });
        this.request = request;
        request.on('upgrade', (response, stream, head) => {
            const accept = response.headers['sec-websocket-accept'];
            const upgraded = String(response.headers.upgrade || '').toLowerCase() === 'websocket';
            const connection = /\bupgrade\b/i.test(response.headers.connection || '');
            if (response.statusCode !== 101 || !upgraded || !connection || accept !== acceptFor(key)) {
                stream.destroy();
                this.failConnection(new Error('Invalid WebSocket upgrade response'));
                return;
            }
            const selected = response.headers['sec-websocket-protocol'] || '';
            if (selected && !protocolList.includes(selected)) {
                stream.destroy(); this.failConnection(new Error('Server selected an unrequested WebSocket protocol')); return;
            }
            this.protocol = selected;
            this.attach(stream, head);
        });
        request.on('response', response => {
            response.resume();
            this.failConnection(new Error(`WebSocket handshake failed with HTTP ${response.statusCode}`));
        });
        request.on('error', error => this.failConnection(error));
        request.end();
    }
    failConnection(error) {
        if (this.readyState === WebSocket.CLOSED) return;
        this.readyState = WebSocket.CLOSED;
        this.session?.close();
        this.session = null;
        this.dispatch('error', { error, message: error.message });
        const event = eventObject('close', { code: 1006, reason: '', wasClean: false }); event.target = this;
        this.emit('close', 1006, ''); callHandler(this, 'onclose', event);
    }
    get bufferedAmount() { return this.stream.writableLength ?? 0; }
    sendEnvelope(value, options = {}) {
        return sendSocketSegments(this, encodeSegments(value, { operators: options.operators ?? false }), {
            frameSize: options.frameSize,
            deadline: options.deadline
        });
    }
    receiveEnvelope(data, isBinary, options = {}) {
        const complete = receiveSocketSegment(this, data, isBinary);
        if (!complete) return null;
        try {
            complete.value = complete.legacy
                ? decode(complete.legacy, { operators: options.operators ?? false })
                : decodeSegments(complete, { operators: options.operators ?? false });
            return complete;
        } catch (error) {
            releaseSocketSegments(this, complete);
            throw error;
        }
    }
    releaseEnvelope(complete) { releaseSocketSegments(this, complete); }
    clearEnvelopes() { clearSocketSegments(this); }
    frame(op, data, callback, final = true) {
        const n = data.length, extra = n < 126 ? 0 : n <= 65535 ? 2 : 8;
        const h = Buffer.alloc(2 + extra + (this.client ? 4 : 0));
        h[0] = (final ? 128 : 0) | op; h[1] = (this.client ? 128 : 0) | (extra === 0 ? n : extra === 2 ? 126 : 127);
        if (extra === 2) h.writeUInt16BE(n, 2); if (extra === 8) h.writeBigUInt64BE(BigInt(n), 2);
        if (this.client) { const mask = randomBytes(4); mask.copy(h, 2 + extra); data = Buffer.from(data); for (let i=0;i<n;i++) data[i] ^= mask[i%4]; }
        return this.stream.write(Buffer.concat([h,data]), callback);
    }
    send(data, options, callback) {
        if (typeof options === 'function') { callback = options; options = {}; }
        options ||= {};
        if (this.readyState !== 1) throw new Error('WebSocket is not open');
        const binary = options.binary ?? typeof data !== 'string';
        const payload = Buffer.from(data);
        const fragmentSize = options.fragmentSize ?? 64 * 1024;
        if (!Number.isSafeInteger(fragmentSize) || fragmentSize <= 0) throw new RangeError('fragmentSize must be a positive safe integer');
        if (payload.length <= fragmentSize) return this.frame(binary ? 2 : 1, payload, callback);
        let accepted = true;
        for (let offset = 0, index = 0; offset < payload.length; offset += fragmentSize, index++) {
            const end = Math.min(offset + fragmentSize, payload.length);
            const final = end === payload.length;
            accepted = this.frame(index === 0 ? (binary ? 2 : 1) : 0, payload.subarray(offset, end), final ? callback : undefined, final);
        }
        return accepted;
    }
    ping(data = Buffer.alloc(0)) { return this.control(9,data); }
    pong(data = Buffer.alloc(0)) { return this.control(10,data); }
    control(op,data) { data=Buffer.from(data); if(data.length>125) throw new RangeError('Control payload too large'); if(this.readyState!==1) return false; return this.frame(op,data); }
    close(code=1000, reason='') {
        if (this.readyState === WebSocket.CONNECTING) {
            this.readyState = WebSocket.CLOSING;
            this.request?.destroy();
            this.session?.destroy();
            this.session = null;
            this.failConnection(new Error('WebSocket closed while connecting'));
            return;
        }
        if(this.readyState!==1) return;
        const text=Buffer.from(reason); if(!validCode(code)||text.length>123||!isUtf8(text)) throw new RangeError('Invalid close');
        this.closeCode = code; this.closeReason = text;
        const data=Buffer.alloc(2+text.length); data.writeUInt16BE(code); text.copy(data,2); this.beginClose(data);
    }
    beginClose(data) { this.readyState=2; this.frame(8,data); this.timer=setTimeout(()=>this.terminate(),this.closeTimeout); this.timer.unref(); }
    terminate() {
        if (this.readyState === WebSocket.CLOSED) return;
        this.readyState = WebSocket.CLOSING;
        if (this.stream) this.stream.destroy();
        else {
            this.request?.destroy();
            this.session?.destroy();
            this.session = null;
            this.failConnection(new Error('WebSocket terminated'));
        }
    }
    fail(code) { if(this.readyState===1) this.close(code); this.buffer=Buffer.alloc(0); this.stream.end(); }
    startHeartbeat(interval=30000) { clearInterval(this.heartbeat); let alive=true; this.on('pong',()=>{alive=true;}); this.heartbeat=setInterval(()=>{if(this.readyState!==1)return; if(!alive)return this.terminate(); alive=false; this.ping();},interval); this.heartbeat.unref(); }
    receive(chunk) {
        if(this.readyState===3)return;
        this.buffer=Buffer.concat([this.buffer,chunk]);
        while(this.buffer.length>=2) {
            const b=this.buffer, fin=!!(b[0]&128), op=b[0]&15, masked=!!(b[1]&128); let n=b[1]&127, offset=2;
            if((b[0]&112)||masked===this.client||![0,1,2,8,9,10].includes(op))return this.fail(1002);
            if(n===126){if(b.length<4)return;n=b.readUInt16BE(2);offset=4;if(n<126)return this.fail(1002);}
            else if(n===127){if(b.length<10)return;const big=b.readBigUInt64BE(2);if(big<65536n||big>>63n)return this.fail(1002);if(big>BigInt(this.maxPayload))return this.fail(1009);n=Number(big);offset=10;}
            if(op>=8&&(!fin||n>125))return this.fail(1002);
            if(op<8&&n+this.length>this.maxPayload)return this.fail(1009);
            const start=offset+(masked?4:0);if(b.length<start+n)return;
            const data=Buffer.from(b.subarray(start,start+n));if(masked)for(let i=0;i<n;i++)data[i]^=b[offset+i%4];this.buffer=b.subarray(start+n);
            if(op===8){if(n===1)return this.fail(1002);if(n>=2){const code=data.readUInt16BE();if(!validCode(code))return this.fail(1002);if(!isUtf8(data.subarray(2)))return this.fail(1007);this.closeCode=code;this.closeReason=data.subarray(2);}else this.closeCode=1005;if(this.readyState===1)this.beginClose(data);this.stream.end();return;}
            if(op===9){this.pong(data);this.emit('ping',data);continue;}if(op===10){this.emit('pong',data);continue;}
            if(this.readyState!==1)continue;
            if(op===0?!this.opcode:!!this.opcode)return this.fail(1002);
            if(op)this.opcode=op;this.fragments.push(data);this.length+=n;
            if(fin){const message=Buffer.concat(this.fragments,this.length), binary=this.opcode===2;this.fragments=[];this.length=0;this.opcode=0;if(!binary&&!isUtf8(message))return this.fail(1007);this.dispatch('message', { data: message, isBinary: binary });}
        }
    }
}

/** HTTP/1.1 WebSocket upgrade server for existing Node HTTP(S) listeners. */
export class WebSocketServer extends EventEmitter {
    constructor(options = {}) {
        super(); this.options = options; this.clients = new Set();
        if (options.port !== undefined) {
            this.httpServer = createServer();
            this.httpServer.on('upgrade', (request, socket, head) => {
                this.handleUpgrade(request, socket, head, ws => this.emit('connection', ws, request));
            });
            this.httpServer.listen(options.port, options.host, () => this.emit('listening'));
            this.httpServer.on('error', error => this.emit('error', error));
        }
    }
    address() { return this.httpServer?.address() ?? null; }
    handleUpgrade(request, socket, head, callback) {
        const key = request.headers['sec-websocket-key'];
        const validKey = typeof key === 'string' &&
            /^[A-Za-z0-9+/]{22}==$/.test(key) &&
            Buffer.from(key, 'base64').length === 16 &&
            Buffer.from(key, 'base64').toString('base64') === key;
        const valid = request.method === 'GET' && /\bupgrade\b/i.test(request.headers.connection || '') &&
            String(request.headers.upgrade || '').toLowerCase() === 'websocket' &&
            request.headers['sec-websocket-version'] === '13' && validKey &&
            /^\d+\.\d+$/.test(request.httpVersion || '');
        if (!valid) { socket.end('HTTP/1.1 400 Bad Request\r\nConnection: close\r\n\r\n'); return; }
        const protocol = request.headers['sec-websocket-protocol'];
        const selected = protocol?.split(',').map(value => value.trim()).find(Boolean);
        const headers = [
            'HTTP/1.1 101 Switching Protocols', 'Upgrade: websocket', 'Connection: Upgrade',
            `Sec-WebSocket-Accept: ${acceptFor(key)}`
        ];
        if (selected) headers.push(`Sec-WebSocket-Protocol: ${selected}`);
        this.emit('headers', headers, request);
        socket.write(`${headers.join('\r\n')}\r\n\r\n`);
        const ws = new WebSocket(socket, { client: false, maxPayload: this.options.maxPayload, head });
        this.clients.add(ws);
        ws.once('close', () => this.clients.delete(ws));
        callback(ws, request);
    }
    /** Accept an RFC 8441 WebSocket over an HTTP/2 extended CONNECT stream. */
    handleConnect(stream, headers, callback) {
        const valid = headers?.[':method'] === 'CONNECT' &&
            String(headers?.[':protocol'] || '').toLowerCase() === 'websocket' &&
            headers?.['sec-websocket-version'] === '13';
        if (!valid) {
            if (!stream.destroyed) stream.respond({ ':status': 400 });
            stream.close();
            return;
        }
        const protocol = headers['sec-websocket-protocol'];
        const selected = protocol?.split(',').map(value => value.trim()).find(Boolean);
        const responseHeaders = { ':status': 200 };
        if (selected) responseHeaders['sec-websocket-protocol'] = selected;
        this.emit('headers', responseHeaders, headers);
        stream.respond(responseHeaders);
        const ws = new WebSocket(stream, { client: false, maxPayload: this.options.maxPayload });
        this.clients.add(ws);
        ws.once('close', () => this.clients.delete(ws));
        callback(ws, headers);
    }
    close(callback) {
        for (const client of this.clients) client.close(1001, 'Server shutting down');
        this.clients.clear();
        if (this.httpServer?.listening) this.httpServer.close(callback);
        else callback?.();
    }
}
export default WebSocket;
export { createSegments, createSegmentManifest, SegmentReceiver, SegmentAssembler } from './segments.js';
export { getSocketFrameSize, sendSocketSegments, receiveSocketSegment, releaseSocketSegments, clearSocketSegments } from './transport.js';
export { receiveMessage } from './receive.js';
export { default as Sockets } from './sockets.js';
