/********************************************************************************
 * Copyright (C) 2023 CoCreate and Contributors.
 *
 * This program is free software: you can redistribute it and/or modify
 * it under the terms of the GNU Affero General Public License as published
 * by the Free Software Foundation, either version 3 of the License, or
 * (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
 * GNU Affero General Public License for more details.
 *
 * You should have received a copy of the GNU Affero General Public License
 * along with this program. If not, see <https://www.gnu.org/licenses/>.
 ********************************************************************************/

/**
 * Commercial Licensing Information:
 * For commercial use of this software without the copyleft provisions of the AGPLv3,
 * you must obtain a commercial license from CoCreate LLC.
 * For details, visit <https://CoCreateJS.com/licenses/> or contact us at sales@CoCreateJS.com.
 */

import { ObjectId, uid, uuid, getLocation, on as sharedOn, once as sharedOnce, off as sharedOff, emit as sharedEmit } from "@cocreate/utils";
import { encodeSegments, decode, decodeSegments } from "@cocreate/coson";
import config from "@cocreate/config";
import Authenticate from "@cocreate/authenticate/src/client.js";
import { defaultSocketConfig, resolveSocketConfig } from "./core/config.js";
import { createBackoff } from "./core/backoff.js";
import { getSocketFrameSize, sendSocketSegments, receiveSocketSegment, releaseSocketSegments, clearSocketSegments } from "./core/transport.js";
import { receiveMessage } from "./core/receive.js";

const isBrowser = typeof window !== "undefined";

function readCookie(name) {
    if (typeof document === "undefined") return null;
    const prefix = `${name}=`;
    const cookie = document.cookie.split(";").map(value => value.trim())
        .find(value => value.startsWith(prefix));
    if (!cookie) return null;
    try { return decodeURIComponent(cookie.slice(prefix.length)); }
    catch { return null; }
}

function getBrowserLocation() {
    if (!isBrowser) return;
    if (window.location.host) return window.location;

    try {
        if (window.parent !== window && window.parent.location.host) {
            return window.parent.location;
        }
    } catch {
        // Cross-origin parents are intentionally inaccessible.
    }

    return window.location;
}

let webSocketClass = null;
async function getWebSocketClass() {
    if (webSocketClass) return webSocketClass;
    if (isBrowser) {
        webSocketClass = window.WebSocket;
    } else {
        const core = await import(/* webpackIgnore: true */ "./core/index.js");
        webSocketClass = core.WebSocket;
    }
    return webSocketClass;
}

const socketProtocolExecutes = new Set(["connect", "disconnect", "session", "defer", "heartbeat", "ping", "pong", "Access Denied"]);
const reconnectBackoffs = new WeakMap();
const reconnectSchedules = new WeakMap();

function sendEnvelope(socket, value, options, frameSize) {
    if (typeof socket.sendEnvelope === 'function')
        return socket.sendEnvelope(value, { ...options, frameSize });
    return sendSocketSegments(socket, encodeSegments(value, options), { frameSize, deadline: options.deadline });
}

function requestStateKey(url, uuid) {
    return JSON.stringify([url, uuid]);
}

function requestStateDestination(stateKey) {
    try {
        const [url] = JSON.parse(stateKey);
        return typeof url === 'string' ? url : undefined;
    } catch {
        return undefined;
    }
}

function receiveEnvelope(socket, frame, isBinary, operators) {
    if (typeof socket.receiveEnvelope === 'function')
        return socket.receiveEnvelope(frame, isBinary, { operators });
    const complete = receiveSocketSegment(socket, frame, isBinary);
    if (!complete) return null;
    try {
        complete.value = complete.legacy
            ? decode(complete.legacy, { operators })
            : decodeSegments(complete, { operators });
        return complete;
    } catch (error) {
        releaseSocketSegments(socket, complete);
        throw error;
    }
}

function releaseEnvelope(socket, complete) {
    if (typeof socket.releaseEnvelope === 'function') socket.releaseEnvelope(complete);
    else releaseSocketSegments(socket, complete);
}

function isApplicationMessage(data) {
    return Boolean((data?.execute || data?.endpoint) &&
        !(data.execute && socketProtocolExecutes.has(data.execute)));
}

let organizationPromise = null;
let clientInitialization = Promise.resolve();
let resolvedHostScope = { storage: undefined, database: undefined };

async function getOrganization() {
    let organizationId = config.get("organizationId");
    if (organizationId === "canceled") {
        config.delete("organizationId");
        organizationId = null;
    }
    if (!isBrowser) {
        if (organizationId) return organizationId;
        organizationId = process.env.ORGANIZATION_ID || "";
        if (organizationId) config.set("organizationId", organizationId);
        return organizationId;
    }

    if (organizationId) {
        resolvedHostScope = {
            storage: config.get("storage"),
            database: config.get("database")
        };
        return organizationId;
    }

    const response = await fetch("/offline.html").catch(() => null);
    const resolvedOrganizationId = response?.headers.get("organization");
    resolvedHostScope = {
        storage: response?.headers.get("storage"),
        database: response?.headers.get("database")
    };
    if (resolvedOrganizationId) {
        organizationId = resolvedOrganizationId;
        config.set("storage", resolvedHostScope.storage);
        config.set("database", resolvedHostScope.database);
        config.set("organizationId", organizationId);
    }
    if (organizationId) return organizationId;

    const prompted = await config.prompt({
        organizationId: {
            prompt: "Enter your organization ID, or leave blank to create one:",
            parse: value => value || ObjectId().toString()
        }
    });
    return prompted.organizationId;
}

const CoCreateSocketClient = {
    /**
     *
 * @public
 * @environment client
 * @environment server
 */
    frameId: uid(8),
    /**
     *
 * @public
 * @environment client
 * @environment server
 */
    connected: false,
    /**
     *
 * @public
 * @environment client
 * @environment server
 */
    socketsByUrl: new Map(),
    socketsById: new Map(),
    pendingRequests: new Map(),
    /**
     *
 * @public
 * @environment client
 * @environment server
 */
    messageQueue: new Map(),
    pendingMessages: new Map(),
    deferredMessages: new Map(),
    deferredBytes: 0,
    deferActive: false,
    deferTimer: null,
    deferDuration: 3000,
    deferredProbeUuid: null,
    maxDeferredMessages: 1000,
    maxDeferredBytes: 8 * 1024 * 1024,
    /**
     *
 * @public
 * @environment client
 * @environment server
 */
    configQueue: new Map(),
    /**
     *
 * @public
 * @environment client
 * @environment server
 */
    socketConfig: defaultSocketConfig,
    maxReconnectDelay: defaultSocketConfig.reconnect.maxDelay,
    /**
     *
 * @public
 * @environment client
 * @environment server
 */
    organization: false,
    /**
     *
 * @public
 * @environment client
 * @environment server
 */
    serverStorage: true,
    /**
     *
 * @public
 * @environment client
 * @environment server
 */
    serverOrganization: true,
    /**
     *
 * @public
 * @environment client
 * @environment server
 */
    organizationBalance: true,
    /**
     *
 * @public
 * @environment client
 * @environment server
 */
    organizationId: async () => {
        return (
            organizationPromise ||
            (organizationPromise = getOrganization())
        );
    },
    get storage() {
        return resolvedHostScope.storage;
    },
    get database() {
        return resolvedHostScope.database;
    },

    async init() {
        this.socketConfig = await resolveSocketConfig(config, await config.get("organizationId"));
        this.clientId = await config.get("clientId");
        const session = Authenticate.init();
        this.userId = session.userId;
        this.apiKey ||= isBrowser ? readCookie("apiKey") : null;
        this.clientInfo = await getLocation();
        if (!this.clientId || this.clientId === "undefined") {
            this.clientId = ObjectId().toString()
            config.set("clientId", this.clientId);
        }
        if (this.clientId && this.clientId.length !== 24 && ObjectId) {
            this.clientId = ObjectId().toString();
            config.set("clientId", this.clientId);
        }

        // Strictly retrieve host using isomorphic config.get
        this.host = config.get("host");
        if (!this.host || this.host === "undefined") {
            if (isBrowser) {
                // Browser: Fall back cleanly to client's current domain
                this.host = getBrowserLocation().host;
            } else {
                // Server: Leave empty so getUrls can safely report configuration parameters are missing
                this.host = "";
            }
            config.set("host", this.host);
        }

        this.balancer = config.get("balancer");
        if (!this.balancer || this.balancer === "undefined") {
            this.balancer = "";
            config.set("balancer", this.balancer);
        }
    },

    set(socket) {
        this.socketsByUrl.set(socket.url, socket);
        if (socket.id !== undefined) this.socketsById.set(socket.id, socket);
    },

    get(key) {
        return this.socketsByUrl.get(key) || this.socketsById.get(key);
    },

    has(key) {
        return this.socketsByUrl.has(key) || this.socketsById.has(key);
    },

    delete(key) {
        let socket;
        if (typeof key === "string") socket = this.get(key);
        if (!socket || (!socket.id && !socket.url)) return;
        reconnectSchedules.get(socket)?.();
        this.socketsByUrl.delete(socket.url);
        this.socketsById.delete(socket.id);

        if (socket.readyState === 1) socket.close();
    },

    async create(data = {}) {
        const self = this;

        if (this === CoCreateSocketClient) await clientInitialization;

        if (this.organization === "canceled") return;

        const urls = await this.getUrls(data);
        for (let url of urls) {
            let socket = this.get(url);
            if (socket) continue;

            const placeholder = { url };
            this.set(placeholder);

            try {
                const session = Authenticate.getSession();
                const token = isBrowser ? session.token : null;

                const socketId = uid(8);

                const options = {
                    socketId,
                    clientId: this.clientId,
                    clientInfo: this.clientInfo,
                    userId: data.userId || session.userId || this.userId,
                    token: token || ""
                };

                if (isBrowser) {
                    options.lastSynced = config.get(url);
                }

                let opt = JSON.stringify(options);
                opt = encodeURIComponent(opt);

                const WebSocketClass = await getWebSocketClass();
                const localEndpoint = /^wss?:\/\/(localhost|127\.0\.0\.1)(?::|\/)/i.test(url);
                socket = new WebSocketClass(url, opt, localEndpoint ? { rejectUnauthorized: false } : undefined);
                socket.binaryType = "arraybuffer";
                socket.id = options.socketId;
                socket.connected = false;
                socket.clientId = this.clientId;
                socket.frameId = this.frameId;
                socket.organizationId =
                    data.organizationId ||
                    (await this.organizationId());
                socket.userId = data.userId || session.userId || this.userId;
                socket.host = data.host || this.host;
                socket.key = url;

                this.set(socket);
            } catch (error) {
                console.error("[@cocreate/socket] Connection setup failed:", error);
                if (this.get(url) === placeholder) this.reconnect(data, placeholder);
                continue;
            }

            socket.onclose = function (event) {
                clearSocketSegments(socket);
                self.notifyDisconnect(socket, event);
                switch (event.code) {
                    case 1000:
                        reconnectSchedules.get(socket)?.();
                        if (self.get(socket.url) === socket) self.delete(socket.url);
                        console.log("websocket: closed");
                        break;
                    default:
                        self.reconnect(data, socket);
                        break;
                }
            };

            socket.onerror = function (event) {
                clearSocketSegments(socket);
                self.notifyDisconnect(socket, event);
                if (!isBrowser) console.error("[@cocreate/socket] Server socket transport error:", event.error || event);
                else if (!window.navigator.onLine)
                    console.log("offline");

                self.reconnect(data, socket);
            };

            socket.onmessage = event => self.onMessage(socket, event.data, data);
        }
    },

    /**
     * Reassemble and decode frames before handing off the envelope.
     * @public
     * @environment client
     * @environment server
     */
    notifyDisconnect(socket, event) {
        socket.connected = false;
        this.connected = false;
        this.requeueDeferredProbe(socket);
        if (socket.__disconnectNotified) return;
        socket.__disconnectNotified = true;
        this.emit("disconnect", {
            execute: "disconnect",
            socketId: socket.id,
            organizationId: socket.organizationId,
            clientId: this.clientId,
            clusterId: socket.clusterId,
            serverId: socket.serverId,
            workerId: socket.workerId,
            url: socket.url,
            event
        });
    },

    async onMessage(socket, frame, connection = {}) {
        try {
            const complete = receiveEnvelope(socket, frame, typeof frame !== "string", true);
            if (!complete) return;
            let message;
            try {
                message = complete.value;
            } finally {
                releaseEnvelope(socket, complete);
            }
            if (message.execute === "defer") {
                this.handleDefer(socket, message);
                return;
            }
            // Transport open precedes server authentication and message setup.
            // Flush requests only after the server confirms it is ready.
            if (message.execute === "connect") {
                this.connected = true;
                socket.connected = true;
                socket.clusterId = message.clusterId;
                socket.serverId = message.serverId;
                socket.workerId = message.workerId;
                socket.__disconnectNotified = false;
                reconnectBackoffs.get(connection)?.get(socket.url)?.reset();
                this.checkMessageQueue();
            } else if (message.execute === "disconnect") {
                this.notifyDisconnect(socket, message);
                return;
            }
            if (message.execute === "session" && message.session?.status === false) {
                this.session = message.session;
                if ((message.session.scope === "client" && message.clientId === this.clientId) ||
                    (message.session.scope === "user" && message.userId === this.userId)) {
                    this.userId = null;
                }
            }
            if (message.error) {
                console.error(message.execute, message.error);
                if (message.serverOrganization === false)
                    this.serverOrganization =
                        this.serverStorage = false;
                else if (message.serverStorage === false)
                    this.serverStorage = false;
                else if (message.organizationBalance === false)
                    this.organizationBalance = false;
            }

            message.status = "received";
            await this.Message(socket, message);
        } catch (error) {
            console.log(error);
        }
    },

    /**
     * Handle a decoded envelope through request correlation and listeners.
     * @public
     * @environment client
     * @environment server
     */
    async Message(socket, message) {
        message.receiverFrameId = this.frameId;
        if (
            message.execute != "connect" &&
            typeof message == "object"
        ) {
            if (isBrowser && message._id) {
                let lastSynced = config.get(socket.url);

                if (!lastSynced) {
                    config.set(socket.url, message._id);
                } else if (lastSynced !== message._id) {
                    if (
                        ObjectId(lastSynced).timestamp <
                        ObjectId(message._id).timestamp
                    ) {
                        config.set(socket.url, message._id);
                    }
                }
            }
        }

        // Distribution to other browser contexts is independent of local processing.
        // Ignore unsolicited responses, but allow correlated updates to reach other tabs.
        const stateKey = typeof message.uuid === 'string'
            ? requestStateKey(socket.key || socket.url, message.uuid)
            : null;
        const pending = stateKey ? this.pendingRequests.get(stateKey) : null;
        if (message.broadcastClient && isBrowser &&
            (message.response !== true || pending)) {
            await this.broadcastLocalMessage(message).catch(error => {
                console.error("Failed to broadcast local socket message", error);
            });
        }

        const pendingRequests = new Map();
        if (pending) pendingRequests.set(message.uuid, pending);
        await receiveMessage(message, {
            pendingRequests,
            emit: (event, payload) => {
                if (event === message.uuid && pending)
                    this.emit(stateKey, payload);
                this.emit(event, payload);
            },
            onCorrelated: uuid => {
                if (this.deferActive && (this.deferredProbeUuid === stateKey || this.deferredMessages.has(stateKey)))
                    this.resumeDeferred(stateKey);
            },
            shouldProcess: payload => payload.request === true || payload.execute === "connect" ||
                payload.clientId !== this.clientId ||
                payload.frameId !== this.frameId ||
                payload.broadcastSender !== false,
            execute: async (moduleName, payload) => {
                return this.dispatchModule(payload, moduleName);
            },
            respond: response => this.sendResponse(socket, response)
        });
    },

    async dispatchModule(message, moduleName = message?.execute?.split(".")[0]) {
        if (typeof moduleName !== "string") return undefined;
        const CoCreate = isBrowser ? window.CoCreate : globalThis.CoCreate;
        const module = CoCreate?.[moduleName];
        if (!module) {
            if (message?.request === true) throw new Error(`No CoCreate module handles ${message.execute}.`);
            return undefined;
        }

        if (typeof module.execute === "function") {
            return module.execute(message);
        } else if (typeof module.send === "function") {
            return module.send(message);
        }
        if (message?.request === true) throw new Error(`CoCreate module ${moduleName} cannot execute messages.`);
        return undefined;
    },

    async sendResponse(socket, response) {
        if (!socket || socket.readyState !== 1) throw new Error("Socket connection is not open for the response.");
        const payload = {
            ...response,
            clientId: this.clientId,
            frameId: this.frameId
        };
        delete payload.status;
        delete payload.receiverFrameId;
        delete payload.broadcast;
        delete payload.broadcastClient;
        delete payload.broadcastSender;
        await sendEnvelope(socket, payload, { operators: true }, getSocketFrameSize(config.get("socket.frameSize")));
    },

    emit(event, data) {
        /**
         *
 * @public
 * @environment client
 * @environment server
 */
        return sharedEmit(event, data);
    },

    on(event, listener) {
        sharedOn(event, listener);
        return this;
    },

    once(event, listener) {
        sharedOnce(event, listener);
        return this;
    },

    off(event, listener) {
        sharedOff(event, listener);
        return this;
    },

    // Compatibility alias for existing Socket Client consumers.
    listen(event, listener) {
        return this.on(event, listener);
    },

    checkMessageQueue() {
        if (this.deferActive) {
            for (const [stateKey, data] of this.messageQueue) {
                this.messageQueue.delete(stateKey);
                const destinationUrl = requestStateDestination(stateKey);
                const destinationUrls = destinationUrl === undefined ? undefined : [destinationUrl];
                delete data.status;
                if (isApplicationMessage(data)) {
                if (!this.enqueueDeferred(data, false, stateKey)) break;
                } else {
                    this.transmit(data, Infinity, destinationUrls).then(sent => {
                        if (!sent) this.messageQueue.set(stateKey, data);
                    }).catch(error => this.rejectPendingMessage(stateKey, error));
                }
            }
            if (!this.deferTimer && !this.deferredProbeUuid) this.scheduleDeferredProbe(0);
            return;
        }
        if (this.deferredMessages.size) this.drainDeferred();
        if (this.messageQueue.size > 0) {
            for (const [stateKey, data] of this.messageQueue) {
                this.messageQueue.delete(stateKey);
                const destinationUrl = requestStateDestination(stateKey);
                const destinationUrls = destinationUrl === undefined ? undefined : [destinationUrl];
                this.transmit(data, Infinity, destinationUrls).then(sent => {
                    if (!sent) this.messageQueue.set(stateKey, data);
                }).catch(error => this.rejectPendingMessage(stateKey, error));
            }
        }
    },

    send(data = {}, options = {}) {
        return new Promise((resolve, reject) => {
            this.prepareAndSend(data, resolve, reject, options).catch(reject);
        });
    },

    async prepareAndSend(data, resolve, reject, options = {}) {
        data.clientId = this.clientId;
        data.frameId = this.frameId;

        if (!data.timeStamp)
            data.timeStamp = new Date().toISOString();

        if (!data.organizationId)
            data.organizationId = await this.organizationId();

        if (!Object.hasOwn(data, "apiKey")) {
            const apiKey = this.apiKey || (isBrowser ? readCookie("apiKey") : null);
            if (apiKey) data.apiKey = apiKey;
        }

        if (!data.userId && this.userId)
            data.userId = this.userId;

        if (!data.uuid) data.uuid = uuid();
        if (!data.namespace) delete data.namespace;

        if (!data.room) delete data.room;

        const UUID = data.uuid;
        const destinationUrls = await this.getUrls(data);
        const requestKeys = (destinationUrls.length ? destinationUrls : [""])
            .map(url => requestStateKey(url, UUID));
        if (requestKeys.some(key => this.pendingRequests.has(key))) {
            reject(new Error(`A Socket request with UUID ${UUID} is already pending.`));
            return;
        }
        const peer = this.clientInfo?.type === 'server';
        const retry = this.socketConfig?.retry ?? defaultSocketConfig.retry;
        const configuredTimeout = Number.isFinite(retry.timeout) && retry.timeout > 0 ? retry.timeout : 10000;
        const timeout = peer ? Math.min(configuredTimeout,
            Number.isFinite(options.timeoutMs) && options.timeoutMs > 0 ? options.timeoutMs : configuredTimeout) : options.timeoutMs;
        const deadline = peer ? Date.now() + timeout : Infinity;
        for (const key of requestKeys) this.addListener(UUID, key, requestKeys, resolve, reject, timeout);
        for (const key of requestKeys) this.pendingMessages.set(key, { ...data });
        if (!peer && this.deferActive && isApplicationMessage(data)) {
            delete data.status;
            if (requestKeys.every(key => this.enqueueDeferred(data, true, key)) && this.connected &&
                !this.deferTimer && !this.deferredProbeUuid) {
                this.scheduleDeferredProbe(this.deferDuration);
            }
            return;
        }

        let sent;
        try {
            if (peer) {
                const backoff = createBackoff(retry);
                while (requestKeys.some(key => this.pendingRequests.has(key)) && Date.now() < deadline) {
                    sent = this.deferActive && isApplicationMessage(data) ? false : await this.transmit(data, deadline, destinationUrls);
                    if (sent || !requestKeys.some(key => this.pendingRequests.has(key))) return;
                    await new Promise(resolve => setTimeout(resolve,
                        Math.max(0, Math.min(backoff.next(), deadline - Date.now()))));
                }
                if (requestKeys.some(key => this.pendingRequests.has(key)))
                    this.rejectPendingMessage(requestKeys[0], new Error('Peer delivery deadline exceeded.'));
                return;
            }
            sent = await this.transmit(data, Infinity, destinationUrls);
        } catch (error) {
            this.rejectPendingMessage(requestKeys[0], error);
            return;
        }
        if (!requestKeys.some(key => this.pendingRequests.has(key))) return;
        if (!sent) {
            data.status = "queued";
            for (const key of requestKeys) this.messageQueue.set(key, { ...data });
        }
    },

    async transmit(data, deadline = Infinity, destinationUrls) {
        if (Date.now() >= deadline) return false;
        const sockets = await this.getSockets(data, destinationUrls);
        if (Date.now() >= deadline) return false;
        if (!sockets.length) return false;
        let sent = false;
        for (const socket of sockets) {
            data.socketId = socket.id;
            if (!(
                socket.readyState === 1 && socket.connected &&
                this.serverOrganization &&
                this.serverStorage &&
                this.organizationBalance
            )) {
                if (deadline !== Infinity) continue;
                return false;
            }
            if (Date.now() >= deadline) return sent;

            delete data.status;
            let outgoing = data;
            const runtime = this.serverRuntime;
            if (runtime?.apiKey && runtime.host && !Object.hasOwn(data, "apiKey") && data.organizationId === runtime.organizationId) {
                const base = new URL(/^[a-z]+:\/\//i.test(runtime.host || '') ? runtime.host : `https://${runtime.host}`);
                const target = new URL(socket.url);
                if (target.protocol === 'wss:' && (target.hostname === base.hostname ||
                    target.hostname.endsWith('.' + base.hostname))) {
                    outgoing = { ...data, apiKey: runtime.apiKey };
                }
            }
            await sendEnvelope(socket, outgoing, { operators: true, deadline }, getSocketFrameSize(config.get('socket.frameSize')));
            data.status = "sent";
            sent = true;
        }
        return sent;
    },

    deferredMessageSize(data) {
        const encoded = encodeSegments(data, { operators: true });
        return new TextEncoder().encode(encoded.json).byteLength +
            (encoded.index?.byteLength || 0) +
            encoded.binaries.reduce((size, binary) => size + binary.byteLength, 0);
    },

    enqueueDeferred(data, first = false, stateKey = data.uuid, duration) {
        if (!data.uuid) return false;
        if (this.deferredMessages.has(stateKey)) {
            if (first) {
                const entries = [...this.deferredMessages];
                const entry = this.deferredMessages.get(stateKey);
                if (duration !== undefined) {
                    entry.duration = duration;
                    entry.readyAt = Date.now() + duration;
                }
                this.deferredMessages.clear();
                this.deferredMessages.set(stateKey, entry);
                for (const [key, value] of entries) if (key !== stateKey) this.deferredMessages.set(key, value);
            }
            return true;
        }
        try {
            const size = this.deferredMessageSize(data);
            if (this.deferredMessages.size >= this.maxDeferredMessages ||
                this.deferredBytes + size > this.maxDeferredBytes) {
                throw new Error("Socket defer queue capacity exceeded");
            }
            const entry = {
                data: { ...data },
                size,
                ...(duration !== undefined && { duration, readyAt: Date.now() + duration })
            };
            if (first) {
                const entries = [...this.deferredMessages];
                this.deferredMessages.clear();
                this.deferredMessages.set(stateKey, entry);
                for (const [key, value] of entries) this.deferredMessages.set(key, value);
            } else this.deferredMessages.set(stateKey, entry);
            this.deferredBytes += size;
            return true;
        } catch (error) {
            this.rejectPendingMessage(stateKey, error);
            return false;
        }
    },

    removeDeferred(stateKey) {
        const entry = this.deferredMessages.get(stateKey);
        if (!entry) return;
        this.deferredMessages.delete(stateKey);
        this.deferredBytes = Math.max(0, this.deferredBytes - entry.size);
    },

    handleDefer(socket, message) {
        const stateKey = requestStateKey(socket.key || socket.url, message.uuid);
        const data = this.pendingMessages.get(stateKey);
        this.messageQueue.delete(stateKey);
        if (!data) return;
        if (this.deferredProbeUuid === stateKey) this.deferredProbeUuid = null;
        this.deferActive = true;
        const duration = Number(message.duration);
        this.enqueueDeferred(data, true, stateKey, Number.isFinite(duration) && duration >= 0 ? duration : 3000);
        this.deferDuration = Number.isFinite(duration) && duration >= 0 ? duration : 3000;
        if (!this.deferTimer && !this.deferredProbeUuid) this.scheduleDeferredProbe(this.deferDuration);
    },

    scheduleDeferredProbe(duration) {
        clearTimeout(this.deferTimer);
        this.deferTimer = setTimeout(() => {
            this.deferTimer = null;
            this.resumeOneDeferred();
        }, duration);
    },

    async resumeOneDeferred() {
        if (!this.deferActive || !this.deferredMessages.size) return;
        const deferred = [...this.deferredMessages].find(([, entry]) => entry.duration !== undefined);
        if (!deferred) {
            this.deferActive = false;
            this.drainDeferred().catch(error => {
                console.error("[@cocreate/socket] Failed to drain deferred messages:", error);
            });
            return;
        }
        const [stateKey, { data, duration, readyAt }] = deferred;
        const remaining = Math.max(0, (readyAt ?? Date.now()) - Date.now());
        if (remaining) {
            this.scheduleDeferredProbe(remaining);
            return;
        }
        this.removeDeferred(stateKey);
        this.deferredProbeUuid = stateKey;
        const destinationUrl = requestStateDestination(stateKey);
        const destinationUrls = destinationUrl === undefined ? undefined : [destinationUrl];
        try {
            const sent = await this.transmit(data, Infinity, destinationUrls);
            if (!sent) {
                if (this.deferredProbeUuid === stateKey) this.deferredProbeUuid = null;
                this.enqueueDeferred(data, true, stateKey, duration);
            }
        } catch (error) {
            if (this.deferredProbeUuid === stateKey) this.deferredProbeUuid = null;
            this.rejectPendingMessage(stateKey, error);
        }
    },

    requeueDeferredProbe(socket) {
        const stateKey = this.deferredProbeUuid;
        if (!stateKey) return;
        if (requestStateDestination(stateKey) !== (socket.key || socket.url)) return;
        this.deferredProbeUuid = null;
        const data = this.pendingMessages.get(stateKey);
        if (data) this.enqueueDeferred(data, true, stateKey, 0);
    },

    resumeDeferred(stateKey) {
        if (this.deferredProbeUuid !== stateKey && !this.deferredMessages.has(stateKey)) return;
        this.removeDeferred(stateKey);
        if (this.deferredProbeUuid === stateKey) this.deferredProbeUuid = null;
        const nextDeferred = [...this.deferredMessages.values()].find(entry => entry.duration !== undefined);
        if (nextDeferred) {
            const remaining = Math.max(0, (nextDeferred.readyAt ?? Date.now()) - Date.now());
            if (!this.deferTimer && !this.deferredProbeUuid) this.scheduleDeferredProbe(remaining);
            return;
        }
        this.deferActive = false;
        clearTimeout(this.deferTimer);
        this.deferTimer = null;
        this.drainDeferred().catch(error => {
            console.error("[@cocreate/socket] Failed to drain deferred messages:", error);
        });
    },

    async drainDeferred() {
        if (this.drainingDeferred || this.deferActive) return;
        this.drainingDeferred = true;
        try {
            while (!this.deferActive && this.deferredMessages.size) {
                const [stateKey, { data, duration }] = this.deferredMessages.entries().next().value;
                this.removeDeferred(stateKey);
                let sent;
                const destinationUrl = requestStateDestination(stateKey);
                const destinationUrls = destinationUrl === undefined ? undefined : [destinationUrl];
                try {
                    sent = await this.transmit(data, Infinity, destinationUrls);
                } catch (error) {
                    this.rejectPendingMessage(stateKey, error);
                    continue;
                }
                if (!sent) {
                    this.enqueueDeferred(data, false, stateKey, duration);
                    break;
                }
            }
        } catch (error) {
            console.error("[@cocreate/socket] Failed to drain deferred messages:", error);
        } finally {
            this.drainingDeferred = false;
        }
    },

    rejectPendingMessage(stateKey, error) {
        const pending = this.pendingRequests.get(stateKey);
        const stateKeys = pending?.stateKeys || [stateKey];
        for (const key of stateKeys) this.clearRequestState(key);
        pending?.reject?.(error);
    },

    clearRequestState(stateKey) {
        const pending = this.pendingRequests.get(stateKey);
        if (pending?.listener) this.off(stateKey, pending.listener);
        clearTimeout(pending?.timer);
        this.pendingRequests.delete(stateKey);
        this.pendingMessages.delete(stateKey);
        this.messageQueue.delete(stateKey);
        this.removeDeferred(stateKey);
    },

    addListener(UUID, stateKey, stateKeys, resolve, reject, timeoutMs = 0) {
        if (this.pendingRequests.has(stateKey))
            throw new Error(`A Socket request with UUID ${UUID} is already pending.`);
        let timer;
        const listener = data => {
            for (const key of stateKeys) this.clearRequestState(key);
            resolve(data);
        };
        this.pendingRequests.set(stateKey, { stateKeys, resolve, reject, listener, timer: null });
        this.once(stateKey, listener);
        if (Number.isFinite(timeoutMs) && timeoutMs > 0) {
            timer = setTimeout(() => {
                const error = new Error(`Socket request ${UUID} timed out after ${timeoutMs} ms.`);
                this.rejectPendingMessage(stateKey, error);
            }, timeoutMs);
            this.pendingRequests.get(stateKey).timer = timer;
        }
    },

    reconnect(connection, socket) {
        if (this.get(socket.url) !== socket || reconnectSchedules.has(socket)) return;
        let backoffs = reconnectBackoffs.get(connection);
        if (!backoffs) reconnectBackoffs.set(connection, backoffs = new Map());
        let backoff = backoffs.get(socket.url);
        if (!backoff) {
            backoff = createBackoff(this.socketConfig?.reconnect ?? defaultSocketConfig.reconnect);
            backoffs.set(socket.url, backoff);
        }

        let timer;
        let online;
        const cancel = () => {
            clearTimeout(timer);
            if (online) window.removeEventListener("online", online);
            reconnectSchedules.delete(socket);
        };
        const reconnect = () => {
            cancel();
            if (this.get(socket.url) !== socket) return;
            this.delete(socket.url);
            void this.create(connection).catch(error => {
                console.error("[@cocreate/socket] Reconnection failed:", error);
            });
        };
        reconnectSchedules.set(socket, cancel);
        if (isBrowser && !window.navigator.onLine) {
            online = reconnect;
            window.addEventListener("online", online);
        } else {
            timer = setTimeout(reconnect, backoff.next());
        }
    },

    async getUrls(data = {}) {
        let protocol = "wss";
        let host = data.host || config.get("host"); // Strictly resolved via isomorphic configuration

        if (!host && isBrowser) {
            host = getBrowserLocation().host;
        }

        if (isBrowser) {
            if (location.protocol.startsWith("about:")) {
                if (
                    window.parent &&
                    window.parent.location.protocol !== "https:"
                ) {
                    protocol = "ws";
                }
            } else if (location.protocol !== "https:") protocol = "ws";
        } else if (typeof host === "string" && host.includes("127.0.0.1")) {
            protocol = "ws";
        }

        let url,
            urls = [],
            hostUrls = [];
        let balancer = data.balancer || config.get("balancer"); // Strictly resolved via isomorphic configuration

        if (typeof host === "string" && host) {
            const organizationId = data.organizationId || (await this.organizationId()) || "";
            host = host.split(",");
            for (let i = 0; i < host.length; i++) {
                host[i] = host[i].trim();
                if (host[i][host[i].length - 1] === "/")
                    host[i] = host[i].slice(0, -1);

                if (host[i].includes("://")) url = `${host[i]}`;
                else url = `${protocol}://${host[i]}`;

                url += `/${organizationId}`;
                if (balancer == "mesh") urls.push(url);
                else {
                    let socket = this.get(url);
                    if (socket !== false) {
                        urls.push(url);
                        break;
                    } else hostUrls.push(url);
                }
            }
            if (!urls.length && hostUrls.length) {
                for (let i = 0; i < hostUrls.length; i++) {
                    this.delete(hostUrls[i]);
                    urls.push(hostUrls[i]);
                }
            }
        } else if (isBrowser) {
            const newhost = getBrowserLocation().host;
            const organizationId = data.organizationId || (await this.organizationId()) || "";
            url = `${protocol}://${newhost}/${organizationId}`;
            urls.push(url);
        } else {
            console.log("missing host");
        }

        return urls;
    },

    async getSockets(data, destinationUrls) {
        let sockets = [];
        let urls = destinationUrls || await this.getUrls(data);
        for (let url of urls) {
            let socket = this.get(url);
            if (!socket) {
                await this.create(data);
                socket = this.get(url);
                if (socket) sockets.push(socket);
            } else {
                sockets.push(socket);
            }
        }
        return sockets;
    },

    sendLocalMessage(data) {
        if (data?.broadcastSender === false &&
            data.clientId === this.clientId &&
            data.frameId === this.frameId) return;
        this.emit(data?.execute, data);
    },

    async broadcastLocalMessage(message) {
        if (!isBrowser || !window.indexedDB) return;

        const _id = ObjectId().toString();
        const organizationId = message.organizationId ||
            await this.organizationId();

        await storeLocalSocketMessage({
            _id,
            organizationId,
            message,
            createdAt: Date.now()
        });

        config.set(
            "localSocketMessage",
            JSON.stringify({ _id, organizationId })
        );

        pruneLocalSocketMessages(Date.now() - 5000).catch((error) => {
            console.error("Failed to clean up local socket messages", error);
        });
    },

    async receiveLocalMessage(reference) {
        if (!isBrowser || !window.indexedDB || !reference?._id || !reference.organizationId) return;

        const record = await readLocalSocketMessage(reference._id);
        if (record?.organizationId === reference.organizationId && record.message) {
            this.sendLocalMessage(record.message);
        }
    }
};

const localSocketDatabaseName = "system";
const localSocketStoreName = "localSocketMessages";
let localSocketDatabasePromise;

function openLocalSocketDatabase() {
    if (!isBrowser || !window.indexedDB) return Promise.resolve(null);
    if (localSocketDatabasePromise) return localSocketDatabasePromise;

    localSocketDatabasePromise = new Promise((resolve, reject) => {
        const setVersionChange = database => {
            database.onversionchange = () => {
                database.close();
                localSocketDatabasePromise = undefined;
            };
        };
        const request = window.indexedDB.open(localSocketDatabaseName);
        request.onsuccess = () => {
            const database = request.result;
            if (database.objectStoreNames.contains(localSocketStoreName)) {
                setVersionChange(database);
                resolve(database);
                return;
            }

            const version = database.version + 1;
            database.close();
            const upgradeRequest = window.indexedDB.open(localSocketDatabaseName, version);
            upgradeRequest.onupgradeneeded = () => {
                const upgradedDatabase = upgradeRequest.result;
                if (!upgradedDatabase.objectStoreNames.contains(localSocketStoreName)) {
                    upgradedDatabase.createObjectStore(localSocketStoreName, { keyPath: "_id" });
                }
            };
            upgradeRequest.onsuccess = () => {
                const upgradedDatabase = upgradeRequest.result;
                setVersionChange(upgradedDatabase);
                resolve(upgradedDatabase);
            };
            upgradeRequest.onerror = () => reject(upgradeRequest.error);
        };
        request.onerror = () => reject(request.error);
    }).catch(error => {
        localSocketDatabasePromise = undefined;
        throw error;
    });

    return localSocketDatabasePromise;
}

async function runLocalSocketTransaction(mode, operation, unavailableResult) {
    const database = await openLocalSocketDatabase();
    if (!database) return unavailableResult;

    return await new Promise((resolve, reject) => {
        const transaction = database.transaction(localSocketStoreName, mode);
        let result;

        try {
            operation(transaction.objectStore(localSocketStoreName), value => {
                result = value;
            });
        } catch (error) {
            transaction.abort();
            reject(error);
            return;
        }

        transaction.oncomplete = () => resolve(result);
        transaction.onerror = () => reject(transaction.error);
        transaction.onabort = () => reject(transaction.error || new Error("Local socket message transaction was aborted."));
    });
}

async function storeLocalSocketMessage(record) {
    return runLocalSocketTransaction("readwrite", (store, setResult) => {
        store.put(record);
        setResult(true);
    }, false);
}

async function readLocalSocketMessage(id) {
    return runLocalSocketTransaction("readonly", (store, setResult) => {
        const request = store.get(id);
        request.onsuccess = () => setResult(request.result);
    });
}

async function pruneLocalSocketMessages(before) {
    return runLocalSocketTransaction("readwrite", store => {
        const request = store.openCursor();
        request.onsuccess = () => {
            const cursor = request.result;
            if (!cursor) return;
            if (cursor.value.createdAt <= before) cursor.delete();
            cursor.continue();
        };
    });
}

clientInitialization = CoCreateSocketClient.init();

if (isBrowser) {
    window.onstorage = async (e) => {
        if (e.key == "localSocketMessage" && e.newValue) {
            try {
                const reference = JSON.parse(e.newValue);
                await CoCreateSocketClient.receiveLocalMessage(reference);
            } catch (error) {
                console.error("Failed to receive local socket message", error);
            }
        }
    };
}

export { CoCreateSocketClient as SocketClient };
export default CoCreateSocketClient;

/**
 * A simple socket component in vanilla javascript. Easily configured using HTML5 attributes and/or JavaScript API.
 *
 * @module socket
 * @environment client
 * @environment server
 */
