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

// Commercial Licensing Information:
// For commercial use of this software without the copyleft provisions of the AGPLv3,
// you must obtain a commercial license from CoCreate LLC.
// For details, visit <https://CoCreateJS.com/licenses/> or contact us at sales@CoCreateJS.com.

import { WebSocket, WebSocketServer } from './core/index.js';
import { URL } from 'node:url';
import { uuid as createUUID } from '@cocreate/utils';
import { addAwareness, clearAwareness, getAwareness, removeAwareness } from '@cocreate/utils/awareness';
import { decode, decodeSegments } from '@cocreate/coson';
import { safeSend, receiveSocketSegment, releaseSocketSegments, clearSocketSegments } from './core/transport.js';
import { on as eventsOn, once as eventsOnce, off as eventsOff, emit as eventsEmit } from '@cocreate/events/core';
import { receiveMessage } from './core/receive.js';
import SocketClient from './client.js';
import Sockets from './core/sockets.js';

import { defaultSocketConfig, resolveSocketConfig } from './core/config.js';
const socketProtocolExecutes = new Set(['connect', 'disconnect', 'defer', 'heartbeat', 'ping', 'pong', 'Access Denied']);

function parseCookies(header = "") {
    const cookies = {};
    for (const part of header.split(";")) {
        const separator = part.indexOf("=");
        if (separator < 0) continue;
        const name = part.slice(0, separator).trim();
        if (!name) continue;
        try {
            cookies[name] = decodeURIComponent(part.slice(separator + 1).trim());
        } catch {
            // Ignore malformed cookie values; other credentials may still be valid.
        }
    }
    return cookies;
}

function redactCredentials(value) {
    if (Array.isArray(value)) return value.map(redactCredentials);
    if (!value || Object.getPrototypeOf(value) !== Object.prototype) return value;
    const redacted = {};
    for (const [key, entry] of Object.entries(value)) {
        const name = key.toLowerCase().replace(/[^a-z0-9]/g, '');
        redacted[key] = /(token|apikey|password|secret|authorization|cookie)/.test(name)
            ? '[REDACTED]'
            : redactCredentials(entry);
    }
    return redacted;
}

function isApplicationMessage(data) {
    return Boolean((typeof data?.execute === 'string' && data.execute.trim()) &&
        !(data.execute && socketProtocolExecutes.has(data.execute)));
}

const targetValues = value => value === undefined ? [] : Array.isArray(value) ? value : [value];
const matchesTarget = (target, value) => target === undefined || target === '' ||
    Array.isArray(target) && target.length === 0 || value != null &&
    targetValues(target).some(candidate => String(candidate) === String(value));
const rowsFrom = result => [result?.object, result?.data, result].find(Array.isArray) || [];
const errorsInResult = result => Array.isArray(result?.error) ? result.error.length : result?.error;

function workerIds(record) {
    const ids = new Set();
    if (record?.workerId != null) ids.add(String(record.workerId));
    for (const [key, value] of Object.entries(record?.workers || {})) {
        if (value === false || value?.active === false) continue;
        let id = value?.workerId;
        if (id == null && key.startsWith('worker-')) {
            try { id = JSON.parse(Buffer.from(key.slice(7), 'base64url').toString())[1]; } catch {}
        }
        if (id != null) ids.add(String(id));
        else if (key.startsWith('worker-')) ids.add('0');
    }
    return [...ids];
}

/**
 *
 * @public
 * @environment server
 */
export class SocketServer {
    constructor(server, socketConfig = defaultSocketConfig, { deferAttach = false } = {}) {
        // Cache reference to primary server process manager - Must be defined
        this.server = server;
        this.serverId = server.id;
        this.closing = false;
        this.pendingRequests = new Map();
        this.peerRequests = new Map();
        this.config = socketConfig;
        this.deferConfig = socketConfig.defer || {};
        this.isDeferActive = false;
        server.on('telemetry', payload => this.updateDeferState(payload?.data || payload));

        // Dynamic reference tracking context bound to our cluster process topology
        this.workerId = server.workerId;

        // Use ES6 Maps for O(1) lookups and zero-allocation updates
        this.organizations = new Map();
        this.organizationBalances = new Map();
        this.clients = new Map();
        this.clientWrites = new Map();
        this.sockets = new Map();
        this.socketViews = new Sockets(this);
        this.awareness = new Map();
        this.users = new Map();

        // Extract isolated helper properties directly from the server instance
        this.authenticate = server.authenticate;
        this.authorize = server.authorize;

        this.client = Object.assign(Object.create(SocketClient), {
            socketsByUrl: new Map(),
            socketsById: new Map(),
            pendingRequests: new Map(),
            messageQueue: new Map(),
            pendingMessages: new Map(),
            deferredMessages: new Map(),
            configQueue: new Map()
        });
        Object.defineProperty(this.client, 'serverRuntime', { value: server });
        this.client.socketConfig = this.config;
        this.client.clientId = createUUID();
        this.client.clientInfo = {
            ...SocketClient.clientInfo,
            type: 'server',
            serverId: server.id,
            workerId: server.workerId ?? null,
            clusterId: server.clusterId ?? server.cluster_id,
            workerHttpsPort: server.workerHttpsPort
        };

        this.onWorkerOrganizationConnected = (organizationId, details = {}) => {
            const id = typeof organizationId === 'string' ? organizationId : organizationId?.organizationId;
            if (server.isWorker && id) this.setWorkerPresence(id, true);
        };
        this.onWorkerOrganizationDisconnected = (organizationId, details = {}) => {
            const id = typeof organizationId === 'string' ? organizationId : organizationId?.organizationId;
            if (server.isWorker && id) this.setWorkerPresence(id, false);
        };
        if (server.isWorker) {
            process.on('orgConnected', this.onWorkerOrganizationConnected);
            process.on('orgDisconnected', this.onWorkerOrganizationDisconnected);
            if (server.organizationId) this.setWorkerPresence(server.organizationId, true);
        }

        if (server.isWorker) server.config.prompt({ organizationId: { prompt: "Enter your organizationId: " } });

        this.wss = new WebSocketServer({ noServer: true });

        // We use bound prototype methods instead of inline closures to prevent scope leakage
        this.wss.on("headers", this._handleHeaders.bind(this));
        this.wss.on("error", this._handleWssError.bind(this));

        this.upgradeWss = this._upgradeWss.bind(this);
        this.upgradeWs = this._upgradeWs.bind(this);
        this.attachedServers = new Map();
        if (!deferAttach) this.attach();
        server.on('server.ready', () => this.attach());

        // Hook up process-level events to allow other modules (Telemetry, CoCreateServer) to invoke evictions
        process.on('socket.destroyAll', () => {
            this.destroyAll();
        });

        process.on('socket.destroyOrgs', (orgIds) => {
            this.destroyOrganizations(orgIds);
        });

        process.on('organization.balance', (data) => {
            this.setOrganizationBalance(data, { propagate: true });
        });

        this.heartbeatInterval = setInterval(() => {
            this.sockets.forEach((socket) => {
                if (socket.isAlive === false) {
                    socket.terminate();
                    return;
                }
                socket.isAlive = false;
                try {
                    if (socket.readyState === WebSocket.OPEN) {
                        socket.ping();
                    } else {
                        socket.terminate();
                    }
                } catch (err) {
                    console.error("[@cocreate/socket] Error pinging socket:", err);
                    socket.terminate();
                }
            });
        }, 30000);
    }

    on(event, listener) { eventsOn(event, listener); return this; }
    once(event, listener) { eventsOnce(event, listener); return this; }
    off(event, listener) { eventsOff(event, listener); return this; }
    emit(event, payload) { return eventsEmit(event, payload); }

    close() {
        this.closing = true;
        process.off('orgConnected', this.onWorkerOrganizationConnected);
        process.off('orgDisconnected', this.onWorkerOrganizationDisconnected);
        if (this.server.isWorker) {
            for (const organizationId of new Set([...this.organizations.keys(), this.server.organizationId].filter(Boolean))) {
                this.setWorkerPresence(organizationId, false);
            }
        }
        clearInterval(this.heartbeatInterval);
        for (const organization of this.organizations.values()) clearTimeout(organization.debounce);
        for (const user of this.users.values()) clearTimeout(user.debounce);
        for (const [listener, handler] of this.attachedServers) {
            listener.off('upgrade', handler);
        }
        this.attachedServers.clear();
        this.wss.close();
    }

    attach() {
        for (const [port, listener] of Object.entries(this.server.http || {})) {
            if (!/^\d+$/.test(port) || typeof listener?.on !== 'function') continue;
            if (this.attachedServers.has(listener)) continue;
            const upgrade = listener.secure ? this.upgradeWss : this.upgradeWs;
            listener.on('upgrade', upgrade);
            this.attachedServers.set(listener, upgrade);
        }
        return this;
    }

    _handleHeaders(headers, request) {
        if (Array.isArray(headers)) headers.push("Access-Control-Allow-Origin: *");
        else headers['access-control-allow-origin'] = '*';
    }

    _handleWssError(error) {
        console.error("[@cocreate/socket] WebSocketServer error:", error);
    }

    _upgradeWss(request, socket, head) {
        this.upgrade(request, socket, head, "wss");
    }

    _upgradeWs(request, socket, head) {
        this.upgrade(request, socket, head, "ws");
    }

    static async init(server) {
        const socketConfig = await resolveSocketConfig(server.config, server.organizationId);
        return new SocketServer(server, socketConfig);
    }

    updateDeferState(data = {}) {
        const on = Number(this.deferConfig.memory?.on);
        const off = Number(this.deferConfig.memory?.off);
        const max = Number(data.memory?.max);
        if (!Number.isFinite(on) || !Number.isFinite(off) || off < 0 || off >= on || on > 100) return;
        if (!Number.isFinite(max)) return;
        if (!this.isDeferActive && max >= on) this.isDeferActive = true;
        else if (this.isDeferActive && max <= off) this.isDeferActive = false;
    }

    setWorkerPresence(organizationId, active) {
        if (!organizationId || !this.client?.clientId) return;
        const base = Number(this.server.config?.get?.('ports.workerBase') ??
            this.server.config?.get?.('ports')?.workerBase ?? 8000);
        const workerId = this.server.workerId ?? 0;
        const workerHttpsPort = this.server.workerHttpsPort ?? base + Number(workerId);
        this.client.clientInfo = {
            ...this.client.clientInfo,
            type: 'server',
            serverId: this.server.id,
            workerId,
            clusterId: this.server.clusterId ?? this.server.cluster_id,
            workerHttpsPort
        };
        const organization = this.organizations.get(organizationId);
        const host = organization?.host || this.server.host || '';
        const socket = {
            clientId: this.client.clientId,
            organizationId,
            host,
            clientInfo: this.client.clientInfo,
            socketUrl: `https://${host}:${workerHttpsPort}/${organizationId}`
        };
        void this.saveClientPresence(socket, active, active);
    }

    deferMessage(socket, data) {
        const configuredDuration = Number(this.deferConfig.duration);
        const duration = Number.isFinite(configuredDuration) && configuredDuration >= 0
            ? configuredDuration
            : 3000;
        this._safeSend(socket, {
            execute: 'defer',
            duration,
            uuid: data.uuid,
            clientId: data.clientId,
            frameId: data.frameId,
            broadcastSender: false
        });
    }

    upgrade(request, socket, head, protocol) {
        this.wss.handleUpgrade(request, socket, head, ws => this.handleConnection(request, ws, protocol));
    }

    handleConnection(request, socket, protocol) {
        const self = this;
        const cookies = parseCookies(request.headers.cookie);

        const host = request.headers.host || request.headers[':authority'] || "localhost";
        const parsedUrl = new URL(request.url, `http://${host}`);

        // .filter(Boolean) removes empty strings, protecting against trailing slashes!
        const paths = parsedUrl.pathname.split("/").filter(Boolean);
        // Grab the FIRST segment as the organizationId (e.g., /org_123/namespace/room -> org_123)
        const organizationId = paths[0];

        return (async function () {
            if (organizationId) {
                let organization = self.organizations.get(organizationId);
                let organizationBalance = self.organizationBalances.get(organizationId);
                if (self.server?.tls?.checkOrganizationAccess) {
                    const access = await self.server.tls.checkOrganizationAccess(host);
                    if (access.organizationId === organizationId) {
                        if (access.allowed === false) {
                            organizationBalance = false;
                            self.organizationBalances.set(organizationId, false);
                        } else {
                            organizationBalance = true;
                            self.organizationBalances.delete(organizationId);
                        }
                    }
                }
                if (
                    organizationBalance === false ||
                    (organization && organization.status === false)
                ) {
                    let errors = {};
                    errors.serverOrganization = organization?.serverOrganization;
                    errors.serverStorage = organization?.serverStorage;
                    errors.organizationBalance = organizationBalance ?? organization?.organizationBalance;
                    errors.error = organization?.error;
                    self._safeSend(socket, {
                        execute: "Access Denied",
                        error: errors
                    });
                    return socket.close(1008, "Organization balance depleted");
                }

                // 1. Extract Query Parameters as the baseline options
                let options = Object.fromEntries(parsedUrl.searchParams.entries());

                // 2. Safely merge and override with secure protocol headers if they exist
                try {
                    const protocolHeader = request.headers["sec-websocket-protocol"];
                    if (protocolHeader) {
                        const headerOptions = JSON.parse(decodeURIComponent(protocolHeader));
                        options = { ...options, ...headerOptions };
                    }
                } catch (err) {
                    console.error("[@cocreate/socket] Error parsing socket options:", err);
                }

                // Same-origin browser connections use the session cookies. Keep
                // protocol options as a fallback for non-cookie socket clients.
                options.userId = cookies.userId || options.userId;
                options.clientId = cookies.clientId || options.clientId;
                options.token = cookies.token || options.token;

                socket.organizationId = organizationId;
                socket.id = options.socketId;
                socket.clientId = options.clientId || socket.id;
                socket.clientInfo = options.clientInfo;
                socket.pathname = request.url;
                socket.origin = request.headers.origin;
                socket.host = request.headers.host;

                if (!socket.host && socket.origin && socket.origin !== "null") {
                    if (socket.origin.includes("://"))
                        socket.host = new URL(socket.origin).host;
                    else socket.host = socket.origin;
                }

                socket.socketUrl =
                    protocol + "://" + socket.host + socket.pathname;

                if (
                    !organization ||
                    (organization && organization.status !== false)
                ) {
                    const authService = self.authenticate;
                    if (authService) {
                        const payload = {
                            ...options,
                            organizationId,
                            host: socket.host,
                            userId: options.userId,
                            clientId: socket.clientId,
                            serverId: options.serverId ?? options.clientInfo?.serverId,
                            clusterId: options.clusterId ?? options.clientInfo?.clusterId,
                            socketId: socket.id
                        };
                        delete payload.token;
                        await authService.execute(payload, options.token, socket);
                        const userStatus = {
                            socket,
                            execute: "userStatus",
                            host: socket.host,
                            clientId: socket.clientId,
                            userStatus: "off",
                            organizationId
                        };
                        if (payload.userId) {
                            options.userId = payload.userId;
                            userStatus.userId = payload.userId;
                            userStatus.userStatus = "on";
                            self.server.emit("notification.user", socket);
                        }
                        socket.apiKey = payload.apiKey ?? null;

                        self.server.emit("userStatus", userStatus);

                        self.onWebSocket(socket);
                    } else self.onWebSocket(socket);
                }
            } else {
                self._safeSend(socket, {
                    execute: "Access Denied",
                    error: "An organizationId is required"
                });
            }
        })().catch(error => {
            console.error('[@cocreate/socket] WebSocket connection setup failed:', error);
            socket.close(1011, 'Connection setup failed');
        });
    }

    onWebSocket(socket) {
        const self = this;

        socket.isAlive = true;
        socket.on("pong", () => {
            socket.isAlive = true;
        });

        this.add(socket);

        socket.on("message", async (message, isBinary) => {
            self.onMessage(socket, message, isBinary);
        });

        socket.on("close", () => {
            clearSocketSegments(socket);
            // Guard: If we are intentionally tearing down, bypass redundant delete cycles
            if (socket.bypassDeleteCascade) {
                socket.removeAllListeners();
                return;
            }
            self.delete(socket);
        });

        socket.on("error", () => {
            clearSocketSegments(socket);
            if (socket.bypassDeleteCascade) {
                socket.removeAllListeners();
                return;
            }
            self.delete(socket);
        });

        this._safeSend(socket, {
            execute: "connect", connectedKey: socket.pathname,
            ...(socket.apiKey ? { apiKey: socket.apiKey } : {})
        });
    }

    add(socket) {
        let organizationId = socket.organizationId;

        let organization = this.organizations.get(organizationId);
        const firstConnection = !organization || !organization.isRegistered;
        if (!organization) {
            organization = {
                status: true,
                isRegistered: true,
                organizationBalance: this.organizationBalances.get(organizationId),
                clients: new Map(),
                host: socket.host,
                debounce: null
            };

            this.organizations.set(organizationId, organization);

            void this.server.db?.execute({
                execute: "db.object.update",
                host: socket.host,
                array: "organizations",
                object: {
                    uuid: organizationId,
                    ["$addToSet.activeHost"]: socket.socketUrl
                },
                organizationId
            });

        } else {
            clearTimeout(organization.debounce);
            organization.host ||= socket.host;
            if (!organization.isRegistered) {
                organization.isRegistered = true;
            }
        }

        if (!this.clients.has(socket.clientId)) {
            this.clients.set(socket.clientId, new Map());
        }

        if (!organization.clients.has(socket.clientId)) {
            organization.clients.set(socket.clientId, new Map());
        }

        this.sockets.set(socket.id, socket);
        socket.serverId = this.serverId;
        socket.workerId = this.workerId;
        socket.clusterId = this.server.clusterId ?? this.server.cluster_id;
        this.clients.get(socket.clientId).set(socket.id, socket);
        organization.clients.get(socket.clientId).set(socket.id, socket);
        this.saveClientPresence(socket, true, organization.clients.get(socket.clientId).size === 1);

        if (firstConnection) {
            const event = { organizationId, workerId: this.workerId };
            process.emit('orgConnected', organizationId, event);
            this.server.emit('orgConnected', event);
        }

        if (socket.userId) {
            this.server.emit("userStatus", {
                socket,
                host: socket.host,
                userId: socket.userId,
                clientId: socket.clientId,
                userStatus: "on",
                organizationId
            });

            let userSession = this.users.get(socket.userId);

            if (!userSession) {
                userSession = { sockets: new Map(), debounce: null };
                this.users.set(socket.userId, userSession);
            } else {
                clearTimeout(userSession.debounce);
            }
            userSession.sockets.set(socket.id, socket);
        }
    }

    saveClientPresence(socket, active, firstSocket = false) {
        const { clientId, organizationId, host } = socket;
        const db = this.server.db;
        if (!db?.execute || !clientId || !organizationId || !this.serverId) return;

        // Worker IDs are local to a server. Use a path-safe key for the pair.
        const worker = Buffer.from(JSON.stringify([this.serverId, this.workerId ?? null])).toString("base64url");
        const workerPath = `workers.worker-${worker}`;
        const workerId = socket.workerId ?? socket.clientInfo?.workerId ?? this.workerId ?? null;
        const connected = { serverId: this.serverId, workerId, connectedAt: Date.now() };
        const scope = { array: "clients", organizationId, host };
        const object = { uuid: clientId, active };
        if (active) {
            Object.assign(object, { clientId, serverId: this.serverId });
            if (this.server.clusterId != null && this.server.clusterId !== '')
                object.clusterId = this.server.clusterId;
            if (socket.clientInfo?.type === 'server') {
                Object.assign(object, {
                    type: 'server',
                    workerId,
                    workerHttpsPort: socket.clientInfo.workerHttpsPort ?? this.server.workerHttpsPort,
                    host
                });
            }
            if (socket.userId) object.userId = socket.userId;

            // Handshake metadata is supplied by the client. Persist known fields only.
            const info = socket.clientInfo;
            if (info && typeof info === "object") {
                const clientInfo = {};
                for (const key of ["ip", "city", "region", "country", "countryCode", "continent", "timezone", "org", "source",
                    "type", "serverId", "clusterId"]) {
                    if (typeof info[key] === "string") clientInfo[key] = info[key].slice(0, 256);
                }
                for (const key of ["workerId", "workerHttpsPort"]) {
                    if (Number.isInteger(Number(info[key]))) clientInfo[key] = Number(info[key]);
                }
                for (const [key, max] of [["latitude", 90], ["longitude", 180]]) {
                    if (Number.isFinite(info[key]) && Math.abs(info[key]) <= max) clientInfo[key] = info[key];
                }
                for (const key of ["isPartial", "isLocal"]) {
                    if (typeof info[key] === "boolean") clientInfo[key] = info[key];
                }
                if (Number.isFinite(info.timestamp)) clientInfo.timestamp = info.timestamp;
                object.clientInfo = clientInfo;
            } else {
                object.clientInfo = {};
            }
        }

        const update = (fields, query = {}) => execute({
            execute: "db.object.update", filter: { query, limit: 1 },
            object: { uuid: clientId, ...fields }
        });
        const execute = async request => {
            const result = await db.execute({ ...scope, ...request });
            if (result?.success === false || result?.error?.length) {
                throw new Error([].concat(result.error ?? "Client presence write failed").join(", "));
            }
            return result;
        };

        // Order writes for this client on this worker, including fast reconnects.
        const key = JSON.stringify([organizationId, clientId]);
        const previous = this.clientWrites.get(key) ?? Promise.resolve();
        const write = previous.then(async () => {
            if (active) {
                const fields = firstSocket ? { ...object, [workerPath]: connected } : object;
                const updated = await update(fields);
                if (updated?.object?.length) return;
                try {
                    await execute({
                        execute: "db.object.create",
                        object: { ...object, workers: { [`worker-${worker}`]: connected } }
                    });
                } catch (error) {
                    // Another worker can create the same persistent client first.
                    if (!/duplicate identity|UUID already exists/i.test(error.message)) throw error;
                    const retried = await update({ ...object, [workerPath]: connected });
                    if (!retried?.object?.length) throw error;
                }
                return;
            }

            await update({ $unset: { [workerPath]: true } });
            const empty = { $or: [{ workers: { $eq: {} } }, { workers: { $exists: false } }] };
            const remaining = { $nor: empty.$or };
            // A reconnect can overlap the filtered update. Read back and repair
            // the flag if presence changed between selection and mutation.
            for (;;) {
                const result = await execute({ execute: "db.object.read", object: { uuid: clientId } });
                const client = result?.object?.[0];
                if (!client) return;
                const hasWorkers = Object.keys(client.workers ?? {}).length > 0;
                if (client.active === hasWorkers) return;
                await update({ active: hasWorkers }, hasWorkers ? remaining : empty);
            }
        }).catch(error => {
            console.error("[@cocreate/socket] Client presence write failed:", error);
        }).finally(() => {
            if (this.clientWrites.get(key) === write) this.clientWrites.delete(key);
        });
        this.clientWrites.set(key, write);
        return write;
    }

    setAwareness(socket, references) {
        if (!socket?.organizationId || !socket?.clientId || this.sockets.get(socket.id) !== socket) return;
        addAwareness(this.awareness, socket.organizationId, references, socket.clientId);
    }

    registerAwareness(data) {
        if (!Array.isArray(data.awareness) || data.success === false || data.error) return;
        const socket = this.sockets.get(data.socketId);
        if (!socket || socket.organizationId !== data.organizationId || socket.clientId !== data.clientId) return;
        if (data.serverId && data.serverId !== this.serverId) return;
        if (data.workerId != null && this.workerId != null && String(data.workerId) !== String(this.workerId)) return;
        this.setAwareness(socket, data.awareness);
    }

    getClients(data) {
        try {
            const clients = new Map();
            const organization = this.organizations.get(data.organizationId);
            const clientsMap = organization?.clients || new Map();
            const clientIds = targetValues(data.client);
            const socketById = this.sockets.get(data.socketId);
            const origin = socketById?.organizationId === data.organizationId
                ? socketById
                : undefined;
            const addClient = (clientId, clientSocketsMap, originatingSocket) => {
                const sockets = clientSocketsMap
                    ? [...clientSocketsMap.values()]
                    : [];
                if (originatingSocket) {
                    const index = sockets.indexOf(originatingSocket);
                    if (index !== -1) sockets.splice(index, 1);
                    sockets.unshift(originatingSocket);
                }
                if (sockets.length) clients.set(clientId, sockets);
            };

            if (clientIds.length) {
                for (const clientId of clientIds) addClient(clientId, clientsMap.get(clientId));
            } else if (origin) addClient(origin.clientId, clientsMap.get(origin.clientId), origin);
            // The requester receives its response independently of recipient lookup.
            if (origin) {
                addClient(
                    origin.clientId,
                    clientsMap.get(origin.clientId),
                    origin
                );
            }
            return clients;
        } catch (error) {
            console.error("[SocketServer] Error in get execute:", error);
            return new Map();
        }
    }

    async resolveDestinations(data) {
        const selectors = { ...data };
        for (const field of ['server', 'worker']) {
            const values = targetValues(selectors[field]);
            if (!values.some(value => typeof value === 'string' && value.includes('$'))) continue;
            if (typeof this.server.evaluate !== 'function') continue;
            const event = selectors.execute;
            const node = new Proxy(Object(event), {
                get(target, key) {
                    const value = target[key];
                    return typeof value === 'function' ? value.bind(event) : value;
                }
            });
            const resolved = [];
            for (const value of values) {
                const result = typeof value === 'string' && value.includes('$')
                    ? await this.server.evaluate({ executeAST: value, node, payload: selectors })
                    : value;
                resolved.push(...targetValues(result));
            }
            selectors[field] = Array.isArray(data[field]) ? [...new Set(resolved.map(String))] : resolved[0];
        }
        data = selectors;
        const origin = this.sockets.get(data.socketId);
        const clientTarget = data.client;
        const awarenessSupplied = data.success !== false && !data.error &&
            /\.(create|update|delete)$/.test(data.execute || '') &&
            Array.isArray(data.awareness) && data.awareness.length > 0;
        const explicitClient = clientTarget !== undefined;
        const scoped = awarenessSupplied || explicitClient;
        const hasSelectors = scoped || ['cluster', 'server', 'worker'].some(key => data[key] !== undefined);
        if (!hasSelectors || !data.organizationId || !this.server.db?.execute) return [];

        const scope = { organizationId: data.organizationId, host: data.host || this.server.host };
        let awarenessRoutes;
        if (awarenessSupplied) {
            awarenessRoutes = new Set();
            const query = { resourceId: { $in: [...new Set(data.awareness)] } };
            for (const array of ['root', 'leaf']) {
                const result = await this.server.db.execute({
                    execute: 'db.object.read',
                    organizationId: data.organizationId,
                    storage: 'system',
                    database: 'awareness',
                    array,
                    filter: { query, limit: 0 }
                }, { send: false });
                if (!result || result.success === false || errorsInResult(result)) return [];
                for (const entry of rowsFrom(result)) {
                    if (!entry?.serverId) continue;
                    const workers = Array.isArray(entry.workers) ? entry.workers : [];
                    if (!workers.length) awarenessRoutes.add(`${entry.serverId}:*`);
                    for (const worker of workers) awarenessRoutes.add(`${entry.serverId}:${worker}`);
                }
            }
        }

        const query = { active: true };
        if (clientTarget !== undefined && clientTarget !== '' && !(Array.isArray(clientTarget) && !clientTarget.length)) {
            query.clientId = { $in: targetValues(clientTarget) };
        }
        const result = await this.server.db.execute({ execute: 'db.object.read', array: 'clients', ...scope,
            filter: { query, limit: 0 } }, { send: false });
        if (!result || result.success === false || errorsInResult(result)) return [];

        const records = [];
        for (const record of rowsFrom(result)) {
            if (record?.active !== true && record?.active !== 'true') continue;
            const clientId = record.clientId ?? record.uuid;
            if (clientTarget !== undefined && !matchesTarget(clientTarget, clientId)) continue;
            const serverId = record.serverId ?? record.clientInfo?.serverId;
            if (!serverId) continue;
            const clusterId = record.clusterId ?? record.clientInfo?.clusterId ??
                (this.server.clusterId ?? this.server.cluster_id);
            const ids = workerIds(record);
            if (!ids.length && record.workerId != null) ids.push(String(record.workerId));
            for (const workerId of ids) {
                if (awarenessRoutes && !awarenessRoutes.has(`${serverId}:${workerId}`) && !awarenessRoutes.has(`${serverId}:*`)) continue;
                if (data.server !== undefined && !matchesTarget(data.server, serverId)) continue;
                if (data.worker !== undefined && !matchesTarget(data.worker, workerId)) continue;
                if (data.cluster !== undefined && !matchesTarget(data.cluster, clusterId)) continue;
                records.push({ clientId, serverId, workerId, clusterId, type: record.type,
                    host: record.host || record.clientInfo?.host || scope.host,
                    port: Number(record.workerHttpsPort ?? record.clientInfo?.workerHttpsPort ??
                        Number(this.server.config?.get?.('ports.workerBase') ?? this.server.config?.get?.('ports')?.workerBase ?? 8000) + Number(workerId)) });
            }
        }
        records.sort((a, b) => String(a.clusterId).localeCompare(String(b.clusterId)) ||
            String(a.serverId).localeCompare(String(b.serverId)) || Number(a.workerId) - Number(b.workerId) ||
            String(a.clientId).localeCompare(String(b.clientId)));
        const visitedRoutes = new Set(Array.isArray(data._socketRoute) ? data._socketRoute : []);

        const select = (items, key, selector, defaultOne, preferred) => {
            const groups = new Map();
            for (const item of items) {
                const value = String(item[key]);
                if (!groups.has(value)) groups.set(value, []);
                groups.get(value).push(item);
            }
            if (selector === undefined) {
                if (!defaultOne) return items;
                const wanted = preferred != null && groups.has(String(preferred)) ? String(preferred) : groups.keys().next().value;
                return wanted == null ? [] : groups.get(wanted);
            }
            if (selector === '') {
                const wanted = preferred != null && groups.has(String(preferred)) ? String(preferred) : groups.keys().next().value;
                return wanted == null ? [] : groups.get(wanted);
            }
            if (Array.isArray(selector) && selector.length === 0) return items;
            return items.filter(item => matchesTarget(selector, item[key]));
        };

        let candidates = records;
        const currentCluster = this.server.clusterId ?? this.server.cluster_id;
        if (data.cluster === undefined && !scoped) candidates = candidates.filter(item => String(item.clusterId ?? '') === String(currentCluster ?? ''));
        else if (data.cluster === '') candidates = select(candidates, 'clusterId', '', false, currentCluster);
        candidates = select(candidates, 'clusterId', data.cluster, data.cluster === undefined && !scoped, currentCluster);

        const out = new Map();
        const byCluster = new Map();
        for (const item of candidates) {
            const key = String(item.clusterId ?? '');
            if (!byCluster.has(key)) byCluster.set(key, []);
            byCluster.get(key).push(item);
        }
        for (const clusterItems of byCluster.values()) {
            const externalCluster = String(clusterItems[0]?.clusterId ?? '') !== String(currentCluster ?? '');
            let selected = clusterItems;
            if (externalCluster) selected = select(selected, 'serverId', '', false);
            else if (!scoped) selected = select(selected, 'serverId', data.server, true, this.serverId);
            else if (data.server !== undefined) selected = select(selected, 'serverId', data.server, false, this.serverId);
            if (clientTarget !== undefined) selected = select(selected, 'clientId', clientTarget, false);

            const serverGroups = new Map();
            for (const item of selected) {
                const key = String(item.serverId);
                if (!serverGroups.has(key)) serverGroups.set(key, []);
                serverGroups.get(key).push(item);
            }
            for (const serverItems of serverGroups.values()) {
                const remoteServer = String(serverItems[0]?.serverId) !== String(this.serverId);
                const selectedWorkers = externalCluster || remoteServer
                    ? select(serverItems, 'workerId', '', false)
                    : !scoped
                        ? select(serverItems, 'workerId', data.worker, true,
                            this.serverId === serverItems[0]?.serverId ? this.workerId ?? 0 : undefined)
                        : data.worker !== undefined ? select(serverItems, 'workerId', data.worker, false) : serverItems;
                const workerGroups = new Map();
                for (const item of selectedWorkers) {
                    const key = String(item.workerId);
                    if (!workerGroups.has(key)) workerGroups.set(key, []);
                    workerGroups.get(key).push(item);
                }
                for (const workerItems of workerGroups.values()) {
                    const representative = workerItems.find(item => item.type === 'server') || workerItems[0];
                    if (!representative) continue;
                    const routeKey = `${representative.clusterId ?? ''}:${representative.serverId}:${representative.workerId}`;
                    const localWorker = String(representative.serverId) === String(this.serverId) &&
                        String(representative.workerId) === String(this.workerId ?? 0);
                    if (visitedRoutes.has(routeKey) && !localWorker) continue;
                    const scopeSelectors = {};
                    if (externalCluster) {
                        scopeSelectors.cluster = representative.clusterId;
                        if (data.server !== undefined) scopeSelectors.server = Array.isArray(data.server)
                            ? [...data.server] : data.server;
                        if (data.worker !== undefined) scopeSelectors.worker = Array.isArray(data.worker)
                            ? [...data.worker] : data.worker;
                        if (clientTarget !== undefined) scopeSelectors.client = Array.isArray(clientTarget)
                            ? [...clientTarget] : clientTarget;
                        if (awarenessSupplied) scopeSelectors.awareness = [...data.awareness];
                    } else if (String(representative.serverId) !== String(this.serverId)) {
                        scopeSelectors.cluster = representative.clusterId;
                        scopeSelectors.server = representative.serverId;
                        if (data.worker !== undefined) scopeSelectors.worker = Array.isArray(data.worker)
                            ? [...data.worker] : data.worker;
                        if (clientTarget !== undefined) scopeSelectors.client = Array.isArray(clientTarget)
                            ? [...clientTarget] : clientTarget;
                        if (awarenessSupplied) scopeSelectors.awareness = [...data.awareness];
                    } else if (!localWorker) {
                        scopeSelectors.cluster = representative.clusterId;
                        scopeSelectors.server = representative.serverId;
                        scopeSelectors.worker = representative.workerId;
                        if (clientTarget !== undefined) scopeSelectors.client = clientTarget;
                        if (awarenessSupplied) scopeSelectors.awareness = data.awareness;
                    }
                    const endpointKey = localWorker ? `local:${representative.clientId}` :
                        `${representative.clusterId}:${representative.serverId}:${representative.workerId}`;
                    const previous = out.get(endpointKey);
                    const item = { ...representative, local: localWorker, scope: scopeSelectors,
                        clientIds: workerItems.map(value => value.clientId).filter(Boolean) };
                    if (!previous) out.set(endpointKey, item);
                    else previous.clientIds = [...new Set([...previous.clientIds, ...item.clientIds])];
                }
            }
        }
        return [...out.values()];
    }

    async deliverRemote(data, destinations, options) {
        if (!this.client || !destinations.length) return [];
        const byEndpoint = new Map();
        for (const destination of destinations) {
            if (!Number.isInteger(destination.port) || destination.port < 1 || destination.port > 65535) continue;
            const sameServer = String(destination.serverId) === String(this.serverId);
            if (sameServer && String(destination.workerId) === String(this.workerId ?? 0)) continue;
            const host = sameServer
                ? 'localhost'
                : `${destination.serverId}.${destination.host}`;
            const key = `${destination.serverId}:${destination.workerId}:${host}:${destination.port}`;
            if (!byEndpoint.has(key)) byEndpoint.set(key, { ...destination, address: host,
                clientIds: new Set(destination.clientIds || []) });
            if (destination.clientId) byEndpoint.get(key).clientIds.add(destination.clientId);
        }
        const endpoints = [...byEndpoint.values()];
        if (!endpoints.length) return [];

        this.client.clientInfo = {
            ...this.client.clientInfo,
            type: 'server',
            serverId: this.serverId,
            workerId: this.workerId ?? null,
            clusterId: this.server.clusterId ?? this.server.cluster_id,
            workerHttpsPort: this.server.workerHttpsPort
        };
        const sendOne = async (destination, uuid) => {
            const sourceHost = String(data.host || '');
            const requestedProtocol = String(data.protocol || sourceHost.split(':')[0] || '').toLowerCase();
            const protocol = requestedProtocol === 'ws' || requestedProtocol === 'http' ? 'ws' : 'wss';
            const payload = {
                ...data,
                ...destination.scope,
                host: `${protocol}://${destination.address}:${destination.port}`,
                _socketRoute: [...new Set([...(Array.isArray(data._socketRoute) ? data._socketRoute : []),
                    `${this.server.clusterId ?? this.server.cluster_id ?? ''}:${this.serverId}:${this.workerId ?? 0}`,
                    `${destination.clusterId ?? ''}:${destination.serverId}:${destination.workerId}`])],
                ...(uuid ? { uuid } : {})
            };
            return this.client.send(payload, { timeoutMs: options.timeoutMs });
        };

        const awaited = options.returnRecipients || options.awaitOutbound || data.response === true;
        if (awaited) {
            for (let i = 0; i < endpoints.length; i++) {
                const destination = endpoints[i];
                const uuid = endpoints.length > 1 && data.uuid
                    ? `${data.uuid}:${destination.serverId}:${destination.workerId}`
                    : undefined;
                const response = await sendOne(destination, uuid);
                if (options.returnRecipients && data.uuid && response) {
                    this.emit(data.uuid, {
                        ...response,
                        uuid: data.uuid,
                        socketId: data.socketId,
                        clientId: data.clientId
                    });
                }
            }
            return endpoints.flatMap(destination => [...destination.clientIds]);
        }

        // Non-response outbound sends should not hold the local socket write
        // path on remote completion.
        for (const destination of endpoints) {
            void sendOne(destination).catch(error => {
                console.error('[@cocreate/socket] Remote Socket Client delivery failed:', error.message);
            });
        }
        return endpoints.map(destination => destination.clientId).filter(Boolean);
    }

    invalidateClientSession({ organizationId, clientId, userId, preserveSocketId, clearPreservedSocket = false } = {}) {
        const sockets = this.organizations.get(organizationId)?.clients?.get(clientId);
        for (const socket of [...(sockets?.values() || [])]) {
            if (userId && socket.userId !== userId) continue;
            if (socket.id === preserveSocketId) {
                if (clearPreservedSocket) {
                    socket.userId = socket.expires = null;
                    socket.authenticated = false;
                    socket.apiKey = null;
                }
                continue;
            }
            if (socket.userId) this.delete(socket.id);
        }
    }

    get(socketId) {
        return this.sockets.get(socketId);
    }

    delete(socket) {
        const organizationId = socket.organizationId;
        const clientId = socket.clientId;
        const socketId = socket.id;

        const organization = this.organizations.get(organizationId);
        if (organization && organization.clients) {
            const clientSocketsMap = organization.clients.get(clientId);

            if (clientSocketsMap) {
                clientSocketsMap.delete(socketId);

                if (clientSocketsMap.size === 0) {
                    organization.clients.delete(clientId);
                    this.saveClientPresence(socket, false);
                    removeAwareness(this.awareness, organizationId, clientId);
                }

                if (organization.clients.size === 0) {
                    void this.server.db?.execute({
                        execute: "db.object.update",
                        host: socket.host,
                        array: "organizations",
                        object: {
                            uuid: organizationId,
                            ["$pull.activeHost"]: socket.socketUrl
                        },
                        organizationId
                    });

                    // We implement a resilient 60-second grace period (instead of 10 seconds)
                    // to gracefully handle page refreshes, cellular/Wi-Fi toggles, or fast disconnect-reconnect tunnels.
                    clearTimeout(organization.debounce);

                    if (!this.closing) organization.debounce = setTimeout(() => {
                        const currentOrg = this.organizations.get(organizationId);
                        if (currentOrg && currentOrg.clients.size === 0) {
                            currentOrg.isRegistered = false;

                            this.organizations.delete(organizationId);

                            // Dispatched locally: Cascades teardown across databases, schedulers, and metrics.
                            this.emitOrganizationDisconnected(organizationId, {
                                reason: 'idle'
                            });
                        }
                    }, 60000); // 60 seconds resilience guard
                }
            }
        }

        const globalClientMap = this.clients.get(clientId);
        if (globalClientMap) {
            globalClientMap.delete(socketId);
            if (globalClientMap.size === 0) {
                this.clients.delete(clientId);
            }
        }

        this.sockets.delete(socketId);

        if (socket.userId) {
            const userSession = this.users.get(socket.userId);
            if (userSession) {
                userSession.sockets.delete(socketId);

                if (userSession.sockets.size === 0) {
                    clearTimeout(userSession.debounce);
                    if (!this.closing) userSession.debounce = setTimeout(() => {
                        this.users.delete(socket.userId);
                        this.server.emit("userStatus", {
                            socket,
                            userId: socket.userId,
                            host: socket.host,
                            clientId: socket.clientId,
                            userStatus: "off",
                            organizationId
                        });
                    }, 10000);
                }
            }
        }

        // Explicit cleanup of listeners to protect V8 GC memory allocation bounds
        socket.removeAllListeners();
    }

    /**
     * Instantly evicts one or more organizations from this worker node,
     * closing all active sockets, freeing maps, and emitting the unified
     * orgDisconnected event.
     * Bypasses the 60-second grace period and deregisters each organization from IPC.
     * @param {string|string[]} orgIds - Array of organization IDs to shed
 * @private
 * @environment server
 */
    destroyOrganizations(orgIds, details = {}) {
        const ids = Array.isArray(orgIds) ? orgIds : [orgIds];

        for (const orgId of ids) {
            if (details.propagate && typeof this.server?.send === 'function') {
                const distributedEvent = {
                    execute: 'organization.evicted',
                    organizationId: orgId,
                    reason: details.reason || 'evicted',
                    organizationBalance: details.organizationBalance,
                    balance: details.balance,
                    currency: details.currency
                };
                Promise.resolve(this.server.send(distributedEvent)).catch(error => {
                    console.error(
                        `[@cocreate/socket] Failed to propagate eviction for ${orgId}:`,
                        error
                    );
                });
            }

            const org = this.organizations.get(orgId);
            if (!org) continue;

            clearAwareness(this.awareness, orgId);

            console.log(`[@cocreate/socket] Evicting organization instantly (Shedding/Drain): ${orgId}`);

            // 1. Clear any active inactivity timeouts to prevent double-processing
            if (org.debounce) {
                clearTimeout(org.debounce);
            }

            // 2. Identify all sockets associated with this organization
            const orgSockets = [];
            if (org.clients) {
                for (const clientSocketsMap of org.clients.values()) {
                    for (const socket of clientSocketsMap.values()) {
                        orgSockets.push(socket);
                    }
                }
            }

            // 3. Terminate all client connections cleanly
            for (const socket of orgSockets) {
                try {
                    // Send a clean departure frame if open
                    this._safeSend(socket, { execute: "disconnect", reason: "Shedding / Draining Process" });
                    socket.bypassDeleteCascade = true; // Mark socket so its 'close' event ignores redundant cascades
                    socket.terminate(); // Force terminate the underlying TCP/TLS connection
                } catch (err) {
                    console.error(`[@cocreate/socket] Error closing socket during eviction of Org ${orgId}:`, err);
                }

                // Clear from global tracking maps
                this.sockets.delete(socket.id);
                const globalClientMap = this.clients.get(socket.clientId);
                if (globalClientMap) {
                    globalClientMap.delete(socket.id);
                    if (globalClientMap.size === 0) {
                        this.clients.delete(socket.clientId);
                    }
                }

                // Clean up user sessions
                if (socket.userId) {
                    const userSession = this.users.get(socket.userId);
                    if (userSession) {
                        userSession.sockets.delete(socket.id);
                        if (userSession.sockets.size === 0) {
                            clearTimeout(userSession.debounce);
                            this.users.delete(socket.userId);
                        }
                    }
                }
            }

            const presenceWrites = [];
            for (const sockets of org.clients?.values() ?? []) {
                const socket = sockets.values().next().value;
                const write = socket && this.saveClientPresence(socket, false);
                if (write) presenceWrites.push(write);
            }

            // 4. Remove the organization completely from the registry
            this.organizations.delete(orgId);

            // 5. Emit the global process event cascade (database pools close,
            // schedulers cancel, and usage buffers flush).
            const { propagate, ...eventDetails } = details;
            if (presenceWrites.length) {
                void Promise.all(presenceWrites).then(() => {
                    if (!this.organizations.has(orgId)) this.emitOrganizationDisconnected(orgId, eventDetails);
                });
            } else {
                this.emitOrganizationDisconnected(orgId, eventDetails);
            }
        }
    }

    emitOrganizationDisconnected(organizationId, details = {}) {
        const event = {
            organizationId,
            reason: details.reason || 'evicted',
            ...details,
            workerId: this.workerId
        };

        process.emit('orgDisconnected', organizationId, event);
        this.server.emit('orgDisconnected', event);
    }

    setOrganizationBalance(data = {}, options = {}) {
        const organizationId = data.organizationId;
        const numericBalance = Number(data.balance);
        const organizationBalance = typeof data.organizationBalance === 'boolean'
            ? data.organizationBalance
            : Number.isFinite(numericBalance)
                ? numericBalance > 0
                : undefined;
        if (!organizationId || typeof organizationBalance !== 'boolean') return;

        if (organizationBalance === false) {
            this.organizationBalances.set(organizationId, false);
        } else {
            this.organizationBalances.delete(organizationId);
        }
        const organization = this.organizations.get(organizationId);
        if (organization) {
            organization.organizationBalance = organizationBalance;
            organization.balance = data.balance;
            organization.error = organizationBalance
                ? undefined
                : 'Organization balance depleted';
        }

        if (organizationBalance === false) {
            this.destroyOrganizations(organizationId, {
                reason: 'balance',
                organizationBalance: false,
                balance: data.balance,
                currency: data.currency,
                propagate: options.propagate === true
            });
        } else if (options.propagate === true && typeof this.server?.send === 'function') {
            Promise.resolve(this.server.send({
                execute: 'organization.balance',
                organizationId,
                organizationBalance: true,
                balance: data.balance,
                currency: data.currency
            })).catch(error => {
                console.error(
                    `[@cocreate/socket] Failed to propagate balance for ${organizationId}:`,
                    error
                );
            });
        }
    }

    getOrganizationBalance(organizationId) {
        return this.organizationBalances.get(organizationId);
    }

    /**
     * Purges all organizations and active connections on this worker instantly.
 * @private
 * @environment server
 */
    destroyAll() {
        console.log(`[@cocreate/socket] Instantly purging all organization registries...`);
        const allOrgIds = Array.from(this.organizations.keys());
        this.destroyOrganizations(allOrgIds, { reason: 'shutdown' });
    }

    async onMessage(socket, message, isBinary = true) {
        try {
            let complete;
            try {
                complete = typeof socket.receiveEnvelope === 'function'
                    ? socket.receiveEnvelope(message, isBinary, { operators: false })
                    : receiveSocketSegment(socket, message, isBinary);
            } catch {
                return this._safeSend(socket, { error: "Invalid binary payload" });
            }
            if (!complete) return;

            let data;
            try {
                data = Object.hasOwn(complete, 'value')
                    ? complete.value
                    : complete.legacy
                        ? decode(complete.legacy, { operators: false })
                        : decodeSegments(complete, { operators: false });
            } catch (err) {
                return this._safeSend(socket, { error: "Invalid binary payload" });
            } finally {
                if (typeof socket.releaseEnvelope === 'function') socket.releaseEnvelope(complete);
                else releaseSocketSegments(socket, complete);
            }

            if (this.isDeferActive && isApplicationMessage(data)) {
                this.deferMessage(socket, data);
                return;
            }

            this.server.usage.send({
                organizationId: socket.organizationId,
                type: "ingress",
                payload: data && typeof data === 'object' ? redactCredentials(data) : '[REDACTED]',
                bytes: complete.legacy?.byteLength ?? (complete.json.length + complete.binaries.reduce((size, binary) => size + binary.byteLength, 0))
            });

            if (typeof data.execute === 'string' && data.execute.trim()) {
                await this.Message(socket, data);
            } else {
                data.error = "execute is required";
                return this._safeSend(socket, data);
            }
        } catch (e) {
            console.log(e);
        }
    }

    async Message(socket, data) {
        try {
            this.pendingRequests ||= new Map();
            const organizationId = socket.organizationId;
            const isServerPeer = socket.clientInfo?.type === 'server';
            delete data.authenticated;
            const peerData = { ...data };


            // Connection identity and scope are authoritative; never accept per-message overrides.
            if (socket.userId) data.userId = socket.userId;
            else delete data.userId;
            data.socketId = socket.id;
            data.clientId = socket.clientId;
            data.organizationId = organizationId;
            data.host = socket.host;
            if (!isServerPeer) {
                delete data.worker;
                delete data.workerId;
                delete data.server;
                delete data.serverId;
                delete data.cluster;
                delete data.clusterId;
                delete data.awareness;
                delete data._socketRoute;
            }
            delete data.authorize;

            const organization = this.organizations.get(organizationId);
            if (organization && organization.organizationBalance == false) {
                data.organizationBalance = false;
                data.error = organization.error;
                return this._safeSend(socket, data);
            }

            if (socket.authenticated && socket.expires && Date.now() >= socket.expires) {
                if (socket.userId) await this.server.send({
                    execute: "updateUserStatus",
                    userId: socket.userId,
                    host: socket.host,
                    clientId: data.clientId,
                    userStatus: "off",
                    socketId: data.socketId,
                    organizationId
                });
                socket.userId = socket.expires = null;
                socket.apiKey = null;
                socket.authenticated = false;
                return;
            }

            const authorizeService = this.authorize;
            if (authorizeService) {
                if (!this.sockets.has(socket.id)) {
                    if (
                        organization &&
                        organization.organizationBalance == false
                    ) {
                        data.organizationBalance = false;
                        data.error = organization.error;
                        return this._safeSend(socket, data);
                    }
                }

                if (!data.apiKey && socket.apiKey) data.apiKey = socket.apiKey;
                const authorized = await authorizeService.request(data);
                if (!authorized) {
                    data.error = "authorization failed";
                    return this._safeSend(socket, data);
                }
            } // End of Authorization Block

            // A worker response arriving over Socket Client is already an
            // application result. Deliver it to this worker's local sockets,
            // then acknowledge the outbound Socket Client request so its
            // existing UUID lifecycle can complete without forwarding again.
            if (isServerPeer && peerData.response === true) {
                peerData.organizationId = organizationId;
                delete peerData.socketId;
                const pending = peerData.uuid && this.pendingRequests.get(peerData.uuid);
                if (pending) {
                    await receiveMessage({ ...peerData,
                        socketId: pending.request?.socketId,
                        clientId: pending.request?.clientId
                    }, {
                        pendingRequests: this.pendingRequests,
                        emit: (event, payload) => this.emit(event, payload)
                    });
                } else {
                    await this.send(peerData, { peerDelivery: true, excludeSocketId: socket.id });
                }
                return this._safeSend(socket, {
                    execute: peerData.execute,
                    uuid: peerData.uuid,
                    response: true,
                    success: true
                }, { operators: true });
            }

            if (isServerPeer) {
                const hasRouteSelector = ['cluster', 'server', 'worker', 'client'].some(key => data[key] !== undefined) ||
                    Array.isArray(data.awareness) && data.awareness.length > 0;
                const isTargetedHere = matchesTarget(data.cluster,
                    this.server.clusterId ?? this.server.cluster_id) &&
                    matchesTarget(data.server, this.serverId) &&
                    matchesTarget(data.worker, this.workerId ?? 0);
                const sendsToClients = data.client !== undefined ||
                    Array.isArray(data.awareness) && data.awareness.length > 0;
                const hasFanoutSelectors = ['cluster', 'server', 'worker', 'client'].some(key =>
                    Array.isArray(data[key]) && (data[key].length === 0 || data[key].length > 1));
                if (hasRouteSelector && (sendsToClients || !isTargetedHere || hasFanoutSelectors)) {
                    if (!sendsToClients && !isTargetedHere && data.uuid) {
                        try {
                            const response = await this.request({ ...data, socketId: undefined, clientId: undefined },
                                { excludeSocketId: socket.id });
                            return this._safeSend(socket, { ...response, execute: data.execute,
                                uuid: data.uuid, response: true }, { operators: true });
                        } catch (error) {
                            return this._safeSend(socket, { execute: data.execute, uuid: data.uuid,
                                response: true, success: false, error: [error.message] }, { operators: true });
                        }
                    }
                    await this.send(data, { excludeSocketId: socket.id });
                    if (sendsToClients || !isTargetedHere) {
                        return this._safeSend(socket, { execute: data.execute,
                            uuid: data.uuid, response: true, success: true }, { operators: true });
                    }
                }
            }

            Object.defineProperty(data, Symbol.for("cocreate.socket.routed"), { value: true });
            const peerRequestKey = isServerPeer && data.response !== true && data.uuid
                ? `${socket.clientInfo?.serverId || socket.clientId}:${data.uuid}`
                : null;
            let peerRequest;
            if (peerRequestKey) {
                this.peerRequests ||= new Map();
                const now = Date.now();
                for (const [key, entry] of this.peerRequests) {
                    if (entry.expires <= now) this.peerRequests.delete(key);
                }
                const existing = this.peerRequests.get(peerRequestKey);
                if (existing) {
                    const response = await existing.promise;
                    if (response) await this._safeSend(socket, { ...response, socketId: socket.id,
                        clientId: socket.clientId, organizationId });
                    return;
                }
                const retryTimeout = Number(this.config?.retry?.timeout) > 0
                    ? Number(this.config.retry.timeout)
                    : defaultSocketConfig.retry.timeout;
                if (this.peerRequests.size >= 2048) {
                    await this._safeSend(socket, { execute: data.execute, uuid: data.uuid,
                        response: true, success: false, error: ['Peer request capacity reached'] });
                    return;
                }
                let resolvePeerRequest;
                const promise = new Promise(resolve => { resolvePeerRequest = resolve; });
                peerRequest = { promise, resolve: resolvePeerRequest, response: null,
                    expires: Infinity, retention: retryTimeout };
                this.peerRequests.set(peerRequestKey, peerRequest);
            }
            try {
                await receiveMessage(data, {
                    pendingRequests: this.pendingRequests,
                    emit: (event, payload) => this.emit(event, payload),
                    execute: async (moduleName, payload) => {
                        if (payload.execute === "crdt" || payload.execute === "cursor") {
                            await this.server.send(payload);
                            return undefined;
                        }
                        const module = this.server[moduleName];
                        if (typeof module?.execute === "function") {
                            // Agent's second argument is a callback, while DB,
                            // Workflow and Notification use the send option object.
                            if (moduleName === "agent") return module.execute(payload);
                            return module.execute(payload, { send: false, socket });
                        }
                        if (typeof module?.send === "function")
                            return module.send(payload);
                        if (typeof module === "function")
                            return module(payload, { socket });
                        if (payload.uuid)
                            throw new Error("No server module can execute " + payload.execute + ".");
                        return undefined;
                    },
                    respond: response => {
                        if (peerRequest) peerRequest.response = response;
                        return this.send({
                            ...response,
                            socketId: socket.id,
                            clientId: socket.clientId,
                            organizationId: socket.organizationId,
                            broadcastClient: false,
                            broadcastSender: false
                        });
                    }
                });
            } finally {
                if (peerRequest) {
                    peerRequest.expires = Date.now() + peerRequest.retention;
                    peerRequest.resolve(peerRequest.response);
                }
            }

        } catch (e) {
            console.log(e);
        }
    }

    async request(data, { timeoutMs = 0, ...sendOptions } = {}) {
        const payload = { ...data, uuid: data?.uuid || createUUID() };
        const { uuid } = payload;
        if (this.pendingRequests.has(uuid))
            throw new Error(`A Socket request with UUID ${uuid} is already pending.`);

        let timer;
        let cleanup;
        const response = new Promise((resolve, reject) => {
            const listener = value => {
                cleanup();
                resolve(value);
            };
            const expectedSocketId = payload.socketId;
            const expectedClientId = payload.clientId;
            this.pendingRequests.set(uuid, {
                listener,
                request: payload,
                accept: value =>
                    (!expectedSocketId || value.socketId === expectedSocketId) &&
                    (!expectedClientId ||
                        (Array.isArray(expectedClientId)
                            ? expectedClientId.includes(value.clientId)
                            : value.clientId === expectedClientId))
            });
            this.once(uuid, listener);
            cleanup = () => {
                clearTimeout(timer);
                eventsOff(uuid, listener);
                this.pendingRequests.delete(uuid);
            };
            if (Number.isFinite(timeoutMs) && timeoutMs > 0) {
                timer = setTimeout(() => {
                    cleanup();
                    reject(new Error(`Socket request ${uuid} timed out after ${timeoutMs} ms.`));
                }, timeoutMs);
            }
        });
        // The timeout can fire while transport writes are still pending.
        response.catch(() => {});

        const sent = Symbol("socket-request-sent");
        const transmission = Promise.resolve()
            .then(() => this.send(payload, { ...sendOptions, returnRecipients: true }))
            .then(recipients => {
                if (!recipients?.length)
                    throw new Error("No Socket recipients for request " + uuid + ".");
                return sent;
            });
        try {
            await Promise.race([transmission, response.then(() => sent)]);
        } catch (error) {
            cleanup();
            throw error;
        }
        return response;
    }

    async send(data, options = { operators: false }) {
        data = { ...data };
        delete data.broadcast;
        this.registerAwareness(data);

        if (data.execute === 'socket.session.invalidate') {
            this.invalidateClientSession(data);
            return;
        }

        if (data.execute === 'organization.balance') {
            this.setOrganizationBalance(data, { propagate: false });
            return;
        }

        if (data.execute === 'organization.evicted') {
            if (
                typeof data.organizationBalance === 'boolean' ||
                Number.isFinite(Number(data.balance))
            ) {
                this.setOrganizationBalance(data, { propagate: false });
            } else {
                this.destroyOrganizations(data.organizationId, {
                    reason: data.reason || 'evicted',
                    propagate: false
                });
            }
            return;
        }

        for (const property of [
            "broadcastClient",
            "broadcastSender"
        ]) {
            if (data[property] === "false") data[property] = false;
        }

        const sent = [];

        // --- POST-EXECUTION METADATA LOGGING ---
        if (
            !data.error && // Only log successful operations
            data.success !== false &&
            data.log !== false &&
            data.log !== "false" &&
            data.array !== "activities" &&
            !data.execute.endsWith(".read") &&
            data.execute !== "updateUserStatus" &&
            data.execute !== "userStatus" &&
            data.execute !== "crdt" &&
            data.execute !== "cursor"
        ) {
            let logPayload = {
                execute: data.execute,
                organizationId: data.organizationId,
                userId: data.userId,
                timestamp: new Date().toISOString()
            };

            if (data.array) logPayload.array = data.array;

            if (data.object) {
                if (Array.isArray(data.object)) {
                    const skeletonArray = [];
                    for (const item of data.object) {
                        if (item && item.uuid) skeletonArray.push({ uuid: item.uuid });
                    }
                    if (skeletonArray.length > 0) logPayload.object = skeletonArray;
                } else if (data.object.uuid) {
                    logPayload.object = { uuid: data.object.uuid };
                }
            }

            void this.server.db?.execute({
                execute: "db.object.create",
                host: data.host,
                array: "activities",
                log: false,
                object: logPayload,
                organizationId: data.organizationId
            });
        }

        let destinations = [];
        try {
            destinations = await this.resolveDestinations(data);
        } catch (error) {
            console.error('[@cocreate/socket] Destination lookup failed:', error.message);
        }
        const destinationIds = [...new Set(destinations.filter(destination => destination.local)
            .flatMap(destination => destination.clientIds || [destination.clientId]).filter(Boolean))];
        const localAwarenessRouting = data.success !== false && !data.error &&
            Array.isArray(data.awareness) && data.awareness.length &&
            /\.(create|update|delete)$/.test(data.execute);
        if (localAwarenessRouting) {
            const localWorker = String(this.workerId ?? 0);
            const localCluster = this.server.clusterId ?? this.server.cluster_id;
            for (const clientId of getAwareness(this.awareness, data.organizationId, data.awareness)) {
                if (this.organizations.get(data.organizationId)?.clients?.get(clientId)?.size &&
                    matchesTarget(data.client, clientId) && matchesTarget(data.server, this.serverId) &&
                    matchesTarget(data.worker, localWorker) && matchesTarget(data.cluster, localCluster)) {
                    destinationIds.push(clientId);
                }
            }
        }
        const localClientIds = [...new Set(destinationIds)];
        const localData = { ...data, awareness: undefined,
            ...(destinations.length || localClientIds.length ? { client: localClientIds } : {}) };
        const clients = this.getClients(localData);
        const responseOrigin = data.response === true && data.uuid
            ? this.sockets.get(data.socketId)
            : undefined;
        let cleanData = { ...data };
        delete cleanData.apiKey;
        delete cleanData.authenticated;
        if (cleanData.filter?.query) {
            cleanData.filter = { ...cleanData.filter, query: { ...cleanData.filter.query } };
        }
        if (Array.isArray(data.awareness)) cleanData.broadcastClient = true;

        for (const key of ['uuid', '_id']) {
            if (cleanData.filter?.query?.[key]?.$eq === '$userId') delete cleanData.filter.query[key];
        }

        for (const [clientId, sockets] of clients) {
            const sessionSocket = sockets[0];
            if (!sessionSocket) continue;

            let finalDataObj = cleanData;

            // A correlated response returns the result of a request that has
            // already passed authorization. Re-checking it without the
            // request's API key drops replies to writes that the key allowed.
            const responseToOrigin = responseOrigin === sessionSocket &&
                responseOrigin.organizationId === data.organizationId &&
                responseOrigin.clientId === clientId;
            if (this.authorize && !responseToOrigin) {
                const authData = {
                    ...cleanData,
                    userId: sessionSocket.userId,
                    ...(cleanData.filter ? { filter: structuredClone(cleanData.filter) } : {})
                };
                delete authData.authorize;
                if (!sessionSocket.userId) delete authData.userId;
                let authorized;
                try {
                    authorized = await this.authorize.request(authData);
                } catch {
                    continue;
                }
                if (authorized !== true) continue;
                finalDataObj = { ...authData };
            }
            delete finalDataObj.apiKey;
            delete finalDataObj.authenticated;

            const client = this.socketViews.organizations.get(data.organizationId)?.clients.get(clientId);
            const delivery = await client?.send(finalDataObj, options, sockets);
            if (delivery) {
                sent.push(clientId);
                this.server.usage.send({
                    organizationId: delivery.socket.organizationId,
                    type: "egress",
                    payload: finalDataObj,
                    bytes: delivery.bytes
                });
            }
        }

        const remoteDestinations = options.peerDelivery
            ? []
            : destinations.filter(destination => !destination.local);
        const socketClientDestinations = [];
        const organization = this.organizations.get(data.organizationId);
        const visited = Array.isArray(cleanData._socketRoute) ? cleanData._socketRoute : [];
        for (const destination of remoteDestinations) {
            const peerSocket = [...(organization?.clients?.values() || [])]
                .flatMap(sockets => [...sockets.values()])
                .find(socket => socket.id !== options.excludeSocketId &&
                    socket.readyState === WebSocket.OPEN && socket.clientInfo?.type === 'server' &&
                    String(socket.clientInfo.serverId) === String(destination.serverId) &&
                    String(socket.clientInfo.workerId ?? 0) === String(destination.workerId));
            if (!peerSocket) {
                socketClientDestinations.push(destination);
                continue;
            }
            const payload = {
                ...cleanData,
                ...(destination.scope || {}),
                _socketRoute: [...new Set([...visited,
                    `${this.server.clusterId ?? this.server.cluster_id ?? ''}:${this.serverId}:${this.workerId ?? 0}`,
                    `${destination.clusterId ?? ''}:${destination.serverId}:${destination.workerId}`])]
            };
            const bytes = await this._safeSend(peerSocket, payload, options);
            if (bytes) {
                sent.push(...(destination.clientIds || [destination.clientId]).filter(Boolean));
                this.server.usage.send({ organizationId: peerSocket.organizationId,
                    type: 'egress', payload, bytes });
            } else socketClientDestinations.push(destination);
        }
        if (socketClientDestinations.length && this.client && !options.peerDelivery) {
            const outbound = this.deliverRemote(cleanData, socketClientDestinations, options);
            if (options.returnRecipients || options.awaitOutbound || data.response === true) {
                const remoteRecipients = await outbound;
                sent.push(...remoteRecipients);
            } else {
                void outbound.catch(error => console.error('[@cocreate/socket] Remote Socket Client delivery failed:', error.message));
                sent.push(...socketClientDestinations.flatMap(destination => destination.clientIds || [destination.clientId]).filter(Boolean));
            }
        }

        this.server.emit("notification", { sent });
        return options.returnRecipients ? sent : undefined;
    }

    // Direct protocol writes use the same physical transport as logical clients.
    _safeSend(socket, payload, options = { operators: false }) {
        return safeSend(socket, payload, options, this.server.config.get('socket.chunkSize'));
    }

}

export default SocketServer;

/**
 *
 * @name default
 * @kind member
 * @public
 * @environment server
 */

/**
 * High-density multi-tenant WebSocket orchestration server for real-time state synchronization and cluster-mesh collaboration.
 *
 * @module socket
 * @environment server
 */
