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
import { uuid, on as eventsOn, once as eventsOnce, off as eventsOff, emit as eventsEmit } from '@cocreate/utils';
import { encode, encodeSegments, decode, decodeSegments } from '@cocreate/coson';
import { getSocketFrameSize, sendSocketSegments, receiveSocketSegment, releaseSocketSegments, clearSocketSegments } from './core/transport.js';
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
        this.client.clientId = uuid();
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
        const workerHttpsPort = this.server.workerHttpsPort ?? base + Math.max(0, Number(workerId));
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
            clientId: this.server.id,
            organizationId,
            host,
            workerPresence: true,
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
        socket.send(encode({
            execute: 'defer',
            duration,
            uuid: data.uuid,
            clientId: data.clientId,
            frameId: data.frameId,
            broadcastSender: false
        }, { operators: false, index: false }));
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
                    socket.send(encode({
                        execute: "Access Denied",
                        error: errors
                    }, { operators: false, index: false }));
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
                const bearer = request.headers.authorization?.match(/^Bearer\s+(\S+)$/i)?.[1];
                options.token = cookies.token || bearer || options.token;

                socket.organizationId = organizationId;
                socket.id = options.socketId || uuid();
                socket.clientId = options.clientId || uuid();
                socket.clientInfo = options.clientInfo;
                socket.pathname = request.url;
                socket.origin = request.headers.origin;
                // API keys are transport credentials, separate from the session Authenticate validates.
                const headerApiKey = request.headers['x-api-key'];
                socket.apiKey = typeof headerApiKey === 'string' && headerApiKey.trim()
                    ? headerApiKey.trim()
                    : cookies.apiKey || null;
                const transportHost = request.headers.host;
                const internalEndpoint = options.clientInfo?.type === 'server' ||
                    /^localhost(?::|$)/i.test(transportHost || '');
                socket.host = internalEndpoint
                    ? organization?.host || self.server.host || transportHost
                    : transportHost;

                if (!socket.host && socket.origin && socket.origin !== "null") {
                    if (socket.origin.includes("://"))
                        socket.host = new URL(socket.origin).host;
                    else socket.host = socket.origin;
                }

                socket.socketUrl =
                    protocol + "://" + transportHost + socket.pathname;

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
                        delete payload.apiKey;
                        await authService.execute(payload, options.token, socket);
                        if (payload.userId) {
                            options.userId = payload.userId;
                            self.server.emit("notification.user", socket);
                        }

                        self.onWebSocket(socket);
                    } else self.onWebSocket(socket);
                }
            } else {
                socket.send(encode({
                    execute: "Access Denied",
                    error: "An organizationId is required"
                }, { operators: false, index: false }));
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
            try {
                Promise.resolve(self.delete(socket)).catch(error => {
                    console.error("[@cocreate/socket] Client disconnect cleanup failed:", error);
                });
            } catch (error) {
                console.error("[@cocreate/socket] Client disconnect cleanup failed:", error);
            }
        });

        socket.on("error", () => {
            clearSocketSegments(socket);
            if (socket.bypassDeleteCascade) {
                socket.removeAllListeners();
                return;
            }
            try {
                Promise.resolve(self.delete(socket)).catch(error => {
                    console.error("[@cocreate/socket] Client disconnect cleanup failed:", error);
                });
            } catch (error) {
                console.error("[@cocreate/socket] Client disconnect cleanup failed:", error);
            }
        });

        socket.send(encode({
            execute: "connect", connectedKey: socket.pathname,
            socketId: socket.id,
            clientId: socket.clientId,
            clusterId: this.server.clusterId,
            serverId: this.server.id,
            workerId: this.server.workerId
        }, { operators: false, index: false }));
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

        // Server presence is registered by the worker itself, not by inbound peer sockets.
        if (socket.clientInfo?.type === 'server' && !socket.workerPresence) return;
        const workerId = Number(this.workerId ?? 0);
        const scope = { array: "clients", organizationId, host };
        const object = { uuid: clientId, active };
        if (active) {
            Object.assign(object, {
                clientId,
                type: socket.workerPresence ? 'server' : 'client',
                serverId: this.serverId
            });
            if (this.server.clusterId != null && this.server.clusterId !== '')
                object.clusterId = this.server.clusterId;
            if (socket.workerPresence) object.host = host;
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
                const fields = { ...object, $addToSet: { workers: workerId } };
                await execute({
                    execute: "db.object.update",
                    upsert: true,
                    object: fields
                });
                return;
            }

            await update({ $pull: { workers: workerId } }, { serverId: this.serverId });
            const empty = { workers: { $size: 0 }, serverId: this.serverId };
            const remaining = { workers: { $type: 'array', $not: { $size: 0 } }, serverId: this.serverId };
            // A reconnect can overlap the filtered update. Read back and repair
            // the flag if presence changed between selection and mutation.
            for (; ;) {
                const result = await execute({ execute: "db.object.read", object: { uuid: clientId } });
                const client = result?.object?.[0];
                if (!client) return;
                if (client.serverId !== this.serverId) return;
                const hasWorkers = client.workers.length > 0;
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

    async session({ organizationId, host, clientId, userId, session } = {}) {
        const scope = session?.scope;
        if (!organizationId || session?.status !== false || !["client", "user"].includes(scope)) {
            throw new TypeError("Session requires organizationId, scope, and status false");
        }
        if (scope === "client" ? !clientId : !userId) {
            throw new TypeError(`Session scope ${scope} requires ${scope === "client" ? "clientId" : "userId"}`);
        }

        const organization = this.organizations.get(organizationId);
        const clients = organization?.clients;
        const targetHost = host || organization?.host || this.server?.host;
        if (userId) {
            if (typeof this.authenticate?.execute !== "function") {
                throw new Error("Authenticate is required to remove a stored session");
            }
            await this.authenticate.execute({
                organizationId,
                host: targetHost,
                clientId,
                userId,
                session: { scope, status: false }
            });
        }
        if (!clients) return { success: true, invalidated: 0 };
        const targets = scope === "client"
            ? [clientId]
            : [...clients].filter(([, sockets]) =>
                [...sockets.values()].some(socket => socket.userId === userId)
            ).map(([targetClientId]) => targetClientId);

        let invalidated = 0;
        for (const targetClientId of targets) {
            const sockets = clients.get(targetClientId);
            if (!sockets) continue;
            const matched = [...sockets.values()].filter(socket =>
                (scope !== "user" || socket.userId === userId) &&
                (scope !== "client" || !userId || socket.userId === userId) &&
                (socket.userId != null || socket.expires != null || socket.authenticated === true)
            );
            if (!matched.length) continue;

            const targetUserId = userId ?? matched.find(socket => socket.userId)?.userId ?? null;
            for (const socket of matched) {
                const userSession = socket.userId && this.users?.get(socket.userId);
                userSession?.sockets.delete(socket.id);
                if (userSession && userSession.sockets.size === 0) {
                    clearTimeout(userSession.debounce);
                    this.users?.delete(socket.userId);
                }
                socket.userId = null;
                socket.expires = null;
                socket.authenticated = false;
                invalidated++;
            }

            await this.server?.send?.({
                execute: "session",
                organizationId,
                clientId: targetClientId,
                userId: targetUserId,
                session: { scope, status: false }
            });
        }
        return { success: true, invalidated };
    }

    get(socketId) {
        return this.sockets.get(socketId);
    }

    delete(socket) {
        const organizationId = socket.organizationId;
        const clientId = socket.clientId;
        const socketId = socket.id;

        const cleanup = [];
        const organization = this.organizations.get(organizationId);
        if (organization && organization.clients) {
            const clientSocketsMap = organization.clients.get(clientId);

            if (clientSocketsMap) {
                clientSocketsMap.delete(socketId);

                if (clientSocketsMap.size === 0) {
                    organization.clients.delete(clientId);
                    cleanup.push(this.saveClientPresence(socket, false));
                    cleanup.push(this.emitClientDisconnected(organizationId, clientId));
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
                    }, 10000);
                }
            }
        }

        // Explicit cleanup of listeners to protect V8 GC memory allocation bounds
        socket.removeAllListeners();
        return Promise.all(cleanup);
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
                    socket.send(encode({ execute: "disconnect", reason: "Shedding / Draining Process" }, { operators: false, index: false }));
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

            const cleanupWrites = [];
            for (const [clientId, sockets] of org.clients ?? []) {
                const socket = sockets.values().next().value;
                const write = socket && this.saveClientPresence(socket, false);
                if (write) cleanupWrites.push(write);
                cleanupWrites.push(this.emitClientDisconnected(orgId, clientId));
            }

            // 4. Remove the organization completely from the registry
            this.organizations.delete(orgId);

            // 5. Emit the global process event cascade (database pools close,
            // schedulers cancel, and usage buffers flush).
            const { propagate, ...eventDetails } = details;
            if (cleanupWrites.length) {
                void Promise.all(cleanupWrites).then(() => {
                    if (!this.organizations.has(orgId)) this.emitOrganizationDisconnected(orgId, eventDetails);
                }).catch(error => {
                    console.error(`[@cocreate/socket] Organization disconnect cleanup failed for ${orgId}:`, error);
                });
            } else {
                this.emitOrganizationDisconnected(orgId, eventDetails);
            }
        }
    }

    emitClientDisconnected(organizationId, clientId) {
        return this.server.emit('clientDisconnected', {
            organizationId,
            clientId,
            clusterId: this.server.clusterId,
            serverId: this.server.id,
            workerId: this.server.workerId,
            await: true
        });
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
                return socket.send(encode({ error: "Invalid binary payload" }, { operators: false, index: false }));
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
                return socket.send(encode({ error: "Invalid binary payload" }, { operators: false, index: false }));
            } finally {
                if (typeof socket.releaseEnvelope === 'function') socket.releaseEnvelope(complete);
                else releaseSocketSegments(socket, complete);
            }

            if (this.isDeferActive && isApplicationMessage(data)) {
                this.deferMessage(socket, data);
                return;
            }

            this.server.usage?.send?.({
                organizationId: socket.organizationId,
                type: "ingress",
                payload: data && typeof data === 'object' ? redactCredentials(data) : '[REDACTED]',
                bytes: complete.legacy?.byteLength ?? (complete.json.length + complete.binaries.reduce((size, binary) => size + binary.byteLength, 0))
            });

            if (typeof data.execute === 'string' && data.execute.trim()) {
                await this.Message(socket, data);
            } else {
                data.error = "execute is required";
                return socket.send(encode({
                    execute: data.execute,
                    uuid: data.uuid,
                    error: data.error,
                    ...(data.organizationBalance === false ? { organizationBalance: false } : {}),
                    response: true,
                    success: false
                }, { operators: false, index: false }));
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


            // Connection identity and scope are authoritative; never accept per-message overrides.
            if (socket.userId) data.userId = socket.userId;
            else delete data.userId;
            data.socketId = socket.id;
            data.clientId = socket.clientId;
            data.organizationId = organizationId;
            // Send uses host as the transport endpoint. Keep an already-resolved DB
            // scope intact and only use the socket host for unresolved requests.
            if (data.execute?.startsWith('db.') && data.storage !== undefined && data.database !== undefined) delete data.host;
            else data.host = socket.host;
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
                return socket.send(encode({
                    execute: data.execute,
                    uuid: data.uuid,
                    error: data.error,
                    ...(data.organizationBalance === false ? { organizationBalance: false } : {}),
                    response: true,
                    success: false
                }, { operators: false, index: false }));
            }

            if (socket.authenticated && socket.expires && Date.now() >= socket.expires) {
                await this.session({
                    organizationId,
                    clientId: socket.clientId,
                    userId: socket.userId || undefined,
                    session: { scope: "client", status: false }
                });
                return;
            }

            const authorizeService = this.authorize;
            if (authorizeService) {
                if (!Object.hasOwn(data, 'apiKey') && socket.apiKey) data.apiKey = socket.apiKey;
                const authorized = await authorizeService.request(data);
                if (!authorized) {
                    data.error = "authorization failed";
                    return socket.send(encode({
                        execute: data.execute,
                        uuid: data.uuid,
                        error: data.error,
                        ...(data.organizationBalance === false ? { organizationBalance: false } : {}),
                        response: true,
                        success: false
                    }, { operators: false, index: false }));
                }
            } // End of Authorization Block
            delete data.apiKey;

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
                    if (response) {
                        const payload = { ...response, socketId: socket.id, clientId: socket.clientId, organizationId };
                        delete payload.apiKey;
                        delete payload.authenticated;
                        const frameSize = getSocketFrameSize(this.server.config.get('socket.frameSize'));
                        if (typeof socket.sendEnvelope === 'function') await socket.sendEnvelope(payload, { operators: false, frameSize });
                        else await sendSocketSegments(socket, encodeSegments(payload, { operators: false }), { frameSize });
                    }
                    return;
                }
                const retryTimeout = Number(this.config?.retry?.timeout) > 0
                    ? Number(this.config.retry.timeout)
                    : defaultSocketConfig.retry.timeout;
                if (this.peerRequests.size >= 2048) {
                    await socket.send(encode({
                        execute: data.execute, uuid: data.uuid,
                        response: true, success: false, error: ['Peer request capacity reached']
                    }, { operators: false, index: false }));
                    return;
                }
                let resolvePeerRequest;
                const promise = new Promise(resolve => { resolvePeerRequest = resolve; });
                peerRequest = {
                    promise, resolve: resolvePeerRequest, response: null,
                    expires: Infinity, retention: retryTimeout
                };
                this.peerRequests.set(peerRequestKey, peerRequest);
            }
            try {
                await receiveMessage(data, {
                    pendingRequests: this.pendingRequests,
                    emit: (event, payload) => this.emit(event, payload),
                    respondOnUUID: true,
                    execute: async (moduleName, payload) => {
                        if (payload.execute === "session") return this.session(payload);
                        const module = this.server[moduleName];
                        if (typeof module?.execute === "function")
                            return module.execute(payload);
                        if (typeof module?.send === "function")
                            return module.send(payload);
                        return undefined;
                    },
                    respond: response => {
                        const payload = {
                            ...response,
                            clusterId: this.server.clusterId,
                            serverId: this.server.id,
                            workerId: this.server.workerId
                        };
                        if (peerRequest) peerRequest.response = payload;
                        delete payload.apiKey;
                        delete payload.authenticated;
                        const frameSize = getSocketFrameSize(this.server.config.get('socket.frameSize'));
                        return typeof socket.sendEnvelope === 'function'
                            ? socket.sendEnvelope(payload, { operators: false, frameSize })
                            : sendSocketSegments(socket, encodeSegments(payload, { operators: false }), { frameSize });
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

    async request(sockets, data) {
        const candidates = [...sockets];
        const timeoutMs = this.config?.retry?.timeout ?? defaultSocketConfig.retry.timeout;
        const payload = { ...data, uuid: data?.uuid || uuid(), request: true };
        const { uuid: requestId } = payload;
        if (this.pendingRequests.has(requestId))
            throw new Error(`A Socket request with UUID ${requestId} is already pending.`);

        let timer;
        let cleanup;
        const response = new Promise((resolve, reject) => {
            const listener = value => {
                cleanup();
                resolve(value);
            };
            this.pendingRequests.set(requestId, {
                listener,
                request: payload,
                accept: value => value.response === true && candidates.some(socket =>
                    socket.id === value.socketId &&
                    socket.clientId === value.clientId &&
                    socket.organizationId === value.organizationId)
            });
            this.once(requestId, listener);
            cleanup = () => {
                clearTimeout(timer);
                eventsOff(requestId, listener);
                this.pendingRequests.delete(requestId);
            };
            if (Number.isFinite(timeoutMs) && timeoutMs > 0) {
                timer = setTimeout(() => {
                    cleanup();
                    reject(new Error(`Socket request ${requestId} timed out after ${timeoutMs} ms.`));
                }, timeoutMs);
            }
        });
        // The timeout can fire while transport writes are still pending.
        response.catch(() => { });

        const sent = Symbol("socket-request-sent");
        const transmission = Promise.resolve()
            .then(() => this.send(candidates, payload))
            .then(delivery => {
                if (!delivery)
                    throw new Error("No Socket recipients for request " + requestId + ".");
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

    async send(sockets, data) {
        const frameSize = getSocketFrameSize(this.server.config.get('socket.frameSize'));
        const encodingOptions = { operators: false };
        const payload = { ...data };
        delete payload.broadcast;
        if (await this.authorize?.request(payload) !== true) return false;
        delete payload.apiKey;
        delete payload.authenticated;
        for (const socket of sockets) {
            if (socket.readyState !== 1) continue;
            let bytes;
            try {
                bytes = typeof socket.sendEnvelope === 'function'
                    ? await socket.sendEnvelope(payload, { ...encodingOptions, frameSize })
                    : await sendSocketSegments(socket, encodeSegments(payload, encodingOptions), { frameSize, deadline: encodingOptions.deadline });
            } catch (error) {
                console.error('[@cocreate/socket] Socket write failed:', error);
                continue;
            }
            if (!bytes) continue;
            this.server.emit("notification", { sent: [socket.clientId] });
            this.server.usage?.send?.({ organizationId: socket.organizationId, type: "egress", payload, bytes });
            return { socket, bytes };
        }
        return false;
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
