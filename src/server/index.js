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

import { EventEmitter } from 'node:events';
import { WebSocket, WebSocketServer } from 'ws';
import { URL } from 'node:url';
import Config from '@cocreate/config';
import { addAwareness, clearAwareness, getAwareness, removeAwareness } from '@cocreate/utils/awareness';
import { SegmentReceiver } from '@cocreate/utils/segments';
import { encodeSegments, decode, decodeSegments } from '@cocreate/coson';
import { sendSocketSegments, receiveSocketSegment, releaseSocketSegments, clearSocketSegments } from '../transport.js';

const defaultSocketConfig = { defer: { memory: { on: 85, off: 80 }, duration: 3000 } };
const socketProtocolMethods = new Set(['connect', 'disconnect', 'defer', 'heartbeat', 'ping', 'pong']);

function mergeConfig(target, source) {
    for (const [key, value] of Object.entries(source || {})) {
        if (value && typeof value === 'object' && !Array.isArray(value)) {
            target[key] = mergeConfig({ ...(target[key] || {}) }, value);
        } else if (value !== undefined) target[key] = value;
    }
    return target;
}

function isApplicationMessage(data) {
    return Boolean((data?.method || data?.endpoint) &&
        !(data.method && socketProtocolMethods.has(data.method)));
}

/**
 *
 * @public
 * @environment server
 */
export class SocketServer extends EventEmitter {
    constructor(server, socketConfig = defaultSocketConfig) {
        super();

        // Cache reference to primary server process manager - Must be defined
        this.server = server;
        this.serverId = server.id;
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
        this.sockets = new Map();
        this.awareness = new Map();
        this.users = new Map();

        // Extract isolated helper properties directly from the server instance
        this.authenticate = server.authenticate;
        this.authorize = server.authorize;

        Config.prompt({ organization_id: { prompt: "Enter your organization_id: " } });

        this.wss = new WebSocketServer({ noServer: true });

        // We use bound prototype methods instead of inline closures to prevent scope leakage
        this.wss.on("headers", this._handleHeaders.bind(this));
        this.wss.on("error", this._handleWssError.bind(this));

        this.upgradeWss = this._upgradeWss.bind(this);
        this.upgradeWs = this._upgradeWs.bind(this);
        this.attachedHttp = null;
        this.attachedHttps = null;
        this.attach();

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

    close() {
        clearInterval(this.heartbeatInterval);
        this.wss.close();
    }

    attach() {
        if (this.server.https && this.attachedHttps !== this.server.https) {
            this.server.https.on("upgrade", this.upgradeWss);
            this.attachedHttps = this.server.https;
        }
        if (this.server.http && this.attachedHttp !== this.server.http) {
            this.server.http.on("upgrade", this.upgradeWs);
            this.attachedHttp = this.server.http;
        }
        return this;
    }

    _handleHeaders(headers, request) {
        headers.push("Access-Control-Allow-Origin: *");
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
        const socketConfig = mergeConfig({}, defaultSocketConfig);
        const systemConfig = await Config.get('socket');
        if (systemConfig) mergeConfig(socketConfig, systemConfig);
        if (server.organization_id) {
            const databaseConfig = await Config.query({
                type: 'socket',
                organization_id: server.organization_id,
                server: server.host,
                cluster: server.cluster_id,
                worker: server.workerId
            }, server.crud);
            if (databaseConfig) mergeConfig(socketConfig, databaseConfig);
        }
        return new SocketServer(server, socketConfig);
    }

    updateDeferState(data = {}) {
        const on = Number(this.deferConfig.memory?.on);
        const off = Number(this.deferConfig.memory?.off);
        const max = Number(data.memory?.max);
        const min = Number(data.memory?.min);
        if (!Number.isFinite(on) || !Number.isFinite(off) || off < 0 || off >= on || on > 100) return;
        if (!this.isDeferActive && Number.isFinite(max) && max >= on) this.isDeferActive = true;
        else if (this.isDeferActive && Number.isFinite(min) && min <= off) this.isDeferActive = false;
    }

    deferMessage(socket, data) {
        const configuredDuration = Number(this.deferConfig.duration);
        const duration = Number.isFinite(configuredDuration) && configuredDuration >= 0
            ? configuredDuration
            : 3000;
        this._safeSend(socket, {
            method: 'defer',
            duration,
            uuid: data.uuid,
            clientId: data.clientId,
            frameId: data.frameId,
            broadcastSender: false
        });
    }

    upgrade(request, socket, head, protocol) {
        const self = this;

        const host = request.headers.host || "localhost";
        const parsedUrl = new URL(request.url, `http://${host}`);

        // .filter(Boolean) removes empty strings, protecting against trailing slashes!
        const paths = parsedUrl.pathname.split("/").filter(Boolean);
        // Grab the FIRST segment as the organization_id (e.g., /org_123/namespace/room -> org_123)
        const organization_id = paths[0];

        this.wss.handleUpgrade(request, socket, head, async function (socket) {
            if (organization_id) {
                let organization = self.organizations.get(organization_id);
                let organizationBalance = self.organizationBalances.get(organization_id);
                if (self.server?.tls?.checkOrganizationAccess) {
                    const access = await self.server.tls.checkOrganizationAccess(host);
                    if (access.organization_id === organization_id) {
                        if (access.allowed === false) {
                            organizationBalance = false;
                            self.organizationBalances.set(organization_id, false);
                        } else {
                            organizationBalance = true;
                            self.organizationBalances.delete(organization_id);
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
                        method: "Access Denied",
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

                socket.organization_id = organization_id;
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
                        const { user_id, expires } =
                            await authService.decodeToken(
                                options.token,
                                organization_id,
                                options.clientId,
                                socket.host
                            );
                        const userStatus = {
                            socket,
                            method: "userStatus",
                            host: socket.host,
                            user_id: options.user_id,
                            clientId: options.clientId,
                            userStatus: "off",
                            organization_id
                        };
                        if (user_id) {
                            options.user_id = user_id;
                            socket.user_id = user_id;
                            socket.expires = expires;
                            userStatus.userStatus = "on";
                            self.server.emit("notification.user", socket);
                        }

                        self.server.emit("userStatus", userStatus);

                        self.onWebSocket(socket);
                    } else self.onWebSocket(socket);
                }
            } else {
                self._safeSend(socket, {
                    method: "Access Denied",
                    error: "An organization_id is required"
                });
            }
        });
    }

    onWebSocket(socket) {
        const self = this;
        socket.segmentReceiver = new SegmentReceiver();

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

        this._safeSend(socket, { method: "connect", connectedKey: socket.pathname });
    }

    add(socket) {
        let organization_id = socket.organization_id;

        let organization = this.organizations.get(organization_id);
        const firstConnection = !organization || !organization.isRegistered;
        if (!organization) {
            organization = {
                status: true,
                isRegistered: true,
                organizationBalance: this.organizationBalances.get(organization_id),
                clients: new Map(),
                debounce: null
            };

            this.organizations.set(organization_id, organization);

        this.server.emit("object.update", {
                method: "object.update",
                host: socket.host,
                array: "organizations",
                object: {
                    _id: organization_id,
                    ["$addToSet.activeHost"]: socket.socketUrl
                },
                organization_id
            });

        } else {
            clearTimeout(organization.debounce);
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
        this.clients.get(socket.clientId).set(socket.id, socket);
        organization.clients.get(socket.clientId).set(socket.id, socket);

        if (firstConnection) {
            process.emit('orgConnected', organization_id, { organization_id, workerId: this.workerId });
        }

        if (socket.user_id) {
            this.server.emit("userStatus", {
                socket,
                host: socket.host,
                user_id: socket.user_id,
                clientId: socket.clientId,
                userStatus: "on",
                organization_id
            });

            let userSession = this.users.get(socket.user_id);

            if (!userSession) {
                userSession = { sockets: new Map(), debounce: null };
                this.users.set(socket.user_id, userSession);
            } else {
                clearTimeout(userSession.debounce);
            }
            userSession.sockets.set(socket.id, socket);
        }
    }

    setAwareness(socket, references) {
        if (!socket?.organization_id || !socket?.clientId || this.sockets.get(socket.id) !== socket) return;
        addAwareness(this.awareness, socket.organization_id, references, socket.clientId);
    }

    registerAwareness(data) {
        if (!Array.isArray(data.awareness) || data.success === false || data.error) return;
        const socket = this.sockets.get(data.socketId);
        if (!socket || socket.organization_id !== data.organization_id || socket.clientId !== data.clientId) return;
        if (data.serverId && data.serverId !== this.serverId) return;
        if (data.workerId != null && this.workerId != null && String(data.workerId) !== String(this.workerId)) return;
        this.setAwareness(socket, data.awareness);
    }

    getAwarenessClients(data) {
        const clients = new Map();
        const organization = this.organizations.get(data.organization_id);
        const origin = (!data.serverId || data.serverId === this.serverId) &&
            (data.workerId == null || this.workerId == null || String(data.workerId) === String(this.workerId)) &&
            this.sockets.get(data.socketId);
        const clientIds = /\.(create|update|delete)$/.test(data.method)
            ? getAwareness(this.awareness, data.organization_id, data.awareness) : new Set();
        if (origin && origin.organization_id === data.organization_id) clientIds.add(origin.clientId);
        for (const clientId of clientIds) {
            const sockets = [...organization?.clients?.get(clientId)?.values() ?? []];
            if (origin?.organization_id === data.organization_id && origin.clientId === clientId) {
                clients.set(clientId, [origin, ...sockets.filter(socket => socket !== origin)]);
            } else if (sockets.length) clients.set(clientId, sockets);
        }
        return clients;
    }

    getClients(data) {
        try {
            if (Array.isArray(data.awareness)) return this.getAwarenessClients(data);
            if (data.broadcast === "false") data.broadcast = false;

            const clients = new Map();
            const organization = this.organizations.get(data.organization_id);
            const clientsMap = organization?.clients || new Map();
            const clientIds = Array.isArray(data.clientId)
                ? data.clientId
                : data.clientId
                    ? [data.clientId]
                    : [];
            const socketById = this.sockets.get(data.socketId);
            const origin = socketById?.organization_id === data.organization_id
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

            if (data.broadcast) {
                for (const [clientId, clientSocketsMap] of clientsMap.entries()) {
                    addClient(
                        clientId,
                        clientSocketsMap,
                        origin?.clientId === clientId ? origin : undefined
                    );
                }
            } else if (origin) {
                addClient(
                    origin.clientId,
                    clientsMap.get(origin.clientId),
                    origin
                );
            } else {
                for (const clientId of clientIds) {
                    addClient(clientId, clientsMap.get(clientId));
                }
            }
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
            console.error("[SocketServer] Error in get method:", error);
            return new Map();
        }
    }

    get(socketId) {
        return this.sockets.get(socketId);
    }

    delete(socket) {
        const organization_id = socket.organization_id;
        const clientId = socket.clientId;
        const socketId = socket.id;

        const organization = this.organizations.get(organization_id);
        if (organization && organization.clients) {
            const clientSocketsMap = organization.clients.get(clientId);

            if (clientSocketsMap) {
                clientSocketsMap.delete(socketId);

                if (clientSocketsMap.size === 0) {
                    organization.clients.delete(clientId);
                    removeAwareness(this.awareness, organization_id, clientId);
                }

                if (organization.clients.size === 0) {
                    this.server.emit("object.update", {
                        method: "object.update",
                        host: socket.host,
                        array: "organizations",
                        object: {
                            _id: organization_id,
                            ["$pull.activeHost"]: socket.socketUrl
                        },
                        organization_id
                    });

                    // We implement a resilient 60-second grace period (instead of 10 seconds)
                    // to gracefully handle page refreshes, cellular/Wi-Fi toggles, or fast disconnect-reconnect tunnels.
                    clearTimeout(organization.debounce);

                    organization.debounce = setTimeout(() => {
                        const currentOrg = this.organizations.get(organization_id);
                        if (currentOrg && currentOrg.clients.size === 0) {
                            currentOrg.isRegistered = false;

                            this.organizations.delete(organization_id);

                            // Dispatched locally: Cascades teardown across databases, schedulers, and metrics.
                            this.emitOrganizationDisconnected(organization_id, {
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

        if (socket.user_id) {
            const userSession = this.users.get(socket.user_id);
            if (userSession) {
                userSession.sockets.delete(socketId);

                if (userSession.sockets.size === 0) {
                    clearTimeout(userSession.debounce);
                    userSession.debounce = setTimeout(() => {
                        this.users.delete(socket.user_id);
                        this.server.emit("userStatus", {
                            socket,
                            user_id: socket.user_id,
                            host: socket.host,
                            clientId: socket.clientId,
                            userStatus: "off",
                            organization_id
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
                    method: 'organization.evicted',
                    organization_id: orgId,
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
                    this._safeSend(socket, { method: "disconnect", reason: "Shedding / Draining Process" });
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
                if (socket.user_id) {
                    const userSession = this.users.get(socket.user_id);
                    if (userSession) {
                        userSession.sockets.delete(socket.id);
                        if (userSession.sockets.size === 0) {
                            clearTimeout(userSession.debounce);
                            this.users.delete(socket.user_id);
                        }
                    }
                }
            }

            // 4. Remove the organization completely from the registry
            this.organizations.delete(orgId);

            // 5. Emit the global process event cascade (database pools close,
            // schedulers cancel, and usage buffers flush).
            const { propagate, ...eventDetails } = details;
            this.emitOrganizationDisconnected(orgId, eventDetails);
        }
    }

    emitOrganizationDisconnected(organization_id, details = {}) {
        const event = {
            organization_id,
            reason: details.reason || 'evicted',
            ...details,
            workerId: this.workerId
        };

        process.emit('orgDisconnected', organization_id, event);
    }

    setOrganizationBalance(data = {}, options = {}) {
        const organization_id = data.organization_id;
        const numericBalance = Number(data.balance);
        const organizationBalance = typeof data.organizationBalance === 'boolean'
            ? data.organizationBalance
            : Number.isFinite(numericBalance)
                ? numericBalance > 0
                : undefined;
        if (!organization_id || typeof organizationBalance !== 'boolean') return;

        if (organizationBalance === false) {
            this.organizationBalances.set(organization_id, false);
        } else {
            this.organizationBalances.delete(organization_id);
        }
        const organization = this.organizations.get(organization_id);
        if (organization) {
            organization.organizationBalance = organizationBalance;
            organization.balance = data.balance;
            organization.error = organizationBalance
                ? undefined
                : 'Organization balance depleted';
        }

        if (organizationBalance === false) {
            this.destroyOrganizations(organization_id, {
                reason: 'balance',
                organizationBalance: false,
                balance: data.balance,
                currency: data.currency,
                propagate: options.propagate === true
            });
        } else if (options.propagate === true && typeof this.server?.send === 'function') {
            Promise.resolve(this.server.send({
                method: 'organization.balance',
                organization_id,
                organizationBalance: true,
                balance: data.balance,
                currency: data.currency
            })).catch(error => {
                console.error(
                    `[@cocreate/socket] Failed to propagate balance for ${organization_id}:`,
                    error
                );
            });
        }
    }

    getOrganizationBalance(organization_id) {
        return this.organizationBalances.get(organization_id);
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
            const complete = receiveSocketSegment(socket, message, isBinary);
            if (!complete) return;

            let data;
            try {
                data = complete.legacy
                    ? decode(complete.legacy, { operators: false })
                    : decodeSegments(complete, { operators: false });
            } catch (err) {
                return this._safeSend(socket, { error: "Invalid binary payload" });
            } finally {
                releaseSocketSegments(socket, complete);
            }

            if (this.isDeferActive && isApplicationMessage(data)) {
                this.deferMessage(socket, data);
                return;
            }

            this.server.usage.send({
                organization_id: socket.organization_id,
                type: "ingress",
                payload: complete.legacy || complete.json,
                bytes: complete.legacy?.byteLength ?? (complete.json.length + complete.binaries.reduce((size, binary) => size + binary.byteLength, 0))
            });

            if (data.method || data.endpoint) {
                await this.Message(socket, data);
            } else {
                data.error = "method or endpoint is required";
                return this._safeSend(socket, data);
            }
        } catch (e) {
            console.log(e);
        }
    }

    async Message(socket, data) {
        try {
            const organization_id = socket.organization_id;


            // Connection identity and scope are authoritative; never accept per-message overrides.
            if (socket.user_id) data.user_id = socket.user_id;
            else delete data.user_id;
            data.socketId = socket.id;
            data.clientId = socket.clientId;
            data.organization_id = organization_id;
            data.host = socket.host;
            delete data.worker;
            delete data.workerId;
            delete data.server;
            delete data.serverId;
            delete data.cluster;
            delete data.clusterId;
            delete data.awareness;
            // Storage authorization may change organization_id; replies still belong to this connection.
            data.replyOrganizationId = organization_id;

            const organization = this.organizations.get(organization_id);
            if (organization && organization.organizationBalance == false) {
                data.organizationBalance = false;
                data.error = organization.error;
                return this._safeSend(socket, data);
            }

            if (
                socket.user_id &&
                socket.expires &&
                new Date(new Date().toISOString()).getTime() >= socket.expires
            ) {
                await this.server.send({
                    method: "updateUserStatus",
                    user_id: socket.user_id,
                    host: socket.host,
                    clientId: data.clientId,
                    userStatus: "off",
                    socketId: data.socketId,
                    organization_id
                });
                socket.user_id = socket.expires = null;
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

                const authorized = await authorizeService.check(
                    data,
                    socket.user_id
                );
                let errors = {};
                if (authorized === false) {
                    data.error = "authorization failed";
                    return this._safeSend(socket, data);
                } else if (authorized.serverOrganization === false) {
                    organization.status = errors.status = false;
                    organization.serverOrganization = false;
                    organization.error = authorized.error;
                } else if (authorized.serverStorage === false) {
                    data.database = process.env.organization_id;
                    data.organization_id = process.env.organization_id;

                    const authorized2 = await authorizeService.check(
                        data,
                        socket.user_id
                    );
                    if (!authorized2 || authorized2.error) {
                        organization.status = errors.status = false;
                        organization.error = errors.error = authorized.error;
                        if (authorized2.serverOrganization === false) {
                            organization.serverOrganization = false;
                        }
                        if (authorized2.serverStorage === false) {
                            organization.serverStorage = false;
                        }
                    }
                } else if (authorized.error) {
                    organization.status = false;
                    organization.error = authorized.error;
                }

                if (organization && organization.status === false) {
                    data.serverOrganization = organization.serverOrganization;
                    data.serverStorage = organization.serverStorage;
                    data.organizationBalance = organization.organizationBalance;
                    data.error = organization.error;
                    return this._safeSend(socket, data);
                }

                if (authorized.authorized) data = authorized.authorized;
            } // End of Authorization Block

            const moduleName = data.method?.split(".")[0];
            // Dispatch built-in services directly; registered application methods use server.on().
            if (data.api) {
                await this.server.api.send(data);
            } else if (data.method === "crdt" || data.method === "cursor") {
                this.server.send(data);
            } else if (["storage", "database", "array", "index", "object"].includes(moduleName)) {
                await this.server.crud.send(data);
            } else if (moduleName === "workflow") {
                await this.server.workflow.run(data);
            } else {
                this.server.emit(data.method, data);
            }

        } catch (e) {
            console.log(e);
        }
    }

    async send(data, options = { operators: false }) {
        data = { ...data };
        delete data.replyOrganizationId;
        this.registerAwareness(data);

        if (data.method === 'organization.balance') {
            this.setOrganizationBalance(data, { propagate: false });
            return;
        }

        if (data.method === 'organization.evicted') {
            if (
                typeof data.organizationBalance === 'boolean' ||
                Number.isFinite(Number(data.balance))
            ) {
                this.setOrganizationBalance(data, { propagate: false });
            } else {
                this.destroyOrganizations(data.organization_id, {
                    reason: data.reason || 'evicted',
                    propagate: false
                });
            }
            return;
        }

        for (const property of [
            "broadcast",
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
            !data.method.endsWith(".read") &&
            data.method !== "updateUserStatus" &&
            data.method !== "userStatus" &&
            data.method !== "crdt" &&
            data.method !== "cursor"
        ) {
            let logPayload = {
                method: data.method,
                organization_id: data.organization_id,
                user_id: data.user_id,
                timestamp: new Date().toISOString()
            };

            if (data.endpoint) logPayload.endpoint = data.endpoint;
            if (data.array) logPayload.array = data.array;

            if (data.object) {
                if (Array.isArray(data.object)) {
                    const skeletonArray = [];
                    for (const item of data.object) {
                        if (item && item._id) skeletonArray.push({ _id: item._id });
                    }
                    if (skeletonArray.length > 0) logPayload.object = skeletonArray;
                } else if (data.object._id) {
                    logPayload.object = { _id: data.object._id };
                }
            }

            this.server.emit("object.create", {
                method: "object.create",
                host: data.host,
                array: "activities",
                log: false,
                object: logPayload,
                organization_id: data.organization_id
            });
        }

        const clients = this.getClients(data);
        let cleanData = { ...data };
        if (cleanData.filter?.query) {
            cleanData.filter = { ...cleanData.filter, query: { ...cleanData.filter.query } };
        }
        if (Array.isArray(data.awareness)) cleanData.broadcastClient = true;

        if (
            cleanData.filter &&
            cleanData.filter.query &&
            cleanData.filter.query._id &&
            cleanData.filter.query._id.$eq === "$user_id"
        ) {
            delete cleanData.filter.query._id;
        }

        for (const [clientId, sockets] of clients) {
            const sessionSocket = sockets[0];
            if (!sessionSocket) continue;

            let finalDataObj = cleanData;

            if (this.authorize) {
                const authResult = await this.authorize.check(
                    cleanData,
                    sessionSocket.user_id
                );

                if (authResult === false) {
                    continue;
                }

                if (authResult !== true && authResult && authResult.authorized) {
                    finalDataObj = { ...authResult.authorized };

                    if (
                        finalDataObj.filter &&
                        finalDataObj.filter.query &&
                        finalDataObj.filter.query._id &&
                        finalDataObj.filter.query._id.$eq === "$user_id"
                    ) {
                        delete finalDataObj.filter.query._id;
                    }

                }
            }

            for (const recipientSocket of sockets) {
                const bytes = await this._safeSend(recipientSocket, finalDataObj, options);
                if (!bytes) continue;

                sent.push(clientId);
                this.server.usage.send({
                    organization_id: recipientSocket.organization_id,
                    type: "egress",
                    payload: finalDataObj,
                    bytes
                });
                break;
            }
        }

        this.server.emit("notification", { sent });
    }

    // Helper to send payloads safely on valid connections without throwing frame failures
    async _safeSend(socket, payload, options = { operators: false }) {
        try {
            if (socket && socket.readyState === WebSocket.OPEN) {
                return await sendSocketSegments(socket, encodeSegments(payload, options));
            }
        } catch (err) {
            console.error("[@cocreate/socket] Error safely writing to socket:", err);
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
