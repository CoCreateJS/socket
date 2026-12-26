import { test } from "node:test";
import assert from "node:assert/strict";
import { SocketServer } from "../../src/server.js";
import { SocketClient } from "../../src/client.js";
import { decodeSegments } from "@cocreate/coson";
import { receiveSocketSegment, releaseSocketSegments } from "../../src/core/transport.js";

function serverFixture(timeoutMs = 10000) {
    const server = Object.create(SocketServer.prototype);
    Object.assign(server, {
        pendingRequests: new Map(),
        config: { retry: { timeout: timeoutMs } },
        server: {
            id: "server", workerId: 1,
            config: { get: () => undefined },
            usage: { send() {} }
        },
        organizations: new Map(),
        sockets: new Map()
    });
    return server;
}

function candidateSocket(id = "target-socket", clientId = "target-client") {
    return { id, clientId, organizationId: "org", readyState: 1 };
}

function responseSocket(onResponse) {
    const receiver = {};
    return {
        readyState: 1,
        send(frame, _options, callback) {
            const complete = receiveSocketSegment(receiver, frame, typeof frame !== "string");
            if (complete) {
                const response = decodeSegments(complete, { operators: true });
                releaseSocketSegments(receiver, complete);
                onResponse(response);
            }
            callback?.();
        }
    };
}

function acceptedSocket(candidate) {
    return {
        id: candidate.id,
        clientId: candidate.clientId,
        organizationId: candidate.organizationId,
        host: "example.test",
        send(frame, _options, callback) {
            this.frames.push(frame);
            callback?.();
        },
        frames: []
    };
}

function decodeFrames(socket) {
    const receiver = {};
    const messages = [];
    for (const frame of socket.frames) {
        const complete = receiveSocketSegment(receiver, frame, typeof frame !== "string");
        if (!complete) continue;
        messages.push(decodeSegments(complete, { operators: false }));
        releaseSocketSegments(receiver, complete);
    }
    return messages;
}

test("server requests correlate a response and remove the UUID listener", async () => {
    const server = serverFixture();
    const socket = candidateSocket();
    server.send = async (sockets, payload) => {
        assert.deepEqual(sockets, [socket]);
        queueMicrotask(() => server.emit(payload.uuid, {
            uuid: payload.uuid,
            clientId: socket.clientId,
            socketId: socket.id,
            organizationId: socket.organizationId,
            response: true,
            result: "client-result"
        }));
        return { socket, bytes: 1 };
    };

    const response = await server.request([socket], { execute: "browser.query" });
    assert.equal(typeof response.uuid, "string");
    assert.equal(response.result, "client-result");
    assert.equal(server.pendingRequests.size, 0);
});

test("server request timeouts remove the one-time listener", async () => {
    const server = serverFixture(5);
    const socket = candidateSocket();
    server.send = async () => ({ socket, bytes: 1 });

    await assert.rejects(
        server.request([socket], { execute: "browser.query" }),
        /timed out/
    );
    assert.equal(server.pendingRequests.size, 0);
});

test("server request timeout can abort while transport transmission is pending", async () => {
    const server = serverFixture(5);
    server.send = () => new Promise(() => {});

    await assert.rejects(
        server.request([candidateSocket()], { execute: "browser.query" }),
        /timed out/
    );
    assert.equal(server.pendingRequests.size, 0);
});

test("server incoming requests execute once, publish the full path, and respond on the accepted socket", async t => {
    const server = serverFixture();
    const socket = acceptedSocket(candidateSocket("socket-1", "client-1"));
    const path = "echo.object.read";
    const seen = [];
    let executions = 0;
    const listener = payload => seen.push(payload.execute);
    server.once(path, listener);
    server.server.echo = {
        async execute(payload) {
            executions++;
            assert.equal(payload.value, 4);
            return { success: true, value: payload.value + 1 };
        }
    };
    t.after(() => server.off(path, listener));

    await server.Message(socket, { execute: path, uuid: "request-1", request: true, value: 4 });

    assert.equal(executions, 1);
    assert.deepEqual(seen, [path]);
    const [response] = decodeFrames(socket);
    assert.equal(response.uuid, "request-1");
    assert.equal(response.response, true);
    assert.equal(response.value, 5);
});

test("server execution failures return a correlated error response on the accepted socket", async () => {
    const server = serverFixture();
    const socket = acceptedSocket(candidateSocket("socket-1", "client-1"));
    server.server.fail = { execute: async () => { throw new Error("module failed"); } };

    await server.Message(socket, { execute: "fail.run", uuid: "failed-request", request: true });

    const [response] = decodeFrames(socket);
    assert.equal(response.uuid, "failed-request");
    assert.equal(response.response, true);
    assert.equal(response.success, false);
    assert.deepEqual(response.error, ["module failed"]);
});

test("server incoming UUID responses resolve without module execution", async t => {
    const server = serverFixture();
    let executions = 0;
    let resolved;
    const listener = payload => { resolved = payload; };
    server.pendingRequests.set("pending-1", {
        listener,
        accept: payload => payload.socketId === "socket-1"
    });
    server.once("pending-1", listener);
    server.server.db = { execute: async () => { executions++; } };
    const socket = {
        id: "socket-1", clientId: "client-1", organizationId: "org", host: "example.test"
    };

    await server.Message(socket, {
        execute: "db.object.read", uuid: "pending-1", response: true
    });
    await new Promise(resolve => setImmediate(resolve));
    assert.equal(executions, 0);
    assert.equal(resolved.uuid, "pending-1");
});

test("server initiated requests complete through the client module and return on the same socket", async t => {
    const server = serverFixture();
    const candidate = candidateSocket("target-socket", SocketClient.clientId);
    const accepted = acceptedSocket(candidate);
    const previous = globalThis.CoCreate;
    globalThis.CoCreate = {
        browser: { execute: async payload => ({ success: true, value: payload.value * 2 }) }
    };
    const transport = responseSocket(response => {
        queueMicrotask(() => server.Message(accepted, response));
    });
    server.send = async (sockets, payload) => {
        assert.deepEqual(sockets, [candidate]);
        await SocketClient.Message(transport, payload);
        return { socket: candidate, bytes: 1 };
    };
    t.after(() => {
        if (previous === undefined) delete globalThis.CoCreate;
        else globalThis.CoCreate = previous;
    });

    const [first, second] = await Promise.all([
        server.request([candidate], { execute: "browser.query", value: 3 }),
        server.request([candidate], { execute: "browser.query", value: 7 })
    ]);
    assert.equal(first.value, 6);
    assert.equal(second.value, 14);
    assert.equal(server.pendingRequests.size, 0);
});
