import { test } from "node:test";
import assert from "node:assert/strict";
import { SocketServer } from "../../src/server/index.js";
import { SocketClient } from "../../src/client/index.js";
import { decodeSegments } from "@cocreate/coson";
import { receiveSocketSegment, releaseSocketSegments } from "../../src/transport.js";

function serverFixture() {
    const server = Object.create(SocketServer.prototype);
    Object.assign(server, {
        pendingRequests: new Map(),
        server: { id: "server", workerId: 1, usage: { send() {} } },
        organizations: new Map(),
        sockets: new Map()
    });
    return server;
}

test("server requests correlate a response and remove the UUID listener", async () => {
    const server = serverFixture();
    server.send = async payload => {
        queueMicrotask(() => server.emit(payload.uuid, {
            uuid: payload.uuid,
            clientId: "target-client",
            socketId: "target-socket",
            response: true,
            result: "client-result"
        }));
        return ["target-client"];
    };

    const response = await server.request({
        execute: "browser.query",
        clientId: "target-client",
        socketId: "target-socket"
    }, { timeoutMs: 500 });
    assert.equal(typeof response.uuid, "string");
    assert.equal(response.result, "client-result");
    assert.equal(server.pendingRequests.size, 0);
});

test("server request timeouts remove the one-time listener", async () => {
    const server = serverFixture();
    server.send = async () => ["target-client"];

    await assert.rejects(
        server.request({ execute: "browser.query", clientId: "target-client" }, { timeoutMs: 5 }),
        /timed out/
    );
    assert.equal(server.pendingRequests.size, 0);
});

test("server request timeout can abort while transport transmission is pending", async () => {
    const server = serverFixture();
    server.send = () => new Promise(() => {});

    await assert.rejects(
        server.request({ execute: "browser.query", clientId: "target-client" }, { timeoutMs: 5 }),
        /timed out/
    );
    assert.equal(server.pendingRequests.size, 0);
});

test("server incoming requests execute once, publish the full path, and respond", async t => {
    const server = serverFixture();
    const path = "echo.object.read";
    const seen = [];
    let executions = 0;
    const listener = payload => seen.push(payload.execute);
    server.once(path, listener);
    server.server.echo = {
        async execute(payload, options) {
            executions++;
            assert.equal(options.send, false);
            return { success: true, value: payload.value + 1 };
        }
    };
    const responses = [];
    server.send = async payload => { responses.push(payload); return ["client"]; };
    t.after(() => server.off(path, listener));

    await server.Message({
        id: "socket-1", clientId: "client-1", organizationId: "org", host: "example.test"
    }, { execute: path, uuid: "request-1", value: 4 });
    await new Promise(resolve => setImmediate(resolve));

    assert.equal(executions, 1);
    assert.deepEqual(seen, [path]);
    assert.equal(responses.length, 1);
    assert.equal(responses[0].uuid, "request-1");
    assert.equal(responses[0].response, true);
    assert.equal(responses[0].value, 5);
});

test("server execution failures return a correlated error response", async () => {
    const server = serverFixture();
    server.server.fail = { execute: async () => { throw new Error("module failed"); } };
    let response;
    server.send = async payload => { response = payload; return ["client"]; };

    await server.Message({
        id: "socket-1", clientId: "client-1", organizationId: "org", host: "example.test"
    }, { execute: "fail.run", uuid: "failed-request" });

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
    const previous = globalThis.CoCreate;
    globalThis.CoCreate = {
        browser: { execute: async payload => ({ success: true, value: payload.value * 2 }) }
    };
    const acceptedSocket = {
        id: "target-socket", clientId: "target-client", organizationId: "org", host: "example.test"
    };
    const transportState = {};
    const responseSocket = {
        readyState: 1,
        send(frame) {
            const complete = receiveSocketSegment(transportState, frame, typeof frame !== "string");
            if (!complete) return;
            const response = decodeSegments(complete, { operators: true });
            releaseSocketSegments(transportState, complete);
            queueMicrotask(() => server.Message(acceptedSocket, response));
        }
    };
    server.send = async payload => {
        await SocketClient.Message(responseSocket, payload);
        return ["target-client"];
    };
    t.after(() => {
        if (previous === undefined) delete globalThis.CoCreate;
        else globalThis.CoCreate = previous;
    });

    const [first, second] = await Promise.all([
        server.request({ execute: "browser.query", clientId: "target-client", socketId: "target-socket", value: 3 }, { timeoutMs: 500 }),
        server.request({ execute: "browser.query", clientId: "target-client", socketId: "target-socket", value: 7 }, { timeoutMs: 500 })
    ]);
    assert.equal(first.value, 6);
    assert.equal(second.value, 14);
    assert.equal(server.pendingRequests.size, 0);
});
