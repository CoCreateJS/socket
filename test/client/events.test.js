import { test } from "node:test";
import assert from "node:assert/strict";
import { SocketClient } from "../../src/client.js";
import { on, off } from "@cocreate/utils";
import { decodeSegments } from "@cocreate/coson";
import { receiveSocketSegment, releaseSocketSegments } from "../../src/core/transport.js";

const requestStateKey = (destination, uuid) => JSON.stringify([destination, uuid]);

test("shared UUID listeners correlate concurrent responses and clean themselves up", async () => {
    const ids = ["socket-response-a", "socket-response-b"];
    const keys = ids.map((id, index) => requestStateKey(`ws://socket-response-${index}`, id));
    const pending = ids.map((id, index) => new Promise((resolve, reject) =>
        SocketClient.addListener(id, keys[index], [keys[index]], resolve, reject)));

    SocketClient.emit(keys[1], { uuid: ids[1], value: "second" });
    SocketClient.emit(keys[0], { uuid: ids[0], value: "first" });

    assert.deepEqual(await Promise.all(pending), [
        { uuid: ids[0], value: "first" },
        { uuid: ids[1], value: "second" }
    ]);
    for (const key of keys) {
        assert.equal(SocketClient.pendingRequests.has(key), false);
    }
});

test("session expiry updates Socket Client state and emits the session payload", async t => {
    const previous = {
        clientId: SocketClient.clientId,
        frameId: SocketClient.frameId,
        userId: SocketClient.userId,
        session: SocketClient.session
    };
    const received = [];
    const listener = payload => received.push(payload);
    SocketClient.clientId = "client-session-expiry";
    SocketClient.frameId = "frame-session-expiry";
    SocketClient.userId = "user-session-expiry";
    SocketClient.on("session", listener);
    t.after(() => {
        SocketClient.off("session", listener);
        Object.assign(SocketClient, previous);
    });

    const message = {
        execute: "session",
        organizationId: "org-session-expiry",
        clientId: "client-session-expiry",
        userId: "user-session-expiry",
        session: { scope: "client", status: false }
    };
    const socket = {
        receiveEnvelope: () => ({ value: message }),
        releaseEnvelope() {}
    };
    await SocketClient.onMessage(socket, "frame", {});

    assert.equal(SocketClient.userId, null);
    assert.deepEqual(SocketClient.session, message.session);
    assert.deepEqual(received, [message]);
});

test("client responses correlate before module execution or path publication", async t => {
    const previous = globalThis.CoCreate;
    let executions = 0;
    let publications = 0;
    const id = "client-correlated-response";
    const destination = "ws://client-correlated-response/org";
    const key = requestStateKey(destination, id);
    const published = () => { publications++; };
    globalThis.CoCreate = { db: { execute: async () => { executions++; } } };
    SocketClient.on("db.object.read", published);
    t.after(() => {
        SocketClient.off("db.object.read", published);
        if (previous === undefined) delete globalThis.CoCreate;
        else globalThis.CoCreate = previous;
    });
    const pending = new Promise((resolve, reject) =>
        SocketClient.addListener(id, key, [key], resolve, reject));

    await SocketClient.Message({ key: destination, url: destination }, {
        execute: "db.object.read", uuid: id, response: true,
        clientId: "server", frameId: "server-frame"
    });
    assert.equal((await pending).uuid, id);
    await new Promise(resolve => setImmediate(resolve));
    assert.equal(executions, 0);
    assert.equal(publications, 0);
});

test("incoming module execution and full-path event emission are independent", async t => {
    const previous = globalThis.CoCreate;
    const seen = [];
    const execute = message => seen.push(["module", message.execute]);
    const listener = message => seen.push(["event", message.execute]);
    globalThis.CoCreate = { example: { execute } };
    on("example.object.update", listener);
    t.after(() => {
        off("example.object.update", listener);
        if (previous === undefined) delete globalThis.CoCreate;
        else globalThis.CoCreate = previous;
    });

    await SocketClient.Message({}, {
        execute: "example.object.update",
        clientId: "remote",
        frameId: "remote-frame"
    });
    await new Promise(resolve => setImmediate(resolve));
    assert.deepEqual(seen, [
        ["module", "example.object.update"],
        ["event", "example.object.update"]
    ]);
});

test("custom event paths emit even when no CoCreate module exists", async t => {
    const seen = [];
    const listener = message => seen.push(message.execute);
    SocketClient.on("custom.signal", listener);
    t.after(() => SocketClient.off("custom.signal", listener));

    await SocketClient.Message({}, {
        execute: "custom.signal",
        clientId: "remote",
        frameId: "remote-frame"
    });
    await new Promise(resolve => setImmediate(resolve));
    assert.deepEqual(seen, ["custom.signal"]);
});

test("client sender suppression still honors the broadcastSender filter", async t => {
    const previous = globalThis.CoCreate;
    let executed = 0;
    let emitted = 0;
    const listener = () => { emitted++; };
    globalThis.CoCreate = { echo: { execute: () => { executed++; } } };
    SocketClient.on("echo.self", listener);
    t.after(() => {
        SocketClient.off("echo.self", listener);
        if (previous === undefined) delete globalThis.CoCreate;
        else globalThis.CoCreate = previous;
    });

    await SocketClient.Message({}, {
        execute: "echo.self", clientId: SocketClient.clientId,
        frameId: SocketClient.frameId, broadcastSender: false
    });
    await new Promise(resolve => setImmediate(resolve));
    assert.equal(executed, 0);
    assert.equal(emitted, 0);

    await SocketClient.Message({}, {
        execute: "echo.self", clientId: SocketClient.clientId,
        frameId: SocketClient.frameId, broadcastSender: true
    });
    await new Promise(resolve => setImmediate(resolve));
    assert.equal(executed, 1);
    assert.equal(emitted, 1);
});

test("server-initiated client requests return module results on the originating connection", async t => {
    const previous = globalThis.CoCreate;
    const frames = [];
    const socket = { readyState: 1, send(frame) { frames.push(frame); } };
    const seen = [];
    const listener = message => seen.push(message.execute);
    globalThis.CoCreate = {
        browser: { execute: async () => ({ success: true, result: "client-result" }) }
    };
    SocketClient.on("browser.query", listener);
    t.after(() => {
        SocketClient.off("browser.query", listener);
        if (previous === undefined) delete globalThis.CoCreate;
        else globalThis.CoCreate = previous;
    });

    await SocketClient.Message(socket, {
        execute: "browser.query",
        request: true,
        uuid: "server-request-1",
        clientId: "server",
        frameId: "server-frame"
    });
    await new Promise(resolve => setImmediate(resolve));

    const complete = receiveSocketSegment(socket, frames[0], false);
    const response = decodeSegments(complete, { operators: true });
    releaseSocketSegments(socket, complete);
    assert.equal(response.uuid, "server-request-1");
    assert.equal(response.response, true);
    assert.equal(response.result, "client-result");
    assert.deepEqual(seen, ["browser.query"]);
});

test("failed pending requests remove their shared one-time UUID listener", async () => {
    const id = "socket-response-failed";
    const key = requestStateKey("ws://socket-response-failed/org", id);
    const pending = new Promise((resolve, reject) =>
        SocketClient.addListener(id, key, [key], resolve, reject));
    const failure = new Error("connection closed");
    SocketClient.rejectPendingMessage(key, failure);

    await assert.rejects(pending, failure);
    assert.equal(SocketClient.pendingRequests.has(key), false);
});

test("client send timeouts clear request and deferred state", async () => {
    const id = "socket-response-timeout";
    const organizationId = "timeout-org";
    const key = requestStateKey(`ws://127.0.0.1:9999/${organizationId}`, id);
    const transmit = SocketClient.transmit;
    SocketClient.transmit = async () => true;
    try {
        await assert.rejects(
            SocketClient.send({
                execute: "example.timeout",
                uuid: id,
                organizationId,
                host: "127.0.0.1:9999"
            }, { timeoutMs: 5 }),
            /timed out/
        );
        assert.equal(SocketClient.pendingRequests.has(key), false);
        assert.equal(SocketClient.pendingMessages.has(key), false);
        assert.equal(SocketClient.messageQueue.has(key), false);
        assert.equal(SocketClient.deferredMessages.has(key), false);
    } finally {
        SocketClient.transmit = transmit;
    }
});

test("client timeout does not requeue a transmission that completes late", async () => {
    const id = "socket-response-late-transmit";
    const organizationId = "timeout-org";
    const key = requestStateKey(`ws://127.0.0.1:9999/${organizationId}`, id);
    const transmit = SocketClient.transmit;
    SocketClient.transmit = () => new Promise(resolve => setTimeout(() => resolve(false), 20));
    try {
        await assert.rejects(
            SocketClient.send({
                execute: "example.timeout",
                uuid: id,
                organizationId,
                host: "127.0.0.1:9999"
            }, { timeoutMs: 5 }),
            /timed out/
        );
        await new Promise(resolve => setTimeout(resolve, 25));
        assert.equal(SocketClient.pendingRequests.has(key), false);
        assert.equal(SocketClient.messageQueue.has(key), false);
        assert.equal(SocketClient.pendingMessages.has(key), false);
    } finally {
        SocketClient.transmit = transmit;
    }
});
