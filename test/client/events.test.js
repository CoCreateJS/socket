import { test } from "node:test";
import assert from "node:assert/strict";
import { SocketClient } from "../../src/client/index.js";

test("shared UUID listeners correlate concurrent responses and clean themselves up", async () => {
    const ids = ["socket-response-a", "socket-response-b"];
    const pending = ids.map(id => new Promise((resolve, reject) =>
        SocketClient.addListener(id, resolve, reject)));

    SocketClient.emit(ids[1], { uuid: ids[1], value: "second" });
    SocketClient.emit(ids[0], { uuid: ids[0], value: "first" });

    assert.deepEqual(await Promise.all(pending), [
        { uuid: ids[0], value: "first" },
        { uuid: ids[1], value: "second" }
    ]);
    for (const id of ids) {
        assert.equal(SocketClient.messageEvents.has(id), false);
        assert.equal(SocketClient.messageEventHandlers.has(id), false);
    }
});

test("incoming module execution and full-path event emission are independent", async t => {
    const previous = globalThis.CoCreate;
    const seen = [];
    const execute = message => seen.push(["module", message.execute]);
    const listener = message => seen.push(["event", message.execute]);
    globalThis.CoCreate = { example: { execute } };
    SocketClient.on("example.object.update", listener);
    t.after(() => {
        SocketClient.off("example.object.update", listener);
        if (previous === undefined) delete globalThis.CoCreate;
        else globalThis.CoCreate = previous;
    });

    await SocketClient.Message({}, {
        execute: "example.object.update",
        uuid: "unmatched-response",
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

test("failed pending requests remove their shared one-time UUID listener", async () => {
    const id = "socket-response-failed";
    const pending = new Promise((resolve, reject) => SocketClient.addListener(id, resolve, reject));
    const failure = new Error("connection closed");
    SocketClient.rejectPendingMessage(id, failure);

    await assert.rejects(pending, failure);
    assert.equal(SocketClient.messageEvents.has(id), false);
    assert.equal(SocketClient.messageEventHandlers.has(id), false);
});
