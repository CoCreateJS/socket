import { test } from "node:test";
import assert from "node:assert/strict";
import { on, off } from "@cocreate/utils";
import { SocketServer } from "../../src/server.js";

test("SocketServer emits through the shared Utils event registry", async t => {
    const server = Object.create(SocketServer.prototype);
    const listener = payload => payload;
    on("socket.shared-registry", listener);
    t.after(() => off("socket.shared-registry", listener));

    const payload = { execute: "socket.shared-registry", value: "received", await: true };
    assert.equal(await server.emit("socket.shared-registry", payload), payload);
});
