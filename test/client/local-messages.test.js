import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { test } from "node:test";

test("local message storage commits before the native notification and remains retrievable", () => {
    const script = `
        import assert from 'node:assert/strict';
        import config from '@cocreate/config';
        process.env.ORGANIZATION_ID = 'org-cross-tab';
        process.env.HOST = 'localhost';
        process.env.CLIENT_ID = '123456789012345678901234';
        const records = new Map();
        const database = {
            version: 1,
            objectStoreNames: { contains: name => name === 'localSocketMessages' },
            close() {},
            transaction() {
                const transaction = {};
                transaction.objectStore = () => ({
                    put(record) {
                        const request = {};
                        setTimeout(() => {
                            records.set(record._id, structuredClone(record));
                            request.onsuccess?.();
                            setTimeout(() => transaction.oncomplete?.(), 0);
                        }, 0);
                        return request;
                    },
                    get(key) {
                        const request = {};
                        setTimeout(() => {
                            request.result = records.get(key);
                            request.onsuccess?.();
                            setTimeout(() => transaction.oncomplete?.(), 0);
                        }, 0);
                        return request;
                    },
                    openCursor() {
                        const request = {};
                        setTimeout(() => { request.result = null; request.onsuccess?.(); }, 0);
                        return request;
                    }
                });
                return transaction;
            }
        };
        const notifications = [];
        globalThis.window = {
            location: { host: 'localhost', protocol: 'http:' },
            navigator: { onLine: true },
            localStorage: {
                setItem(key, value) {
                    notifications.push({ key, value, persisted: records.size === 1 });
                }
            },
            indexedDB: {
                open() {
                    const request = {};
                    setTimeout(() => { request.result = database; request.onsuccess?.(); }, 0);
                    return request;
                }
            },
            addEventListener() {},
            removeEventListener() {}
        };
        globalThis.sessionStorage = {
            getItem: () => JSON.stringify({ ip: '127.0.0.1' }),
            setItem() {}
        };
        const { SocketClient } = await import('./src/client.js?local-message-test');
        await new Promise(resolve => setTimeout(resolve, 25));
        const originalSet = config.set;
        const configSetCalls = [];
        config.set = (key, value) => {
            configSetCalls.push(key);
            return originalSet.call(config, key, value);
        };
        const received = [];
        SocketClient.on('crossTab.fixture', message => received.push(message));
        await SocketClient.broadcastLocalMessage({
            organizationId: 'org-cross-tab', execute: 'crossTab.fixture', payload: 42
        });
        assert.equal(notifications.length, 1);
        assert.equal(notifications[0].key, 'localSocketMessage');
        assert.equal(notifications[0].persisted, true);
        const reference = JSON.parse(notifications[0].value);
        assert.deepEqual(Object.keys(reference).sort(), ['_id', 'organizationId']);
        assert.equal(reference.organizationId, 'org-cross-tab');
        await window.onstorage({ key: notifications[0].key, newValue: notifications[0].value });
        assert.equal(received.length, 1);
        assert.equal(received[0].payload, 42);
        assert.equal(records.get(reference._id).organizationId, reference.organizationId);
        assert.equal(configSetCalls.includes('localSocketMessage'), false);
        SocketClient.off('crossTab.fixture');
        config.set = originalSet;
        console.log(JSON.stringify({ persistedBeforeNotify: notifications[0].persisted, received: received.length }));
    `;
    const result = spawnSync(process.execPath, ["--input-type=module", "-e", script], {
        cwd: process.cwd(),
        encoding: "utf8",
        env: { ...process.env, ORGANIZATION_ID: "org-cross-tab", HOST: "localhost", CLIENT_ID: "123456789012345678901234" }
    });
    assert.equal(result.status, 0, result.stderr || result.stdout);
    assert.deepEqual(JSON.parse(result.stdout.trim().split("\n").at(-1)), {
        persistedBeforeNotify: true,
        received: 1
    });
});
