import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { test } from "node:test";

function runIsolated(source) {
    const result = spawnSync(process.execPath, ["--input-type=module", "-e", source], {
        cwd: process.cwd(),
        encoding: "utf8",
        env: { ...process.env, HOST: "", ORGANIZATION_ID: "", CLIENT_ID: "123456789012345678901234" }
    });
    assert.equal(result.status, 0, result.stderr || result.stdout);
    return JSON.parse(result.stdout.trim().split("\n").at(-1));
}

test("browser protocol inference uses only effective HTTP(S) document protocols", () => {
    const result = runIsolated(`
        import assert from 'node:assert/strict';
        import config from '@cocreate/config';

        const makeLocation = (protocol, host = 'app.test') => ({ protocol, host });
        globalThis.window = {
            location: makeLocation('https:', 'app.test'),
            parent: null,
            navigator: { onLine: true },
            addEventListener() {},
            removeEventListener() {}
        };
        window.parent = window;
        globalThis.location = window.location;
        config.set('host', 'configured.test:8443');

        const { SocketClient } = await import('./src/client.js?get-urls-browser');
        const context = {
            organizationId: async () => 'organization',
            get: () => false,
            delete() {}
        };
        const urls = data => SocketClient.getUrls.call(context, data);
        const setDocument = (protocol, host = 'app.test') => {
            window.location = makeLocation(protocol, host);
            globalThis.location = window.location;
            window.parent = window;
        };

        setDocument('http:');
        assert.deepEqual(await urls({}), ['ws://configured.test:8443/organization']);
        setDocument('https:');
        assert.deepEqual(await urls({}), ['wss://configured.test:8443/organization']);
        setDocument('chrome-extension:', 'extension-id');
        assert.deepEqual(await urls({}), ['wss://configured.test:8443/organization']);
        setDocument('file:', '');
        assert.deepEqual(await urls({}), ['wss://configured.test:8443/organization']);

        window.location = makeLocation('about:', '');
        window.parent = { location: makeLocation('http:', 'http-parent.test') };
        globalThis.location = window.location;
        assert.deepEqual(await urls({}), ['ws://configured.test:8443/organization']);
        window.parent = { location: makeLocation('https:', 'https-parent.test') };
        assert.deepEqual(await urls({}), ['wss://configured.test:8443/organization']);
        window.parent = Object.defineProperty({}, 'location', {
            get() { throw new DOMException('Blocked parent access', 'SecurityError'); }
        });
        assert.deepEqual(await urls({}), ['wss://configured.test:8443/organization']);

        setDocument('http:', 'fallback.test:8080');
        config.set('host', '');
        assert.deepEqual(await urls({}), ['ws://fallback.test:8080/organization']);

        setDocument('https:');
        assert.deepEqual(await urls({ host: 'ws://explicit.test:8123' }), ['ws://explicit.test:8123/organization']);
        assert.deepEqual(await urls({ host: 'wss://secure.test:9443' }), ['wss://secure.test:9443/organization']);
        assert.deepEqual(await urls({ host: 'https://legacy.test:8443' }), ['https://legacy.test:8443/organization']);
        assert.deepEqual(await urls({ host: 'first.test:8001,second.test:8002' }), [
            'wss://first.test:8001/organization',
            'wss://second.test:8002/organization'
        ]);
        assert.deepEqual(await urls({ host: 'request.test:9010' }), ['wss://request.test:9010/organization']);

        config.set('host', 'configured.test:8443');
        assert.deepEqual(await urls({}), ['wss://configured.test:8443/organization']);
        console.log(JSON.stringify({ browserCases: 13 }));
    `);
    assert.deepEqual(result, { browserCases: 13 });
});

test("server-side protocol selection preserves loopback and remote-host behavior", () => {
    const result = runIsolated(`
        import assert from 'node:assert/strict';
        const { SocketClient } = await import('./src/client.js?get-urls-server');
        const context = { organizationId: async () => 'organization', get: () => false, delete() {} };
        assert.deepEqual(await SocketClient.getUrls.call(context, { host: '127.0.0.1:8080' }), [
            'ws://127.0.0.1:8080/organization'
        ]);
        assert.deepEqual(await SocketClient.getUrls.call(context, { host: 'remote.test:8443' }), [
            'wss://remote.test:8443/organization'
        ]);
        console.log(JSON.stringify({ serverCases: 2 }));
    `);
    assert.deepEqual(result, { serverCases: 2 });
});
