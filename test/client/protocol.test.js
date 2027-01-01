import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { test } from 'node:test';
import { resolve } from 'node:path';
import { pathToFileURL } from 'node:url';

const clientUrl = `${pathToFileURL(resolve('src/client.js')).href}?protocol-selection-test`;

test('browser host protocol follows HTTP(S) while packaged contexts prefer WSS', () => {
    const probe = String.raw`
        let location = { protocol: 'https:', host: 'fallback.example.test' };
        const parent = { location: { protocol: 'https:', host: 'parent.example.test' } };
        globalThis.location = location;
        globalThis.window = {
            get location() { return location; },
            parent,
            navigator: { onLine: true },
            addEventListener() {},
            removeEventListener() {}
        };
        globalThis.document = { cookie: '' };
        const { default: SocketClient } = await import(${JSON.stringify(clientUrl)});
        const context = { organizationId: async () => 'org', get: () => false, delete() {} };
        async function urls(protocol, pageHost, host) {
            location = { protocol, host: pageHost };
            globalThis.location = location;
            return SocketClient.getUrls.call(context, {
                ...(host === undefined ? {} : { host }),
                organizationId: 'org',
                balancer: 'mesh'
            });
        }
        const values = {
            fallback: await urls('https:', 'fallback.example.test'),
            https: await urls('https:', 'secure.example.test', 'dev.example.test'),
            httpsPort: await urls('https:', 'secure.example.test', 'dev.example.test:8443'),
            http: await urls('http:', 'localhost:8080', 'dev.example.test'),
            extension: await urls('chrome-extension:', 'extension-id', 'dev.example.test'),
            extensionExplicit: await urls('chrome-extension:', 'extension-id', 'wss://dev.example.test:8443'),
            extensionExplicitWs: await urls('chrome-extension:', 'extension-id', 'ws://localhost:3000'),
            file: await urls('file:', '', 'dev.example.test'),
            android: await urls('https:', 'appassets.androidplatform.net', 'dev.example.test'),
            windows: await urls('https:', 'appassets.cocreate.local', 'dev.example.test'),
            aboutHttpParent: await urls('about:', '', 'dev.example.test')
        };
        parent.location = { protocol: 'http:', host: 'parent.example.test' };
        values.aboutHttpParent = await urls('about:', '', 'dev.example.test');
        console.log(JSON.stringify(values));
    `;
    const values = JSON.parse(execFileSync(process.execPath, ['--input-type=module', '--eval', probe], {
        cwd: process.cwd(),
        encoding: 'utf8'
    }));

    assert.deepEqual(values, {
        fallback: ['wss://fallback.example.test/org'],
        https: ['wss://dev.example.test/org'],
        httpsPort: ['wss://dev.example.test:8443/org'],
        http: ['ws://dev.example.test/org'],
        extension: ['wss://dev.example.test/org'],
        extensionExplicit: ['wss://dev.example.test:8443/org'],
        extensionExplicitWs: ['ws://localhost:3000/org'],
        file: ['wss://dev.example.test/org'],
        android: ['wss://dev.example.test/org'],
        windows: ['wss://dev.example.test/org'],
        aboutHttpParent: ['ws://dev.example.test/org']
    });
});
