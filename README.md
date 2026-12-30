# CoCreate Socket

Client and server WebSocket interfaces for CoCreate. Send application envelopes from browsers or Node.js, route them through application handlers and the server mesh, and relay responses across browser contexts.

---

## Documentation

For complete API references, protocol event schemas, configuration guides, and examples, visit the **[CoCreate Socket Documentation](https://cocreatejs.com/docs/socket)**.

## Table of Contents

- [Documentation](#documentation)
- [Client and server exports](#client-and-server-exports)
- [Client usage](#client-usage)
- [Client routing controls](#client-routing-controls)
- [Browser-context delivery](#browser-context-delivery)
- [Connection](#connection)
- [Socket collection](#socket-collection)
- [Message routing](#message-routing)
- [Adapting message handling](#adapting-message-handling)
- [Binary transport](#binary-transport)
- [Client and socket selection](#client-and-socket-selection)
- [Authorization](#authorization)
- [Server mesh](#server-mesh)
- [Defer under memory pressure](#defer-under-memory-pressure)
- [Heartbeat and disconnection](#heartbeat-and-disconnection)
- [Installation](#installation)
- [Announcements and roadmap](#announcements-and-roadmap)
- [About](#about)
- [Tests](#tests)
- [How to Contribute](#how-to-contribute)
- [License](#license)

---

## Client and server exports

This package now contains both implementations in `src/client.js` and `src/server.js`, sharing the internal transport in `src/core/`. Both roles share one package and retain their own transport lifecycle.

```js
import { SocketServer, SocketClient } from "@cocreate/socket";

// Separate entry points:
import Server from "@cocreate/socket/server";
import Client from "@cocreate/socket/client";
```

The Node entry exports both roles. Browser builds resolve the client entry without loading Node server dependencies. The root default export is SocketClient for compatibility with generated CoCreate dependency loaders. The client retains its existing initialization on import. Use the server entry point to import only the server.

## Client usage

Messages use one envelope. The `execute` field selects the event or operation and the remaining properties contain its payload.

```js
import { SocketClient } from "@cocreate/socket";

const response = await SocketClient.send({
    execute: "notification",
    message: "The workspace was updated",
    broadcastClient: true
});
```

The socket client automatically supplies connection metadata including `clientId`, `frameId`, `socketId`, `organizationId`, `uuid`, and `timeStamp`.

## Binary transport

Socket uses CoSON (`@cocreate/coson`) to encode structured values and extract opaque binary sections. Socket frames those sections as raw bytes; it does not interpret MIME types, filenames, or other binary content metadata, and does not convert binary data to Base64 or text. After CoSON reconstruction, binary values are plain `Uint8Array` instances. The original native constructor, such as `Buffer` or `Uint16Array`, is not automatically restored.

CoSON prepared representations can keep binary sections in an object-local `$binary` collection and refer to them with numeric operators:

```js
{
  execute: "db.object.create",
  object: [{
    src: { $binary: 0 },
    $binary: [new Uint8Array([1, 2, 3])]
  }]
}
```

A property named `binary` and a string such as `"binary[0]"` remain ordinary application data. The `$binary` operator is the reference; each containing object owns its collection.

The browser client serializes native values with CoSON `{ operators: true }`. Socket Server also uses native operator handling for its ordinary send path. When forwarding a prepared representation, `SocketServer.send(data, { operators: false })` preserves existing operators and binary collections for the next CoSON hop. Raw native binary extraction is not implied for every `operators: false` serialization path.

Native `Blob` and `File` values are supported by applicable CoSON serialization paths. Socket reads Blob content incrementally in slices no larger than the configured frame size, and backpressure is checked before extracting the next slice. The sender does not need to materialize the full Blob before transmission. File name and type metadata are not automatically carried in a binary section. The receiver assembles complete binary sections before application decoding, so this is not progressive application-level streaming and total sender or receiver memory is not limited to one frame.

CoSON's serialization version is preserved in Socket's segmented envelope. The `$cosonSegments` marker identifies Socket's envelope format and is independent of the CoSON version. Historical envelopes without a version remain supported; CoSON applies version-specific binary reference validation. Normalized version 5 binary references require compatible CoSON implementations across connected processes, so deployments should coordinate dependency revisions. Socket does not negotiate versions or promise arbitrary mixed-version compatibility.

Transport limits are: a default frame size of 64 KiB, configurable from 16 to 1,024 KiB; 256 MiB maximum per binary section; 512 MiB aggregate receive buffering; 16 concurrent incomplete binary transfers; 64 pending message descriptions; and 1,024 section IDs per message. The client deferred queue is limited to 1,000 messages and 8 MiB.

A binary transfer has a fixed 60-second lifetime from its first chunk; later chunks do not extend that lifetime, so a progressing transfer can still expire. An incomplete message description expires after 60 seconds without valid associated section progress. A completed section not yet associated with a message also expires after 60 seconds of inactivity. Closing a connection clears its pending segment state.

Operator execution, authorization, workflows, CRUD and selective reconstruction belong to application services or the AST engine. Socket Core owns Node WebSocket connections, binary transport, chunking, reassembly and delivery; browser clients continue to use the native WebSocket.

On Node.js, Core's `sendEnvelope()` and `receiveEnvelope()` coordinate CoSON encoding, segmentation, WebSocket messages, reassembly and buffer release as one connection flow. Browser clients keep the platform WebSocket while using the same Socket segmentation transport.

## Client routing controls

-   `clientId` identifies the browser and is shared by its tabs, windows, and same-origin frames.
-   `frameId` identifies one client runtime, such as a tab, window, or iframe.
-   `socketId` identifies an individual WebSocket instance. It is generated for each socket and is not shared through session storage.
-   `broadcastClient` controls whether a received server message is relayed to the browser's other same-origin contexts.
-   `broadcastSender: false` prevents the originating frame from firing normal execute listeners for the response. The response still returns and resolves its UUID promise.

The socket server sends to one connected socket for each selected `clientId`. If one socket cannot be reached, it can try another socket belonging to that client. Same-origin browser-frame relaying is handled by the client when `broadcastClient` is enabled.

### Server-side destination distribution

Send resolves native resource holders from DB's canonical
`system / awareness / objects` records and logical client subscriptions from
`system / awareness / clients`, then supplies resolved destinations to Socket.
Socket does not query DB Awareness collections; it sends to selected connected
clients or peer workers. Otherwise
`cluster`, `server`, `worker`, and `client` select
recipients progressively. Their shared conventions are: `""` selects one
eligible entry, an ID selects that entry, a populated array selects those IDs,
and `[]` selects all eligible entries in scope. Worker IDs are numeric and
worker `0` is a valid explicit target. A server-level DB holder is resolved by
Send to the server's base listener; the worker selector stays absent in its
destination envelope. With no destination selector,
the send only responds to its originating requester.

Distribution follows the destination hierarchy. A different cluster receives
one entry point with its cluster ID resolved. A different server in the same
cluster receives one entry point with cluster and server IDs resolved. That
server can fan out to its workers using the preserved worker selector. A
different worker on the same server receives a concrete cluster, server and
worker destination. Each receiving peer continues through the same
`SocketServer.send()` lifecycle; resolved routes are carried forward to avoid
loops.

Matching local sockets and existing active peer sockets use the normal Socket
Server delivery path. If no suitable peer socket is open, the existing Socket
Client attached at `server.socket.client` connects to the dedicated worker WSS
port, using `localhost` for another worker on the same server and
`${serverId}.${host}` for a remote server. Socket Client retains ownership of
connection reuse, authentication, reconnection, transmission and responses.
When no Socket Client is attached, sends remain local.

## Browser-context delivery

Outgoing messages waiting for a socket connection are kept in the client's in-memory `messageQueue` Map and are sent after the server confirms the connection. They are not persisted, so a page reload discards them. Incoming messages relayed to other browser contexts are stored in the existing `system` IndexedDB database, in the `localSocketMessages` object store. The client writes the relay record ID and organization ID to the `localSocketMessage` local-storage key, allowing other contexts to retrieve the payload without being constrained by local-storage value limits. Socket uses the browser's IndexedDB API directly for this small relay store; it does not depend on the CoCreate IndexedDB storage adapter.

The native `storage` event fires in the other same-origin contexts, not in the context that performed the write. The receiving contexts read the IndexedDB record and fire their local listeners. Each new relay also removes records older than five seconds.

## Connection

### Attach Socket Server to a Node listener

The caller creates port-keyed native HTTP and HTTPS servers. Socket Server attaches a WebSocket `upgrade` handler to each `server.http[port]` instance, choosing `ws://` or `wss://` from the server's secure flag. Listener startup remains with the consuming server lifecycle.

For a CoCreate server that already has its listeners configured:

```js
import { SocketServer } from "@cocreate/socket/server";

server.socket = await SocketServer.init(server);
```

`SocketServer.init(server)` loads the configured Socket settings before constructing the instance. `new SocketServer(server, socketConfig)` attaches immediately using the supplied settings or the constructor defaults.

### Use a dedicated HTTPS port

Pass a separate CoCreate server context with its own listener and the services Socket Server uses, including configuration, usage, and any configured authentication and authorization. Supply only `https` as the upgrade source for this instance. Attach Socket Server before starting the listener.

```js
import { createServer } from "node:https";
import { SocketServer } from "@cocreate/socket/server";

// socketContext is the dedicated CoCreate server context.
// tlsOptions contains the TLS key and certificate.
socketContext.https = createServer(tlsOptions);
socketContext.socket = await SocketServer.init(socketContext);
socketContext.https.listen(8090, "0.0.0.0");
```

Clients connect to `wss://<host>:8090/<organizationId>`. For plain HTTP, create the listener with `node:http`, supply it as `socketContext.http`, and connect over `ws://`. The caller also owns closing the Node listener.

The first WebSocket URL path segment is the `organizationId`. Connection options can be supplied as query parameters or as an encoded JSON WebSocket protocol value. Socket-client supplies `socketId`, `clientId`, client information, user information, and an authentication token.

The server groups each connection as:

```text
organizationId -> clientId -> socketId -> WebSocket
```

- `clientId` identifies a browser client and may have multiple connected sockets.
- `socketId` identifies one WebSocket connection.
- `frameId` identifies the originating client runtime, but is message metadata rather than a server-side delivery selector.

## Socket collection

CoCreate Server exposes the `SocketServer` instance as `server.socket`. It owns the live indexes and delivery implementation.

```js
server.socket.get(socketId);             // Original WebSocket object.
server.socket.clients.get(clientId);     // Map of that client's sockets.
server.socket.organizations.get(organizationId);
server.socket.send(envelope);
```

`server.socket.get(socketId)` returns a raw WebSocket. The socket instance owns the `sockets`, `clients`, `organizations`, and `users` indexes; for example, `server.socket.clients.get(clientId)` returns that client's socket map. The socket instance also exposes event-emitter methods and `send()`.
Incoming envelopes with `execute: "api.<provider>"` dispatch directly to `server.api.send`; no API-specific socket listener is required.

Client deletion closes its sockets using the normal organization disconnect grace period. Organization deletion immediately evicts its sockets and presence. Operations preserve the existing `orgConnected` and `orgDisconnected` event flow.

## Message routing

Application messages are JSON objects and must contain `execute`. The same envelope is passed through application handlers and returned to clients.

```js
{
    execute: "notification",
    message: "The workspace was updated",
    organizationId: "ORGANIZATION_ID",
    client: "CLIENT_ID"
}
```

Incoming envelopes are dispatched as follows:

- `api` envelopes emit the `api` event.
- CRUD operations beginning with `storage`, `database`, `array`, `index`, or `object` emit their complete execute value.
- `crdt` and `cursor` messages enter `server.send()`.
- Other messages emit the top-level portion of `execute`.

## Adapting message handling

Keep the Socket receive path responsible for reassembling frames, decoding
envelopes, and handling connection protocol messages. Put application behavior
at the decoded-message handoff. Make adaptations on a dedicated instance or an
external wrapper so existing Socket consumers keep their usual behavior.

| Component | Receive path | Application handoff |
| --- | --- | --- |
| Socket Client | `onMessage(socket, frame, connection)` reassembles and decodes frames and processes the Socket protocol. | It calls `Message(socket, envelope)`. The default method resolves pending sends, handles browser delivery, and fires events registered with `on(execute, callback)`. `listen()` remains a compatibility alias. A wrapper can replace `Message()` on its own client to handle decoded envelopes directly. |
| Socket Server | `onMessage(socket, frame, isBinary)` reassembles and decodes frames, handles defer, and accounts for ingress. | It calls `Message(socket, envelope)` with the decoded envelope. The default method normalizes connection identity, authorizes the incoming message, and dispatches it. A wrapper that takes over this method also owns the identity and authorization checks that apply to its new path. |

The Cluster mesh prototype uses the client handoff to pass decoded peer
envelopes to `server.send(envelope)`, and it uses `SocketServer.send(envelope)`
to publish to peers. The operation in `execute` travels with the envelope.
Send owns canonical DB resource and logical client discovery; Socket owns the
transport and live connection selection.

## Client and socket selection

`send(data)` resolves recipients within the supplied organization. `clientId`
identifies the originating browser client, while `client` selects destination
clients. `socketId` identifies the originating socket. The server tries one
connected socket for each selected client, preferring the requester for its own
response and trying another socket for that client if a write fails. Server,
worker and cluster selectors constrain the resolved route progressively.

For each selected client, the server attempts its connected sockets in order and stops after the first successful write. The originating socket is tried first for its own response. Other sockets belonging to a selected client remain available as fallbacks. A write succeeds only when the WebSocket send callback reports no error. This provides socket failover without sending duplicate copies to every socket belonging to the same browser client.

`broadcastClient` and `broadcastSender` are forwarded to SocketClient. Browser-context relaying and originating-frame listener suppression are handled by the client implementation in this package; they do not change socket selection on the server.

## Authorization

When authentication is configured, the handshake passes its session token separately to `server.authenticate.execute(payload, token, socket)`. A verified `payload.userId` becomes `socket.userId`; Socket Server checks `socket.expires` while any authenticated connection remains active. API keys are separate transport credentials: Socket reads `X-API-Key` or the `apiKey` cookie at handshake and applies that value to each incoming payload only when the payload does not already contain `apiKey`. Authorize validates the key and applies its policy on each message; Socket removes the key before dispatching the application message. When authorization is configured, incoming messages are checked before dispatch and outgoing messages are checked once per selected client before a socket write is attempted.

Clients can request client-scoped sign-out with `execute: "session"` and `session: { scope: "client", status: false }`. Socket authorizes the request, calls Authenticate to remove the stored user-key session, clears the matching live Socket sessions, and returns the session state to the client. User scope removes the user's stored client sessions and clears their live Socket sessions. The client-side Socket handler records the returned session state without closing the connection.

Session replacement and sign-out use the existing organization worker and mesh routes to invalidate matching client sockets. A sign-out keeps its requesting socket open for the response while clearing its authenticated identity.

Incoming messages receive trusted `userId`, `socketId`, `clientId`, `organizationId`, and `host` values from the connection. A `socket` payload field has no transport meaning and is preserved as ordinary application data. Authorization receives the authenticated user separately. Requests remain scoped to the connection's organization; a storage authorization failure does not redirect the request to platform storage.

Activity writes use `log: false`, and records in `activities` do not generate further activity records.

Authorization may reject a message or return an authorized envelope. The authorized envelope becomes the payload delivered to that client.

## Server message distribution

`server.socket` remains the Socket Server instance, and the existing Socket
Client is attached as `server.socket.client`. CoCreate Server binds
`server.send(envelope)` to `server.socket.send()`. Send resolves DB Awareness
records and client subscriptions before Socket Server delivers directly to
matching active local sockets or uses Socket Client for destinations on other workers. Same-server
workers use `localhost`; remote workers use `${serverId}.${host}` and the
dedicated worker WSS port. Socket Client owns its normal connection,
authentication, reconnection, and request/response lifecycle.
Peer response envelopes are delivered through the receiving worker's local
Socket Server path and acknowledged on the existing peer connection, so they
do not execute or propagate again as a second application operation.

Cluster uses Node's native worker handles for fork, listening readiness, exit,
and signal based shutdown. Socket Server is initialized in primary and worker
processes; the primary uses its outbound request path while workers attach the
Socket listener. There is no second Cluster message transport.

## Heartbeat and disconnection

The server sends WebSocket ping frames every 30 seconds. Connections that do not answer with a pong before the next heartbeat are terminated and removed from the organization, client, socket, and user maps. Reconnection and queued client messages are managed by SocketClient rather than buffered by the server.

## Defer under memory pressure

Socket Server reads `socket.defer` configuration and listens to the worker's local `telemetry` event. When memory reaches `on`, it responds to application messages with `{ method: "defer", duration }` without dispatching them. It clears defer when an aggregate reaches `off`.

```js
socket: {
    defer: {
        memory: { on: 85, off: 80 },
        duration: 3000
    }
}
```

SocketClient holds application messages during defer and retries one pending message after the supplied duration. A repeated defer starts another wait; an accepted response resumes the queue. The client caps this queue at 1,000 messages and 8 MiB, rejecting new messages beyond that limit. WebSocket ping/pong and protocol control messages continue while application messages are held.

---

## Installation

### npm

```bash
npm install @cocreate/socket
```

### Yarn

```bash
yarn add @cocreate/socket
```

---

## Announcements and roadmap

Updates are recorded in [CHANGELOG.md](./CHANGELOG.md) and [GitHub releases](https://github.com/CoCreateJS/socket/releases). Follow [issues](https://github.com/CoCreateJS/socket/issues) and [pull requests](https://github.com/CoCreateJS/socket/pulls) for planned work and feedback.

## About

CoCreate Socket is maintained and funded by CoCreate and supported by the CoCreate Developer Experience Team. Contact [develop@CoCreateJS.com](mailto:develop@CoCreateJS.com) with questions. CoCreate names and logos are trademarks of CoCreate, LLC.

## Tests

Tests cover Core framing and HTTP upgrade, Node and browser-style client interoperability, segmentation, backpressure, and the Socket client and server behavior under `test/`.

```bash
npm test                # Both roles.
npm run test:server     # Server collections and delivery.
npm run test:client     # Client indexes and transport round trips.
```

## How to Contribute

We encourage contributions to all CoCreate libraries. Please see our
[CONTRIBUTING.md](https://github.com/CoCreateJS/socket/blob/master/CONTRIBUTING.md)
guide for development workflows and contribution guidelines.

If you discover a bug or would like to request a feature, please open an issue on our
[GitHub Issues](https://github.com/CoCreateJS/socket/issues)
tracker.

For complete documentation, examples, and integration guides, visit:

https://cocreatejs.com/docs/socket

---

## License

This software is dual-licensed under the GNU Affero General Public License version 3 (AGPLv3) and a commercial license.

- **Open Source Use:** For open-source projects and non-commercial use, this software is available under the AGPLv3. See the LICENSE file for the complete license text.
- **Commercial Use:** Commercial users must obtain a commercial license. Commercial licenses are available when signing up for an API key through the CoCreate platform.
# Socket Client event dispatch

Socket Client and Socket Server share the same receive order: correlate an outstanding UUID first; otherwise execute the module named by the first segment of `execute`, then emit the complete execution path through `@cocreate/utils/core`. Event subscriptions do not suppress module execution, and dotted event names match exactly.

Client `send(data)` and server `request(data, options)` register a one-time UUID listener before transmission. A module result returns over the originating socket with the request UUID. Both APIs accept an optional `timeoutMs`; failed sends, timeouts, and responses remove the pending UUID listener. Messages without UUIDs are publications or one-way operations and do not create response state. Socket authentication, authorization, routing, queuing, and transport remain active around this lifecycle.


```js
const result = await server.socket.request({
  execute: "browser.query",
  clientId: "client-uuid"
}, { timeoutMs: 10000 });
```
