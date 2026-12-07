# CoCreate Socket Core

Core provides the Node.js WebSocket framing engine and the Socket application transport. It wraps an established duplex stream or connects to a `ws:` / `wss:` URL, and includes an HTTP/1.1 upgrade server for existing Node HTTP(S) listeners. It handles client masking, text and binary frames, fragmentation, ping/pong, close lifecycle, payload limits, and stream backpressure.

`sendEnvelope()` and `receiveEnvelope()` join WebSocket messages with CoSON encoding, segmentation, reconstruction, and per-connection buffer ownership. Socket client and server code use this one message path in Node; browser clients keep the platform WebSocket and use the same internal segmentation helpers.

The protocol tests exercise in-memory streams, TCP framing, the Core client/server handshake, and a native WebSocket client using Node's browser-compatible API. They do not run in Chromium or Firefox. HTTP/2, HTTP/3, QUIC, and permessage-deflate are not implemented by this core.
