# CoCreate Socket Core

Core provides the Node.js WebSocket framing engine and the Socket application transport. It wraps an established duplex stream or connects to a `ws:` / `wss:` URL, and includes an HTTP/1.1 upgrade server for existing Node HTTP(S) listeners. It handles client masking, text and binary frames, fragmentation, ping/pong, close lifecycle, payload limits, and stream backpressure.

`sendEnvelope()` and `receiveEnvelope()` join WebSocket messages with CoSON encoding, segmentation, reconstruction, and per-connection buffer ownership. Socket client and server code use this one message path in Node; browser clients keep the platform WebSocket and use the same internal segmentation helpers.

CoSON serialization versions are carried in segmented envelopes, while `$cosonSegments` remains Socket's independent envelope marker. Binary sections use raw byte frames and are fully reassembled before CoSON decoding; this is not progressive application streaming. The default frame size is 64 KiB, each section is limited to 256 MiB, aggregate receive buffering to 512 MiB, and incomplete transfers have a fixed 60-second lifetime. Message descriptions and unassociated completed sections also expire after 60 seconds without associated progress. Closing a connection clears its pending segment state.

The protocol tests exercise in-memory streams, TCP framing, the Core client/server handshake, and a native WebSocket client using Node's browser-compatible API. They do not run in Chromium or Firefox. HTTP/2, HTTP/3, QUIC, and permessage-deflate are not implemented by this core.
