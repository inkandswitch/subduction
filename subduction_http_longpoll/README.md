# Subduction HTTP Long-Poll

> [!WARNING]
> This is an early release preview. It has a very unstable API. No guarantees are given. DO NOT use for production use cases at this time. USE AT YOUR OWN RISK.

HTTP long-poll transport layer for the [Subduction](https://github.com/inkandswitch/subduction) sync protocol. Provides an alternative to WebSocket for environments where WebSocket connections are unreliable or unavailable (e.g. restrictive proxies, corporate firewalls, some serverless platforms).

## Protocol

The transport maps Subduction's bidirectional message stream onto HTTP request-response pairs:

```mermaid
sequenceDiagram
    participant Client
    participant Server

    Client->>Server: POST /lp/handshake<br/>Body: Signed<Challenge> (158 B)
    Server-->>Client: 200 + Signed<Response> (141 B)<br/>X-Session-Id: <session_id>

    Client->>Server: POST /lp/send<br/>X-Session-Id: <id><br/>Body: SyncMessage (binary)
    Server-->>Client: 204 No Content

    Client->>Server: POST /lp/recv<br/>X-Session-Id: <id>
    Note right of Server: blocks until message available or poll timeout
    Server-->>Client: 200 + SyncMessage (binary) or 204 No Content on timeout

    Client->>Server: POST /lp/disconnect<br/>X-Session-Id: <id>
    Server-->>Client: 204 No Content
```

The handshake sizes cover the HTTP bodies only, excluding headers and TLS overhead.

## Endpoints

| Endpoint         | Method | Purpose                                |
|------------------|--------|----------------------------------------|
| `/lp/handshake`  | POST   | Ed25519 mutual authentication          |
| `/lp/send`       | POST   | Client sends a message to the server   |
| `/lp/recv`       | POST   | Client long-polls for the next message |
| `/lp/disconnect` | POST   | Clean session teardown                 |

## Session lifetime

Each poll keeps the session alive. If no message arrives within **30 seconds**,
`/lp/recv` returns `204 No Content` by default. Poll again with the same
session ID.

The CLI checks every 15 seconds and removes sessions after **90 seconds
of inactivity**. Send and receive requests, upload data, and download
writes all count as activity.

After a download, the server allows up to five extra minutes for buffered
data to reach the client. The next poll clears that allowance.

Send `POST /lp/disconnect` to end a session immediately. If `/lp/send` or
`/lp/recv` returns `404 Not Found` or `410 Gone`, start a new handshake.

## Embedding the server

Call `LongPollHandler::expire_idle_sessions` periodically, even when no
requests arrive. The idle timeout is the poll timeout plus 60 seconds.
For buffered downloads, the idle timer starts one second later per 8 KiB,
up to five minutes after the last write.

Wrap the Hyper connection in `futures::future::Abortable` and pass its abort
handle to `server::track_response` for each response. Enable HTTP/1 vectored
writes with `builder.http1().writev(true)` to track socket writes.

The timeout applies to the whole session, so polling can keep a stalled
upload open. Expiry and explicit disconnect cancel pending uploads.

- On **HTTP/1**, as used by the CLI, the handler closes the connection
  if a download is unfinished.
- On **HTTP/2**, other streams may share the connection. The handler
  leaves it open and does not reset an in-flight download.

## `no_std` Support

This crate is `no_std` compatible when the `std` feature is disabled. It requires `alloc` for dynamic memory allocation.

## License

See the workspace [`LICENSE`](../LICENSE) file.
