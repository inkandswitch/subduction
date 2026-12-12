#![allow(clippy::expect_used, clippy::indexing_slicing)]
use super::*;
use wasm_bindgen_test::wasm_bindgen_test;

// A duck-typed socket: `burst` dispatches frames synchronously in one loop,
// with no microtask checkpoint between them, as undici does for every frame
// of a single TCP read. `close` validates codes as the WHATWG API does.
#[wasm_bindgen(inline_js = r#"
export function fakeSocket() {
  return {
    readyState: 1,
    binaryType: "blob",
    onmessage: null,
    onclose: null,
    closes: [],
    send(_) {},
    close(code, reason) {
      if (code !== undefined && code !== 1000 && (code < 3000 || code > 4999)) {
        throw new DOMException(`invalid code ${code}`, "InvalidAccessError");
      }
      this.closes.push([code ?? null, reason ?? null]);
    },
    burst(count, size) {
      for (let i = 0; i < count; i++) {
        const bytes = new Uint8Array(size);
        if (size >= 4) new DataView(bytes.buffer).setUint32(0, i);
        this.onmessage({ data: bytes.buffer });
      }
    },
  };
}
export function closes(socket) { return socket.closes; }
export function burst(socket, count, size) { socket.burst(count, size); }
"#)]
extern "C" {
    #[wasm_bindgen(js_name = fakeSocket)]
    fn fake_socket() -> JsValue;
    fn closes(socket: &JsValue) -> js_sys::Array;
    fn burst(socket: &JsValue, count: u32, size: u32);
}

fn frame_index(bytes: &[u8]) -> u32 {
    u32::from_be_bytes(bytes[..4].try_into().expect("frames carry a 4-byte index"))
}

async fn recv(ws: &WasmWebSocket) -> Vec<u8> {
    Transport::<Local>::recv_bytes(ws)
        .await
        .expect("a queued frame is readable")
}

#[wasm_bindgen_test]
async fn synchronous_burst_of_many_small_frames_keeps_the_connection() {
    let raw = fake_socket();
    let ws = WasmWebSocket::from_open_socket(raw.clone().unchecked_into());

    burst(&raw, 1_000, 16);

    assert_eq!(closes(&raw).length(), 0, "socket closed during burst");
    for expected in 0..1_000 {
        assert_eq!(frame_index(&recv(&ws).await), expected);
    }
    assert_eq!(ws.inbound_buffered.get(), 0);
}

#[wasm_bindgen_test]
async fn exceeding_the_byte_budget_closes_with_a_code_and_keeps_queued_frames() {
    let raw = fake_socket();
    let budget = 4 * (16 + FRAME_OVERHEAD_BYTES);
    let ws = WasmWebSocket::with_inbound_budget(raw.clone().unchecked_into(), budget);

    burst(&raw, 5, 16);

    let closes = closes(&raw);
    assert_eq!(closes.length(), 1);
    let close: js_sys::Array = closes.get(0).unchecked_into();
    assert_eq!(
        close.get(0).as_f64(),
        Some(f64::from(CLOSE_INBOUND_OVERFLOW))
    );

    for expected in 0..4 {
        assert_eq!(frame_index(&recv(&ws).await), expected);
    }
    assert!(Transport::<Local>::recv_bytes(&ws).await.is_err());
}

#[wasm_bindgen_test]
fn a_flood_of_empty_frames_still_exhausts_the_budget() {
    let raw = fake_socket();
    let _ws =
        WasmWebSocket::with_inbound_budget(raw.clone().unchecked_into(), 10 * FRAME_OVERHEAD_BYTES);

    burst(&raw, 11, 0);

    assert_eq!(closes(&raw).length(), 1);
}

#[wasm_bindgen_test]
async fn consuming_frames_frees_budget() {
    let raw = fake_socket();
    let budget = 4 * (16 + FRAME_OVERHEAD_BYTES);
    let ws = WasmWebSocket::with_inbound_budget(raw.clone().unchecked_into(), budget);

    for round in 0..10 {
        burst(&raw, 4, 16);
        for _ in 0..4 {
            recv(&ws).await;
        }
        assert_eq!(closes(&raw).length(), 0, "closed in round {round}");
    }
}
