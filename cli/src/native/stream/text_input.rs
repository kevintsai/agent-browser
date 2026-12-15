//! fleetmux fork — text input targets and IME composition on the viewport stream.
//!
//! A viewer that owns an input method (a native app showing the stream) has to know two things the
//! stream did not carry: whether the page's focus is somewhere text can be composed, and where, so the
//! candidate window can sit next to it. Without the first, the viewer must either never use the input
//! method or always use it, and always means a game's WASD keys disappear into a composition.
//!
//! A small script runs in an ISOLATED world of every frame and reports focus changes through a CDP
//! binding that exists only in that world, so the page can neither see nor call it. It reports facts
//! about the focused element (can it compose, where is it) and never its content.
//!
//! Known limit: cross-origin iframes live in their own CDP session, which the script is not installed
//! in. Focus inside one reports nothing, and the viewer keeps sending plain key events.

use serde_json::{json, Value};

use crate::native::cdp::client::CdpClient;

use super::timestamp_ms;

const WORLD: &str = "agentBrowserTextInput";
pub(super) const BINDING: &str = "__agentBrowserTextInput";

/// Idempotent per world: running it again (a stream client attached) only reports the current state.
const SCRIPT: &str = r#"(() => {
  const g = globalThis;
  if (g.__reportTextInput) { g.__reportTextInput(true); return; }
  const composing = new Set(['text', 'search', 'url', 'email', 'tel']);
  const deepActive = () => {
    let el = document.activeElement;
    while (el && el.shadowRoot && el.shadowRoot.activeElement) el = el.shadowRoot.activeElement;
    return el;
  };
  const composes = (el) => {
    if (!el) return false;
    if (el.tagName === 'TEXTAREA') return !el.readOnly && !el.disabled;
    if (el.tagName === 'INPUT') return composing.has(el.type) && !el.readOnly && !el.disabled;
    return el.isContentEditable === true || document.designMode === 'on';
  };
  const rectOf = (el) => {
    let r = null;
    if (el.tagName !== 'INPUT' && el.tagName !== 'TEXTAREA') {
      const sel = document.getSelection();
      if (sel && sel.rangeCount) {
        const rects = sel.getRangeAt(0).getClientRects();
        if (rects.length) r = rects[rects.length - 1];
      }
    }
    r = r || el.getBoundingClientRect();
    let x = r.left, y = r.top;
    try {
      for (let w = window; w !== w.parent && w.frameElement; w = w.parent) {
        const f = w.frameElement.getBoundingClientRect();
        x += f.left + w.frameElement.clientLeft; y += f.top + w.frameElement.clientTop;
      }
    } catch {}
    return { x, y, width: r.width, height: r.height };
  };
  let last = '';
  const report = (force) => {
    const el = deepActive();
    // Focus is inside a child frame: that frame reports, this one has nothing to say.
    if (el && (el.tagName === 'IFRAME' || el.tagName === 'FRAME')) return;
    // Only the top frame may say "nothing is focused" unprompted; a child that never had focus must not.
    if (force && window !== window.parent && !document.hasFocus()) return;
    const ok = composes(el);
    const payload = JSON.stringify(ok ? { composes: true, rect: rectOf(el) } : { composes: false });
    if (!force && payload === last) return;
    last = payload;
    g.__agentBrowserTextInput(payload);
  };
  g.__reportTextInput = report;
  let queued = false;
  // Deferred: during `focusout` the next element is not active yet, so reporting inline would send a
  // spurious "nothing" between two fields and make the viewer drop its composition.
  const later = () => {
    if (queued) return;
    queued = true;
    setTimeout(() => { queued = false; report(false); }, 0);
  };
  for (const type of ['focusin', 'focusout', 'selectionchange', 'scroll']) {
    document.addEventListener(type, later, { capture: true, passive: true });
  }
  window.addEventListener('resize', later, { passive: true });
  report(true);
})()"#;

/// Install the reporter in the session and have every existing frame report once. Returns the script
/// registration, which the caller removes when the loop for this session ends. Best effort: a browser
/// without these commands leaves the viewer on plain key events.
pub(super) async fn install(client: &CdpClient, session_id: Option<&str>) -> Option<String> {
    client
        .send_command(
            "Runtime.addBinding",
            Some(json!({ "name": BINDING, "executionContextName": WORLD })),
            session_id,
        )
        .await
        .ok()?;
    client
        .send_command(
            "Page.addScriptToEvaluateOnNewDocument",
            Some(json!({ "source": SCRIPT, "worldName": WORLD, "runImmediately": true })),
            session_id,
        )
        .await
        .ok()?
        .get("identifier")
        .and_then(Value::as_str)
        .map(String::from)
}

/// Undo [`install`]'s registration, so restarts of the loop do not pile up copies of the script.
pub(super) async fn uninstall(client: &CdpClient, session_id: Option<&str>, identifier: &str) {
    let _ = client
        .send_command(
            "Page.removeScriptToEvaluateOnNewDocument",
            Some(json!({ "identifier": identifier })),
            session_id,
        )
        .await;
}

/// The stream message for a `Runtime.bindingCalled` event, or None when it is not ours.
pub(super) fn message(params: &Value) -> Option<Value> {
    if params.get("name").and_then(Value::as_str) != Some(BINDING) {
        return None;
    }
    let payload: Value = serde_json::from_str(params.get("payload")?.as_str()?).ok()?;
    let composes = payload.get("composes")?.as_bool()?;
    let mut msg = json!({
        "type": "text-input-target",
        "composes": composes,
        "timestamp": timestamp_ms(),
    });
    if let (true, Some(rect)) = (composes, payload.get("rect").and_then(rect)) {
        msg["rect"] = rect;
    }
    Some(msg)
}

/// Rebuilt field by field, so only finite numbers reach a viewer.
fn rect(raw: &Value) -> Option<Value> {
    let n = |key: &str| {
        raw.get(key)
            .and_then(Value::as_f64)
            .filter(|v| v.is_finite())
    };
    Some(json!({
        "x": n("x")?, "y": n("y")?, "width": n("width")?, "height": n("height")?,
    }))
}

/// `Input.imeSetComposition` params for a client `input_ime_composition` message. An empty `text`
/// cancels the composition. The selection is in UTF-16 units of `text` and defaults to its end.
pub(super) fn composition_params(parsed: &Value) -> Option<Value> {
    const MAX_UTF16: usize = 4096;
    let text = parsed.get("text").and_then(Value::as_str)?;
    let len = text.encode_utf16().count();
    if len > MAX_UTF16 {
        return None;
    }
    let position = |key: &str, default: usize| {
        parsed
            .get(key)
            .and_then(Value::as_u64)
            .map_or(default, |v| usize::try_from(v).unwrap_or(len).min(len))
    };
    let end = position("selectionEnd", len);
    let start = position("selectionStart", end).min(end);
    Some(json!({ "text": text, "selectionStart": start, "selectionEnd": end }))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn called(name: &str, payload: &str) -> Value {
        json!({ "name": name, "payload": payload, "executionContextId": 1 })
    }

    #[test]
    fn a_composing_target_carries_its_rect() {
        let msg = message(&called(
            BINDING,
            r#"{"composes":true,"rect":{"x":1.5,"y":2,"width":30,"height":4}}"#,
        ))
        .unwrap();
        assert_eq!(msg["type"], "text-input-target");
        assert_eq!(msg["composes"], true);
        assert_eq!(
            msg["rect"],
            json!({ "x": 1.5, "y": 2.0, "width": 30.0, "height": 4.0 })
        );
    }

    #[test]
    fn other_bindings_and_malformed_payloads_are_ignored() {
        assert!(message(&called("somethingElse", r#"{"composes":true}"#)).is_none());
        assert!(message(&called(BINDING, "not json")).is_none());
        assert!(message(&called(BINDING, r#"{"composes":"yes"}"#)).is_none());
    }

    #[test]
    fn a_bad_rect_is_dropped_but_the_target_still_counts() {
        let msg = message(&called(BINDING, r#"{"composes":true,"rect":{"x":"1"}}"#)).unwrap();
        assert_eq!(msg["composes"], true);
        assert!(msg.get("rect").is_none());
    }

    #[test]
    fn composition_selection_is_utf16_clamped_and_ordered() {
        assert_eq!(
            composition_params(&json!({ "text": "ㄋㄧˇ" })).unwrap(),
            json!({ "text": "ㄋㄧˇ", "selectionStart": 3, "selectionEnd": 3 })
        );
        assert_eq!(
            composition_params(&json!({ "text": "𠮷", "selectionStart": 9, "selectionEnd": 9 }))
                .unwrap(),
            json!({ "text": "𠮷", "selectionStart": 2, "selectionEnd": 2 })
        );
        assert_eq!(
            composition_params(&json!({ "text": "ab", "selectionStart": 2, "selectionEnd": 1 }))
                .unwrap()["selectionStart"],
            1
        );
    }

    #[test]
    fn an_empty_composition_cancels_and_a_missing_text_is_refused() {
        assert_eq!(
            composition_params(&json!({ "text": "" })).unwrap(),
            json!({ "text": "", "selectionStart": 0, "selectionEnd": 0 })
        );
        assert!(composition_params(&json!({})).is_none());
        assert!(composition_params(&json!({ "text": "x".repeat(5000) })).is_none());
    }
}
