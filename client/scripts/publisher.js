// One WebSocket per publication. Both tracks share its backpressure and failure state.
const HIGH_WATER_BYTES = 1024 * 1024;
const LOW_WATER_BYTES = 256 * 1024;
const STALL_MS = 5000;
const AUDIO_BYTES_PER_SECOND = 48000;

export function openPublisher(url, settings, { onListeners, onFailure, tr }) {
  const ws = new WebSocket(url);
  let accepted = false, ended = false;
  let drainTimer = null, lastQueued = 0, lastProgressAt = 0;
  let onPressure = null, needKeyframe = false;
  let audioBudget = AUDIO_BYTES_PER_SECOND, budgetAt = performance.now();
  let resolveReady, rejectReady;
  const ready = new Promise((resolve, reject) => {
    resolveReady = resolve;
    rejectReady = reject;
  });
  const timer = setTimeout(() => fail(new Error("Stream connection timeout.")), 10000);

  function stopDrainCheck() {
    clearInterval(drainTimer);
    drainTimer = null;
  }

  function fail(error) {
    if (ended) return;
    ended = true;
    clearTimeout(timer);
    stopDrainCheck();
    if (accepted) onFailure(error);
    else rejectReady(error);
  }

  ws.onopen = () => {
    if (!ended) send(JSON.stringify(settings));
  };
  ws.onmessage = ({ data }) => {
    if (ended) return;
    let message;
    try { message = JSON.parse(data); } catch { return; }
    if (message?.type !== "ready" && message?.type !== "listeners") return;
    if (Number.isInteger(message.listeners) && message.listeners >= 0) onListeners(message.listeners);
    if (message.type !== "ready" || accepted) return;
    // Older servers omit this field and use the original 512 KiB limit.
    const { max_h264_frame_bytes: limit = 512 * 1024 } = message;
    if (settings.mode === "video" && (!Number.isSafeInteger(limit) || limit < 1))
      return fail(new Error("Invalid H.264 frame size limit in server handshake."));
    accepted = true;
    clearTimeout(timer);
    resolveReady(limit);
  };
  ws.onclose = ({ code, reason }) => {
    if (code === 4409) return fail(new Error(tr("streamIdInUse")));
    const detail = reason || (code === 1006 ? tr("abnormalCloseHint") : "");
    fail(new Error(`Streamer connection closed (${code}).${detail ? " " + detail : ""}`));
  };

  function send(packet) {
    try { ws.send(packet); return true; }
    catch (error) { fail(error); return false; }
  }

  function writable(now = performance.now()) {
    if (ended || !accepted || ws.readyState !== WebSocket.OPEN) return false;
    const queued = ws.bufferedAmount;
    if (drainTimer === null) {
      if (queued <= HIGH_WATER_BYTES) return true;
      lastQueued = queued;
      lastProgressAt = now;
      // Pausing the video worker can leave no incoming packets to trigger a drain check.
      drainTimer = setInterval(writable, 250);
      needKeyframe = true;
      onPressure?.(true);
    } else if (queued <= LOW_WATER_BYTES) {
      stopDrainCheck();
      onPressure?.(false);
      return true;
    } else if (queued < lastQueued) {
      lastQueued = queued;
      lastProgressAt = now;
    } else if (now - lastProgressAt >= STALL_MS) {
      fail(new Error(`Network upload stalled: ${Math.ceil(queued / 1024)} KiB queued with no progress for ${STALL_MS / 1000}s.`));
    }
    return false;
  }

  return {
    ready,
    get open() { return accepted && !ended && ws.readyState === WebSocket.OPEN; },
    get bufferedAmount() { return ws.bufferedAmount; },
    get congested() { return drainTimer !== null; },
    watchVideoPressure(handler) {
      onPressure = handler;
      if (drainTimer !== null) handler(true);
      return () => { if (onPressure === handler) onPressure = null; };
    },
    sendAudio(packet) {
      const now = performance.now();
      if (!writable(now)) return false;
      audioBudget = Math.min(AUDIO_BYTES_PER_SECOND, audioBudget + (now - budgetAt) * AUDIO_BYTES_PER_SECOND / 1000);
      budgetAt = now;
      if (packet.byteLength > audioBudget) return false;
      audioBudget -= packet.byteLength;
      return send(packet);
    },
    sendVideo(packet) {
      if (!writable(performance.now())) return false;
      if (needKeyframe && new Uint8Array(packet, 0, 1)[0] !== 0x01) return false;
      needKeyframe = false;
      return send(packet);
    },
    close(code = 1000, reason = "stop") {
      if (!accepted && !ended) fail(new Error("Stream connection cancelled."));
      ended = true;
      stopDrainCheck();
      onPressure = ws.onopen = ws.onmessage = ws.onclose = null;
      if (ws.readyState === WebSocket.OPEN || ws.readyState === WebSocket.CONNECTING) ws.close(code, reason);
    },
  };
}
