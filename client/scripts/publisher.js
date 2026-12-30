// Runs in the AAC worker. Neither media nor its clock passes through the UI.
const AUDIO_BYTES_PER_SECOND = 48000;
const CONNECT_MS = 10000;
const STALL_MS = 15000;
const MAX_MEDIA_AGE_MS = 500;

export function openPublisher(config, info, encode, queueSize) {
  const { url, settings, sampleRate, framesPerChunk, videoBitrate } = config;
  // Roughly half a second at the selected rate, not a fixed MiB for every stream.
  const highWater = Math.min(1024 * 1024, Math.max(8192, ((videoBitrate || 0) + config.bitrate) / 16));
  const lowWater = highWater / 4;
  const ws = new WebSocket(url);
  const connectTimer = setTimeout(() => fail("Stream connection timeout."), CONNECT_MS);
  let capture, video, drainTimer, statsTimer;
  let closed = false, connected = false;
  let audioClock = 0, clockAt = 0, catchingUp = false;
  let maxFrameBytes, needKeyframe = false;
  let lastQueued = 0, lastProgressAt = 0;
  let audioBudget = AUDIO_BYTES_PER_SECOND, budgetAt = performance.now();
  let encodedFrames = 0, audioPacketsSent = 0, captureDrops = 0, audioDrops = 0, videoDrops = 0;
  let statsAt = budgetAt, lastFrames = 0, bytes = 0;

  function close() {
    if (closed) return;
    closed = true;
    clearTimeout(connectTimer);
    clearInterval(drainTimer);
    clearInterval(statsTimer);
    capture?.close();
    video?.close();
    ws.onopen = ws.onmessage = ws.onclose = null;
    ws.close(1000);
  }

  function fail(message, code) {
    if (closed) return;
    close();
    postMessage({ type: "error", message: String(message?.message || message), code });
  }

  function pressure(paused) {
    needKeyframe = true;
    video?.postMessage({ type: paused ? "transport-pause" : "transport-resume", maxFrameBytes });
  }

  ws.onclose = ({ code, reason }) => {
    fail(`Streamer connection closed (${code}).${reason ? " " + reason : ""}`, code);
  };
  ws.onopen = () => send(JSON.stringify(settings));
  ws.onmessage = ({ data }) => {
    let message;
    try { message = JSON.parse(data); } catch { return; }
    if (message?.type !== "ready" && message?.type !== "listeners") return;
    if (Number.isInteger(message.listeners) && message.listeners >= 0)
      postMessage({ type: "listeners", listeners: message.listeners });
    if (message.type !== "ready" || connected) return;
    maxFrameBytes = message.max_h264_frame_bytes ?? 512 * 1024;
    if (settings.mode === "video" && (!Number.isSafeInteger(maxFrameBytes) || maxFrameBytes < 1))
      return fail("Invalid H.264 frame size limit in server handshake.");
    clearTimeout(connectTimer);
    connected = true;
    statsAt = performance.now();
    statsTimer = setInterval(report, 1000);
    postMessage({ type: "ready", ...info });
  };

  function send(packet) {
    try { ws.send(packet); return true; }
    catch (error) { fail(error); return false; }
  }

  function writable(now = performance.now()) {
    if (!connected || closed || ws.readyState !== WebSocket.OPEN) return false;
    const queued = ws.bufferedAmount;
    if (!drainTimer) {
      if (queued <= highWater) return true;
      lastQueued = queued;
      lastProgressAt = now;
      drainTimer = setInterval(writable, 250);
      pressure(true);
    } else if (queued <= lowWater) {
      clearInterval(drainTimer);
      drainTimer = null;
      pressure(false);
      return true;
    } else if (queued < lastQueued) {
      lastQueued = queued;
      lastProgressAt = now;
    } else if (now - lastProgressAt >= STALL_MS) {
      fail(`Network upload stalled: ${Math.ceil(queued / 1024)} KiB queued with no progress for ${STALL_MS / 1000}s.`);
    }
    return false;
  }

  function stale(now, ageSamples) {
    return catchingUp || now - clockAt > MAX_MEDIA_AGE_MS || ageSamples > sampleRate * MAX_MEDIA_AGE_MS / 1000;
  }

  function audio(packet, timestamp) {
    if (closed) return;
    encodedFrames++;
    bytes += packet.byteLength;
    const now = performance.now();
    const age = (audioClock - timestamp) | 0;
    audioBudget = Math.min(AUDIO_BYTES_PER_SECOND, audioBudget + (now - budgetAt) * AUDIO_BYTES_PER_SECOND / 1000);
    budgetAt = now;
    if (stale(now, age) || packet.byteLength > audioBudget || !writable(now)) {
      audioDrops++;
      return;
    }
    audioBudget -= packet.byteLength;
    if (send(packet)) audioPacketsSent++;
  }

  function attachCapture(port) {
    capture = port;
    clockAt = performance.now();
    port.onmessage = ({ data }) => {
      const now = performance.now();
      // Round-trip a marker only after a stall. Everything ahead of its echo
      // was already waiting in the port, even if its sample clock looks fresh.
      if (data === null) {
        catchingUp = false;
        clockAt = now;
        if (connected && !drainTimer) pressure(false);
        return;
      }
      const { pcm, timestamp, dropped } = data;
      captureDrops = dropped;
      try {
        if (!Number.isSafeInteger(timestamp) || timestamp < 0) throw new Error("AAC timestamp is invalid.");
        if (!catchingUp && now - clockAt > MAX_MEDIA_AGE_MS) {
          catchingUp = true;
          port.postMessage(null);
        }
        clockAt = now;
        audioClock = timestamp + framesPerChunk;
        if (catchingUp || !writable(now)) {
          audioDrops++;
          return;
        }
        video?.postMessage({ type: "audio-clock", timestampSamples: audioClock, sentAt: performance.timeOrigin + now });
        if (queueSize() < config.maxPending) encode(pcm, timestamp);
        else audioDrops++;
      } catch (error) {
        fail(error);
      } finally {
        if (!closed) port.postMessage(pcm, [pcm.buffer]);
      }
    };
  }

  function attachVideo(port) {
    video = port;
    pressure(!connected || !!drainTimer);
    port.onmessage = ({ data: { packet, timestamp, key } }) => {
      const now = performance.now();
      if (!writable(now) || (needKeyframe && !key)) {
        videoDrops++;
        return;
      }
      // Never resume an H.264 prediction chain after discarding a late frame.
      if (stale(now, audioClock - timestamp * sampleRate / 1e6)) {
        videoDrops++;
        if (!needKeyframe) pressure(false);
        return;
      }
      needKeyframe = false;
      send(packet);
    };
  }

  function report() {
    const now = performance.now();
    const elapsed = Math.max(1, now - statsAt);
    postMessage({ type: "stats", stats: {
      ...info, encodedFrames, audioPacketsSent, queue: queueSize(),
      encodedFps: (encodedFrames - lastFrames) * 1000 / elapsed,
      encodedKbps: bytes * 8 / elapsed, dropped: captureDrops + audioDrops,
      videoDrops, networkPaused: !!drainTimer, bufferedAmount: ws.bufferedAmount,
    } });
    lastFrames = encodedFrames;
    statsAt = now;
    bytes = 0;
  }

  return { close, audio, attachCapture, attachVideo };
}
