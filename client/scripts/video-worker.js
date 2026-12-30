const VIDEO_FRAME_HEADER_BYTES = 5;
const H264_CLOCK_RATE = 90000;
const KEYFRAME_INTERVAL_US = 1_000_000;
const ANNEX_B_START_CODE = new Uint8Array([0, 0, 0, 1]);
const MAX_ENCODER_QUEUE = 2;
const SOURCE_BUFFER_FRAMES = 2;
const UNFOCUSED_PREVIEW_FPS = 15;
const AUDIO_CLOCK_GRACE_MS = 100;
const AUDIO_CLOCK_KEYFRAME_GAP_MS = 1000;
const BITRATE_HEADROOM = 0.85;
const DEFAULT_QP_RANGE = [18, 51];
const DEFAULT_QP_START = 28;
const KEYFRAME_RETRY_US = 250000;
const QUANTIZER_RECOVERY_STEP = 2;
const QUANTIZER_BLOCK_MS = 15000;
const QUANTIZER_HISTORY_SIZE = 64;

class VideoRateControl {
  frameTimestamps = new Float64Array(QUANTIZER_HISTORY_SIZE);
  frameQuantizers = new Uint8Array(QUANTIZER_HISTORY_SIZE);

  constructor(bitrate, frameRate, now, qp) {
    this.budget = Math.floor(bitrate * BITRATE_HEADROOM);
    // A bit allowance, not a media queue. Leave room below the server's burst limit.
    this.frameBudget = this.budget / frameRate;
    this.capacity = Math.max(this.budget * 0.5, this.frameBudget);
    this.available = this.capacity;
    this.resumeAt = 0;
    this.skipped = 0;
    this.updatedAt = now;
    this.adjustedAt = now;
    this.smoothedBitrate = this.budget;
    this.blockedUntil = 0;
    this.minQuantizer = 0;
    [this.qpMin, this.qpMax] = qp?.range ?? DEFAULT_QP_RANGE;
    this.quantizer = Math.min(this.qpMax, Math.max(this.qpMin, qp?.start ?? DEFAULT_QP_START));
    this.adjustments = 0;
    this.frameTimestamps.fill(-1);
    this.frameSlot = 0;
  }

  blockedMinimum(now) {
    if (now >= this.blockedUntil) {
      this.minQuantizer = 0;
      this.blockedUntil = 0;
    }
    return this.minQuantizer;
  }

  submit(timestamp) {
    this.frameTimestamps[this.frameSlot] = timestamp;
    this.frameQuantizers[this.frameSlot] = this.quantizer;
    this.frameSlot = (this.frameSlot + 1) % QUANTIZER_HISTORY_SIZE;
    return this.quantizer;
  }

  setQuantizer(value, now) {
    const next = Math.max(this.qpMin, this.minQuantizer, Math.min(this.qpMax, value));
    if (next === this.quantizer) return;
    this.quantizer = next;
    this.adjustedAt = now;
    this.adjustments++;
  }

  blockFrame(timestamp, step, now) {
    const slot = this.frameTimestamps.indexOf(timestamp);
    const frameQuantizer = slot < 0 ? this.quantizer : this.frameQuantizers[slot];
    this.minQuantizer = Math.max(this.blockedMinimum(now), Math.min(this.qpMax, frameQuantizer + step));
    this.blockedUntil = now + QUANTIZER_BLOCK_MS;
    this.setQuantizer(this.quantizer, now);
  }

  record(bytes, now, timestamp) {
    const elapsed = Math.max(0, now - this.updatedAt) / 1000;
    this.updatedAt = now;
    this.available = Math.min(this.capacity, this.available + elapsed * this.budget) - bytes * 8;
    if (this.available < 0) {
      const framesOver = Math.ceil(-this.available / this.frameBudget);
      this.blockFrame(timestamp, Math.min(6, framesOver), now);
      // QP alone cannot bound the bitrate. Pay for the excess before encoding
      // another frame; dropping an already encoded P-frame would break the GOP.
      this.resumeAt = now - this.available * 1000 / this.budget;
    }
  }

  canSubmit() {
    if (!this.resumeAt) return true;
    if (performance.now() < this.resumeAt) {
      this.skipped++;
      return false;
    }
    this.resumeAt = 0;
    return true;
  }

  update(actualBitrate, elapsed, now, canImprove) {
    this.blockedMinimum(now);
    // Keep a short bitrate history; recover slowly and leave room for the next QP step.
    this.smoothedBitrate += ((actualBitrate - this.smoothedBitrate) * elapsed) / (2 + elapsed);
    const nextQuantizer = this.quantizer - QUANTIZER_RECOVERY_STEP;
    if (
      canImprove &&
      nextQuantizer >= Math.max(this.qpMin, this.minQuantizer) &&
      now - this.adjustedAt >= 1000 &&
      Math.max(actualBitrate, this.smoothedBitrate) < this.budget * 0.75
    ) {
      this.setQuantizer(nextQuantizer, now);
    }
  }
}

// Each publication gets a fresh worker. Only the source can change in place.
let closed = true;
let commandQueue = Promise.resolve();
let publisher, encoder, rateControl;
let width, height, fps, bitrateLimit, maxFrameBytes;
let networkPaused = false;
let avcHeader = null;
let forceNextKeyframe = true;
let lastKeyframeTimestampUs = -KEYFRAME_INTERVAL_US;
// Null while synchronized; otherwise the earliest media timestamp for a recovery IDR.
let retryKeyframeAtUs = null;

let preview, background, lastFrame;
let previewPending = false;
let previewHidden = false;
let previewIntervalUs = 0;
let nextPreviewUs = 0;
let outputPath = "placeholder";
let placeholderImage;
let placeholder = true;
let sampleHidden = false;
let sourceReader = null;
const sourceBuffer = [];
let sourceBufferReadyAt = 0;
let renderedSourceFrame = false;

let pacingTimer = 0;
let scheduledFrameIndex = 0;
let lastFrameIndex = -1;
let audioSampleRate;
let audioClockMs = 0;
let audioClockUpdatedAt = 0;
let audioClockReady = false;

let statsTimer, lastStatsAt;
let sourceFrames = 0, submitted = 0, encoded = 0, encodedBytes = 0;
let sourceBufferDrops = 0, queueDrops = 0, repeatedFrames = 0, oversizedFrames = 0;

function errorText(error) {
  return error && error.message ? error.message : String(error);
}

async function fail(error) {
  if (closed) return;
  postMessage({ type: "error", message: errorText(error) });
  await closeAll();
}

function enqueue(task) {
  commandQueue = commandQueue.then(task, task).catch(fail);
}

function avcDescriptionToAnnexB(description) {
  if (!description) return null;
  const data = new Uint8Array(description);
  if (data.length < 7 || data[0] !== 1) return null;
  let offset = 5;
  const parts = [];
  const spsCount = data[offset++] & 0x1f;
  for (let i = 0; i < spsCount; i++) {
    if (offset + 2 > data.length) return null;
    const length = (data[offset] << 8) | data[offset + 1];
    offset += 2;
    if (offset + length > data.length) return null;
    parts.push(data.subarray(offset, offset + length));
    offset += length;
  }
  if (offset >= data.length) return null;
  const ppsCount = data[offset++];
  for (let i = 0; i < ppsCount; i++) {
    if (offset + 2 > data.length) return null;
    const length = (data[offset] << 8) | data[offset + 1];
    offset += 2;
    if (offset + length > data.length) return null;
    parts.push(data.subarray(offset, offset + length));
    offset += length;
  }
  const total = parts.reduce((sum, part) => sum + 4 + part.byteLength, 0);
  if (total === 0) return null;
  const out = new Uint8Array(total);
  let write = 0;
  for (const part of parts) {
    out.set(ANNEX_B_START_CODE, write);
    write += 4;
    out.set(part, write);
    write += part.byteLength;
  }
  return out;
}

function sendVideoPacket(chunk, header) {
  const key = chunk.type === "key";
  if (retryKeyframeAtUs !== null && !key) return; // May already have been in the encoder queue.
  const headerLength = key && header ? header.byteLength : 0;
  const bytes = chunk.byteLength + headerLength;
  if (bytes > maxFrameBytes) {
    oversizedFrames++;
    const step = Math.max(2, Math.ceil(6 * Math.log2(bytes / maxFrameBytes)));
    rateControl.blockFrame(chunk.timestamp, step, performance.now());
    retryKeyframeAtUs ??= 0;
    return;
  }
  retryKeyframeAtUs = null;
  const packet = new Uint8Array(bytes + VIDEO_FRAME_HEADER_BYTES);
  const rtpTimestamp = Math.round((chunk.timestamp * H264_CLOCK_RATE) / 1000000) >>> 0;
  packet[0] = key ? 0x01 : 0x02;
  packet[1] = rtpTimestamp >>> 24;
  packet[2] = rtpTimestamp >>> 16;
  packet[3] = rtpTimestamp >>> 8;
  packet[4] = rtpTimestamp;
  if (headerLength) packet.set(header, VIDEO_FRAME_HEADER_BYTES);
  chunk.copyTo(packet.subarray(VIDEO_FRAME_HEADER_BYTES + headerLength));
  encodedBytes += packet.byteLength;
  rateControl.record(packet.byteLength, performance.now(), chunk.timestamp);
  publisher.postMessage({ packet: packet.buffer, timestamp: chunk.timestamp, key }, [packet.buffer]);
}

function frameContext(canvas) {
  const ctx = canvas.getContext("2d", { alpha: false, desynchronized: true, colorSpace: "srgb" });
  if (!ctx) throw new Error("OffscreenCanvas 2D context is not available.");
  // Replace the entire opaque canvas, including black bars outside the image.
  ctx.globalCompositeOperation = "copy";
  return ctx;
}

function backgroundContext() {
  // An extra surface is optional on devices with a tight GPU memory budget.
  try { return frameContext(new OffscreenCanvas(width, height)); }
  catch { return preview; }
}

function drawFrame(ctx, frame) {
  const sourceWidth = frame.displayWidth || frame.width;
  const sourceHeight = frame.displayHeight || frame.height;
  const scale = Math.min(width / sourceWidth, height / sourceHeight);
  const drawWidth = Math.max(1, Math.round(sourceWidth * scale));
  const drawHeight = Math.max(1, Math.round(sourceHeight * scale));
  const x = Math.floor((width - drawWidth) / 2);
  const y = Math.floor((height - drawHeight) / 2);
  ctx.drawImage(frame, x, y, drawWidth, drawHeight);
}

function setPreview(state) {
  previewHidden = state === "hidden";
  previewIntervalUs = state === "unfocused" ? Math.floor(1e6 / UNFOCUSED_PREVIEW_FPS) : 0;
  nextPreviewUs = 0;
  if (!previewHidden) refreshPreview(lastFrame?.timestamp);
  if (state === "focused") background = null;
}

function refreshPreview(timestamp) {
  if (!previewPending) return;
  preview.drawImage(lastFrame, 0, 0);
  previewPending = false;
  nextPreviewUs = timestamp + previewIntervalUs;
}

async function loadPlaceholderImage(url) {
  if (!url) throw new Error("Video placeholder image URL is missing.");
  if (!("createImageBitmap" in self)) throw new Error("createImageBitmap is not available in worker.");
  const response = await fetch(url);
  if (!response.ok) throw new Error(`Video placeholder image failed to load: ${response.status}`);
  return createImageBitmap(await response.blob());
}

function mediaTimeMs() {
  if (!audioClockReady) return 0;
  const elapsed = Math.max(0, performance.now() - audioClockUpdatedAt);
  return audioClockMs + Math.min(elapsed, AUDIO_CLOCK_GRACE_MS);
}

function audioClockIsFresh() {
  return audioClockReady && performance.now() - audioClockUpdatedAt < AUDIO_CLOCK_GRACE_MS;
}

function syncAudioClock({ timestampSamples: samples, sentAt }) {
  if (!Number.isSafeInteger(samples) || samples < 0) return;
  // Worker time origins differ. Ignore ticks queued while the encoder was stalled.
  const updatedAt = sentAt - performance.timeOrigin;
  if (performance.now() - updatedAt > AUDIO_CLOCK_GRACE_MS) return;
  const nextClockMs = (samples * 1000) / audioSampleRate;
  if (audioClockReady && nextClockMs <= audioClockMs) return;
  if (audioClockReady && updatedAt - audioClockUpdatedAt >= AUDIO_CLOCK_KEYFRAME_GAP_MS) {
    forceNextKeyframe = true;
  }
  audioClockMs = nextClockMs;
  audioClockUpdatedAt = updatedAt;
  audioClockReady = true;
  if (previewHidden && sampleHidden) postMessage({ type: "sample" });
  startCurrentOutput();
}

function frameTimestampUs(frameIndex) {
  return Math.round((frameIndex * 1000000) / fps);
}

function createOutputFrame(source, showPlaceholder, timestamp, duration) {
  const refresh = !previewHidden && timestamp >= nextPreviewUs;
  if (lastFrame && !source && (!showPlaceholder || outputPath === "placeholder")) {
    if (refresh) refreshPreview(timestamp);
    return new VideoFrame(lastFrame, { timestamp, duration });
  }

  // Draw only once. Frames not due for preview bypass DOM compositing and the ambient blur.
  lastFrame?.close();
  const target = source && !refresh ? (background ??= backgroundContext()) : preview;
  previewPending = target !== preview;
  if (source || outputPath !== "placeholder") drawFrame(target, source || placeholderImage);
  if (refresh) nextPreviewUs = timestamp + previewIntervalUs;
  outputPath = source ? "normalized" : "placeholder";
  lastFrame = new VideoFrame(target.canvas, { timestamp, duration });
  return lastFrame;
}

function submitFrame(source, showPlaceholder, timestamp, duration) {
  if (closed || networkPaused || !encoder || encoder.state !== "configured") return false;
  if (!rateControl.canSubmit()) return false;

  const frame = createOutputFrame(source, showPlaceholder, timestamp, duration);
  try {
    const keyFrame =
      retryKeyframeAtUs !== null ||
      forceNextKeyframe ||
      timestamp - lastKeyframeTimestampUs >= KEYFRAME_INTERVAL_US;
    encoder.encode(frame, { keyFrame, avc: { quantizer: rateControl.submit(timestamp) } });
    forceNextKeyframe = false;
    if (keyFrame) lastKeyframeTimestampUs = timestamp;
    if (retryKeyframeAtUs !== null) retryKeyframeAtUs = timestamp + KEYFRAME_RETRY_US;
    if (!source && !showPlaceholder) repeatedFrames++;
    submitted++;
    return true;
  } finally {
    if (frame !== lastFrame) frame.close();
  }
}

function clearPacingTimer() {
  clearTimeout(pacingTimer);
  pacingTimer = 0;
  if (encoder?.ondequeue) encoder.ondequeue = null;
}

function scheduleNextFrame() {
  if (closed || networkPaused || pacingTimer || !audioClockReady || encoder.ondequeue) return;
  const elapsedMs = mediaTimeMs();
  const elapsedFrame = Math.ceil((elapsedMs * fps) / 1000);
  scheduledFrameIndex = Math.max(elapsedFrame, lastFrameIndex + 1);
  const delay = Math.max(0, (scheduledFrameIndex * 1000) / fps - elapsedMs);
  pacingTimer = setTimeout(runPacing, delay);
}

function onEncoderReady() {
  if (this !== encoder || encoder.encodeQueueSize >= MAX_ENCODER_QUEUE) return;
  encoder.ondequeue = null;
  if (closed || networkPaused || !audioClockIsFresh()) return;
  const current = Math.floor(mediaTimeMs() * fps / 1000);
  queueDrops += Math.max(0, current - scheduledFrameIndex);
  runPacing();
}

function runPacing() {
  pacingTimer = 0;
  if (closed || networkPaused) return;
  const elapsedMs = mediaTimeMs();
  const scheduledAtMs = (scheduledFrameIndex * 1000) / fps;
  if (scheduledAtMs > elapsedMs) {
    if (!audioClockIsFresh()) return;
    pacingTimer = setTimeout(runPacing, Math.max(1, scheduledAtMs - elapsedMs));
    return;
  }
  const frameIndex = Math.max(scheduledFrameIndex, Math.floor((elapsedMs * fps) / 1000));
  // An encoder slot can free up before the next deadline. Keep reading the
  // bounded source buffer and recheck the audio clock instead of queuing work.
  if (encoder.encodeQueueSize >= MAX_ENCODER_QUEUE) {
    scheduledFrameIndex = frameIndex;
    encoder.ondequeue = onEncoderReady;
    return;
  }
  const timestamp = frameTimestampUs(frameIndex);
  const duration = frameTimestampUs(frameIndex + 1) - timestamp;
  lastFrameIndex = frameIndex;
  if (retryKeyframeAtUs !== null && timestamp < retryKeyframeAtUs) {
    scheduleNextFrame();
    return;
  }
  const sourceReady =
    !placeholder &&
    (renderedSourceFrame ||
      sourceBuffer.length >= SOURCE_BUFFER_FRAMES ||
      elapsedMs >= sourceBufferReadyAt);
  // A paused file or image may have no next frame. Consume this one only after submission.
  const source = sourceReady ? sourceBuffer[0] : null;
  const showPlaceholder = placeholder || (!renderedSourceFrame && !source);
  try {
    if (submitFrame(source, showPlaceholder, timestamp, duration) && source) {
      sourceBuffer.shift().close();
      renderedSourceFrame = true;
    }
  } catch (error) {
    void fail(error);
    return;
  }
  scheduleNextFrame();
}

function startCurrentOutput() {
  if (closed || networkPaused) return;
  if (!placeholder && !renderedSourceFrame && sourceBuffer.length === 0) return;
  // Either a frame or an audio tick can beat a throttled timer to its deadline.
  if (!pacingTimer) scheduleNextFrame();
  else if (scheduledFrameIndex * 1000 <= mediaTimeMs() * fps) {
    clearPacingTimer();
    runPacing();
  }
}

function clearSourceBuffer() {
  for (const frame of sourceBuffer) frame.close();
  sourceBuffer.length = 0;
}

function enterPlaceholder() {
  clearSourceBuffer();
  renderedSourceFrame = false;
  placeholder = true;
  forceNextKeyframe = true;
  startCurrentOutput();
}

function onSourceFrame(frame) {
  sourceFrames++;
  if (sourceBuffer.length === SOURCE_BUFFER_FRAMES) {
    sourceBuffer.shift().close();
    sourceBufferDrops++;
  }
  sourceBuffer.push(frame);
  if (placeholder) {
    sourceBufferReadyAt = mediaTimeMs() + 1000 / fps;
    renderedSourceFrame = false;
    forceNextKeyframe = true;
  }
  placeholder = false;
  startCurrentOutput();
}

async function stopSource() {
  sampleHidden = false;
  const reader = sourceReader;
  sourceReader = null;
  if (reader) {
    try { await reader.cancel(); } catch {}
  }
}

async function readSource(reader) {
  try {
    while (reader === sourceReader) {
      const { done, value } = await reader.read();
      if (reader !== sourceReader) {
        value?.close();
        return;
      }
      if (done) return enterPlaceholder();
      onSourceFrame(value);
    }
  } catch (error) {
    if (reader === sourceReader) await fail(error);
  } finally {
    if (reader === sourceReader) sourceReader = null;
    reader.releaseLock();
  }
}

function fileFrames(port) {
  return new ReadableStream({
    start(controller) {
      port.onmessage = ({ data }) => {
        if (typeof data === "string") { port.close(); controller.error(new Error(data)); }
        else controller.enqueue(data);
      };
    },
    pull() { port.postMessage(null); },
    cancel() { port.close(); },
  }, { highWaterMark: 0 });
}

async function setSource(frames, fallback) {
  await stopSource();
  if (!placeholder) enterPlaceholder();

  sourceReader = (frames instanceof MessagePort ? fileFrames(frames) : frames).getReader();
  sampleHidden = fallback;
  void readSource(sourceReader);
  postMessage({ type: "source-ready" });
}

async function usePlaceholder() {
  if (placeholder && !sourceReader) return;
  await stopSource();
  enterPlaceholder();
}

function postStats() {
  const now = performance.now();
  const elapsed = Math.max((now - lastStatsAt) / 1000, 0.001);
  const actualBitrate = (encodedBytes * 8) / elapsed;
  if (!networkPaused && !placeholder && encoded > 0) {
    rateControl.update(actualBitrate, elapsed, now, encoded >= fps * elapsed * 0.9);
  }
  postMessage({
    type: "stats",
    stats: {
      queueDrops,
      budgetDrops: rateControl.skipped,
      oversizedFrames,
      maxFrameBytes,
      sourceBufferDrops,
      repeatedFrames,
      submittedFps: submitted / elapsed,
      fps: encoded / elapsed,
      sourceFps: sourceFrames / elapsed,
      kbps: actualBitrate / 1000,
      queue: encoder.encodeQueueSize,
      path: outputPath,
      limitKbps: bitrateLimit / 1000,
      minQuantizer: rateControl.blockedMinimum(now),
      quantizerAdjustments: rateControl.adjustments,
      quantizer: rateControl.quantizer,
    },
  });
  lastStatsAt = now;
  sourceFrames = submitted = encoded = encodedBytes = 0;
}

const H264_LEVELS = [
  [0x1f, 3600, 108000, 14000],
  [0x20, 5120, 216000, 20000],
  [0x28, 8192, 245760, 20000],
  [0x29, 8192, 245760, 50000],
  [0x2a, 8704, 522240, 50000],
  [0x32, 22080, 589824, 100000],
  [0x33, 36864, 983040, 100000],
  [0x34, 36864, 2073600, 100000],
  [0x3c, 139264, 4177920, 100000],
  [0x3d, 139264, 8355840, 100000],
  [0x3e, 139264, 16711680, 100000],
];

function h264Codec(nextWidth, nextHeight, nextFps, nextBitrate) {
  const frameMacroblocks = Math.ceil(nextWidth / 16) * Math.ceil(nextHeight / 16);
  const macroblocksPerSecond = frameMacroblocks * nextFps;
  const bitrateKbps = Math.ceil(nextBitrate / 1000);
  const level = H264_LEVELS.find(
    ([, maxFrame, maxSecond, maxBitrate]) =>
      frameMacroblocks <= maxFrame && macroblocksPerSecond <= maxSecond && bitrateKbps <= maxBitrate,
  );
  if (!level) throw new Error("Video preset exceeds supported H.264 levels.");
  return `avc1.42E0${level[0].toString(16).padStart(2, "0").toUpperCase()}`;
}

function encoderConfig(nextWidth, nextHeight, nextFps, nextBitrate) {
  return {
    codec: h264Codec(nextWidth, nextHeight, nextFps, nextBitrate),
    width: nextWidth,
    height: nextHeight,
    bitrate: Math.floor(nextBitrate * BITRATE_HEADROOM),
    bitrateMode: "quantizer",
    framerate: nextFps,
    hardwareAcceleration: "prefer-hardware",
    latencyMode: "realtime",
    avc: { format: "annexb" },
  };
}

async function assertEncoderSupport(config) {
  if (!VideoEncoder.isConfigSupported) return;
  const support = await VideoEncoder.isConfigSupported(config);
  if (!support.supported || support.config?.bitrateMode !== "quantizer") {
    throw new Error(
      `Native H.264 WebCodecs quantizer mode ${config.width}x${config.height}@${config.framerate} is not supported.`,
    );
  }
}

function createEncoder(config) {
  const next = new VideoEncoder({
    output(chunk, metadata) {
      if (closed || networkPaused) return;
      const description = metadata && metadata.decoderConfig && metadata.decoderConfig.description;
      avcHeader = avcDescriptionToAnnexB(description) || avcHeader;
      encoded++;
      sendVideoPacket(chunk, avcHeader);
    },
    error(error) {
      if (!closed) void fail(error);
    },
  });
  next.configure(config);
  return next;
}

async function init(message) {
  closed = false;
  width = message.canvas.width;
  height = message.canvas.height;
  fps = message.fps;
  bitrateLimit = message.bitrate;
  audioSampleRate = Number(message.audioSampleRate);
  if (!Number.isFinite(audioSampleRate) || audioSampleRate <= 0) {
    throw new Error("Audio clock sample rate is invalid.");
  }

  if (!("VideoEncoder" in self) || !("VideoFrame" in self)) {
    throw new Error("Native H.264 WebCodecs video encoder is not available in worker.");
  }
  if (!("OffscreenCanvas" in self)) {
    throw new Error("Worker video pipeline is not available in this browser.");
  }

  const config = encoderConfig(width, height, fps, bitrateLimit);
  await assertEncoderSupport(config);
  preview = frameContext(message.canvas);
  placeholderImage = await loadPlaceholderImage(message.placeholderUrl);
  drawFrame(preview, placeholderImage);
  encoder = createEncoder(config);
  lastStatsAt = performance.now();
  rateControl = new VideoRateControl(bitrateLimit, fps, lastStatsAt, message.qp);
  publisher = message.port;
  publisher.onmessage = ({ data }) => {
    if (closed) return;
    if (data.type === "audio-clock") syncAudioClock(data);
    else if (data.type === "transport-pause") {
      networkPaused = true;
      clearPacingTimer();
      rateControl.setQuantizer(rateControl.quantizer + 2, performance.now());
    } else if (data.type === "transport-resume") {
      maxFrameBytes = data.maxFrameBytes;
      networkPaused = false;
      forceNextKeyframe = true;
      audioClockReady = false;
      clearPacingTimer();
    }
  };
  statsTimer = setInterval(postStats, 1000);
  postMessage({ type: "ready" });
}

async function closeAll() {
  if (closed) return;
  closed = true;
  publisher?.close();
  clearPacingTimer();
  clearInterval(statsTimer);
  await stopSource();
  clearSourceBuffer();
  // No consumer remains for queued frames, so close without flushing.
  if (encoder && encoder.state !== "closed") encoder.close();
  placeholderImage?.close();
  lastFrame?.close();
}

async function handleMessage(message) {
  if (message.type === "init") {
    await init(message);
  } else if (message.type === "preview" && !closed) {
    setPreview(message.state);
  } else if (message.type === "source" && !closed) {
    await setSource(message.frames, message.sampleHidden);
  } else if (message.type === "placeholder" && !closed) {
    await usePlaceholder();
  } else if (message.type === "close") {
    await closeAll();
    postMessage({ type: "closed" });
  }
}

self.onmessage = (event) => enqueue(() => handleMessage(event.data || {}));
