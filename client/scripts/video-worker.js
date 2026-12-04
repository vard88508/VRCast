const VIDEO_FRAME_HEADER_BYTES = 5;
const H264_CLOCK_RATE = 90000;
const ANNEX_B_START_CODE = new Uint8Array([0, 0, 0, 1]);
const MAX_ENCODER_QUEUE = 2;
const SOURCE_BUFFER_FRAMES = 2;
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
  minQuantizer = 0; // Zero means no temporary block.
  blockedUntil = 0;

  reset(bitrate, frameRate, now, qp) {
    this.budget = Math.floor(bitrate * BITRATE_HEADROOM);
    // A bit allowance, not a media queue. Leave room below the server's burst limit.
    this.capacity = Math.max(this.budget * 0.5, this.budget / frameRate);
    this.available = this.capacity;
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
      this.blockFrame(timestamp, 1, now);
      this.available = 0;
    }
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

let encoder = null;
let canvas = null;
let ctx = null;
let sourceReader = null;
let sourceGeneration = 0;
let sourceBuffer = [];
let sourceBufferReadyAt = 0;
let renderedSourceFrame = false;
let pacingTimer = 0;
let scheduledFrameIndex = 0;
let statsTimer = 0;
let closed = true;
let failed = false;
let networkPaused = false;
let placeholder = false;
let placeholderImage = null;
let placeholderImageUrl = "";
let width = 1280;
let height = 720;
let fps = 30;
let bitrateLimit = 2000000;
let maxFrameBytes;
let oversizedFrames = 0;
// Null while synchronized; otherwise the earliest media timestamp for a recovery IDR.
let retryKeyframeAtUs = null;
const rateControl = new VideoRateControl();
let keyframeInterval = 30;
let framePeriodUs = 33333;
let audioSampleRate = 48000;
let audioClockMs = 0;
let audioClockUpdatedAt = 0;
let audioClockReady = false;
let lastFrameIndex = -1;
let lastTimestampUs = -1;
let lastKeyframeTimestampUs = -2000000;
let submitted = 0;
let encoded = 0;
let sourceFrames = 0;
let sourceBufferDrops = 0;
let queueDrops = 0;
let repeatedFrames = 0;
let encodedBytes = 0;
let outputPath = "placeholder";
let lastStatsAt = 0;
let lastSubmitted = 0;
let lastEncoded = 0;
let lastSourceFrames = 0;
let lastEncodedBytes = 0;
let avcHeader = null;
let forceNextKeyframe = false;
let commandQueue = Promise.resolve();

function errorText(error) {
  return error && error.message ? error.message : String(error);
}

async function fail(error) {
  if (failed) return;
  failed = true;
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
  postMessage({ type: "packet", packet: packet.buffer }, [packet.buffer]);
}

function frameWidth(frame) {
  return frame.displayWidth || frame.codedWidth || frame.width || width;
}

function frameHeight(frame) {
  return frame.displayHeight || frame.codedHeight || frame.height || height;
}

function drawFrame(frame) {
  const sourceWidth = frameWidth(frame);
  const sourceHeight = frameHeight(frame);
  const scale = Math.min(width / sourceWidth, height / sourceHeight);
  const drawWidth = Math.max(1, Math.round(sourceWidth * scale));
  const drawHeight = Math.max(1, Math.round(sourceHeight * scale));
  const x = Math.floor((width - drawWidth) / 2);
  const y = Math.floor((height - drawHeight) / 2);
  if (drawWidth !== width || drawHeight !== height) {
    ctx.fillStyle = "#000";
    ctx.fillRect(0, 0, width, height);
  }
  ctx.drawImage(frame, x, y, drawWidth, drawHeight);
}

function drawPlaceholder() {
  if (placeholderImage) drawFrame(placeholderImage);
  else {
    ctx.fillStyle = "#000";
    ctx.fillRect(0, 0, width, height);
  }
}

async function loadPlaceholderImage(url) {
  if (!url) throw new Error("Video placeholder image URL is missing.");
  if (!("createImageBitmap" in self)) throw new Error("createImageBitmap is not available in worker.");
  const response = await fetch(url, { cache: "force-cache" });
  if (!response.ok) throw new Error(`Video placeholder image failed to load: ${response.status}`);
  const image = await createImageBitmap(await response.blob());
  if (closed || url !== placeholderImageUrl) {
    image.close();
    return;
  }
  if (placeholderImage) placeholderImage.close();
  placeholderImage = image;
}

function mediaTimeMs() {
  if (!audioClockReady) return 0;
  const elapsed = Math.max(0, performance.now() - audioClockUpdatedAt);
  return audioClockMs + Math.min(elapsed, AUDIO_CLOCK_GRACE_MS);
}

function audioClockIsFresh() {
  return audioClockReady && performance.now() - audioClockUpdatedAt < AUDIO_CLOCK_GRACE_MS;
}

function syncAudioClock(timestampSamples) {
  const samples = Number(timestampSamples);
  if (!Number.isSafeInteger(samples) || samples < 0) return;
  const nextClockMs = (samples * 1000) / audioSampleRate;
  if (audioClockReady && nextClockMs <= audioClockMs) return;
  const now = performance.now();
  if (audioClockReady && now - audioClockUpdatedAt >= AUDIO_CLOCK_KEYFRAME_GAP_MS) {
    forceNextKeyframe = true;
  }
  audioClockMs = nextClockMs;
  audioClockUpdatedAt = now;
  audioClockReady = true;
  startCurrentOutput();
}

function frameTimestampUs(frameIndex) {
  return Math.round((frameIndex * 1000000) / fps);
}

function createOutputFrame(source, showPlaceholder, timestamp, duration) {
  if (source) {
    drawFrame(source);
    outputPath = "normalized";
  } else if (showPlaceholder) {
    if (outputPath !== "placeholder") drawPlaceholder();
    outputPath = "placeholder";
  } else {
    outputPath = "normalized";
  }
  return new VideoFrame(canvas, { timestamp, duration });
}

function submitFrame(source, showPlaceholder, timestamp, duration, repeated = false) {
  if (closed || networkPaused || !encoder || encoder.state !== "configured") return false;
  if (encoder.encodeQueueSize >= MAX_ENCODER_QUEUE) {
    queueDrops++;
    return false;
  }

  const frame = createOutputFrame(source, showPlaceholder, timestamp, duration);
  try {
    const keyFrame =
      retryKeyframeAtUs !== null ||
      forceNextKeyframe ||
      timestamp - lastKeyframeTimestampUs >= keyframeInterval * framePeriodUs;
    encoder.encode(frame, { keyFrame, avc: { quantizer: rateControl.submit(timestamp) } });
    forceNextKeyframe = false;
    if (keyFrame) lastKeyframeTimestampUs = timestamp;
    if (retryKeyframeAtUs !== null) retryKeyframeAtUs = timestamp + KEYFRAME_RETRY_US;
    if (repeated) repeatedFrames++;
    submitted++;
    return true;
  } finally {
    frame.close();
  }
}

function clearPacingTimer() {
  clearTimeout(pacingTimer);
  pacingTimer = 0;
}

function scheduleNextFrame() {
  if (closed || networkPaused || pacingTimer || !audioClockReady) return;
  const elapsedMs = mediaTimeMs();
  const elapsedFrame = Math.ceil((elapsedMs * fps) / 1000);
  scheduledFrameIndex = Math.max(elapsedFrame, lastFrameIndex + 1);
  const delay = Math.max(0, (scheduledFrameIndex * 1000) / fps - elapsedMs);
  pacingTimer = setTimeout(runPacing, delay);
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
  let frameIndex = Math.max(scheduledFrameIndex, Math.floor((elapsedMs * fps) / 1000), lastFrameIndex + 1);
  let timestamp = frameTimestampUs(frameIndex);
  while (timestamp <= lastTimestampUs) {
    frameIndex++;
    timestamp = frameTimestampUs(frameIndex);
  }
  const duration = frameTimestampUs(frameIndex + 1) - timestamp;
  lastFrameIndex = frameIndex;
  lastTimestampUs = timestamp;
  if (retryKeyframeAtUs !== null && timestamp < retryKeyframeAtUs) {
    scheduleNextFrame();
    return;
  }
  const sourceReady =
    !placeholder &&
    (renderedSourceFrame ||
      sourceBuffer.length >= SOURCE_BUFFER_FRAMES ||
      mediaTimeMs() >= sourceBufferReadyAt);
  // A paused file or image may have no next frame. Consume this one only after submission.
  const source = sourceReady ? sourceBuffer[0] : null;
  const showPlaceholder = placeholder || (!renderedSourceFrame && !source);
  const repeated = !showPlaceholder && !source;
  try {
    if (submitFrame(source, showPlaceholder, timestamp, duration, repeated) && source) {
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
  scheduleNextFrame();
}

function clearSourceBuffer() {
  for (const frame of sourceBuffer) frame.close();
  sourceBuffer = [];
}

function enterPlaceholder(start = true) {
  clearSourceBuffer();
  renderedSourceFrame = false;
  placeholder = true;
  forceNextKeyframe = true;
  if (start) startCurrentOutput();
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
  sourceGeneration++;
  const reader = sourceReader;
  sourceReader = null;
  if (reader) {
    try {
      await reader.cancel();
    } catch (_) {}
    try {
      reader.releaseLock();
    } catch (_) {}
  }
}

async function readSource(reader, generation) {
  try {
    while (!closed && generation === sourceGeneration) {
      const { done, value } = await reader.read();
      if (generation !== sourceGeneration) {
        if (value) value.close();
        return;
      }
      if (done || !value) break;
      onSourceFrame(value);
    }
    if (!closed && generation === sourceGeneration) enterPlaceholder();
  } catch (error) {
    if (!closed && generation === sourceGeneration) await fail(error);
  } finally {
    if (generation === sourceGeneration && sourceReader === reader) {
      try {
        reader.releaseLock();
      } catch (_) {}
      sourceReader = null;
    }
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

async function setSource(frames) {
  await stopSource();
  if (!placeholder) enterPlaceholder();

  sourceReader = (frames instanceof MessagePort ? fileFrames(frames) : frames).getReader();
  const generation = ++sourceGeneration;
  void readSource(sourceReader, generation);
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
  const submittedDelta = submitted - lastSubmitted;
  const encodedDelta = encoded - lastEncoded;
  const sourceDelta = sourceFrames - lastSourceFrames;
  const byteDelta = encodedBytes - lastEncodedBytes;
  const actualBitrate = (byteDelta * 8) / elapsed;
  lastStatsAt = now;
  lastSubmitted = submitted;
  lastEncoded = encoded;
  lastSourceFrames = sourceFrames;
  lastEncodedBytes = encodedBytes;
  if (!closed && !networkPaused && !placeholder && encodedDelta > 0) {
    rateControl.update(actualBitrate, elapsed, now, encodedDelta >= fps * elapsed * 0.9);
  }
  postMessage({
    type: "stats",
    stats: {
      queueDrops,
      oversizedFrames,
      maxFrameBytes,
      sourceBufferDrops,
      repeatedFrames,
      submittedFps: submittedDelta / elapsed,
      fps: encodedDelta / elapsed,
      sourceFps: sourceDelta / elapsed,
      kbps: actualBitrate / 1000,
      queue: encoder ? encoder.encodeQueueSize : 0,
      path: outputPath,
      limitKbps: bitrateLimit / 1000,
      minQuantizer: rateControl.blockedMinimum(now),
      quantizerAdjustments: rateControl.adjustments,
      quantizer: rateControl.quantizer,
    },
  });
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

function resetRateControl(qp) {
  const now = performance.now();
  rateControl.reset(bitrateLimit, fps, now, qp);
  lastStatsAt = now;
  lastSubmitted = submitted;
  lastEncoded = encoded;
  lastSourceFrames = sourceFrames;
  lastEncodedBytes = encodedBytes;
}

function createEncoder(config) {
  const next = new VideoEncoder({
    output(chunk, metadata) {
      if (closed) return;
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
  await closeAll();
  failed = false;
  closed = false;
  networkPaused = false;
  placeholder = true;
  canvas = message.canvas;
  width = canvas.width;
  height = canvas.height;
  fps = message.fps;
  bitrateLimit = message.bitrate;
  maxFrameBytes = message.maxFrameBytes;
  oversizedFrames = 0;
  retryKeyframeAtUs = null;
  keyframeInterval = fps;
  framePeriodUs = Math.round(1000000 / Math.max(1, fps));
  audioSampleRate = Number(message.audioSampleRate);
  if (!Number.isFinite(audioSampleRate) || audioSampleRate <= 0) {
    throw new Error("Audio clock sample rate is invalid.");
  }
  audioClockMs = 0;
  audioClockUpdatedAt = 0;
  audioClockReady = false;
  lastFrameIndex = -1;
  lastTimestampUs = -1;
  sourceBuffer = [];
  sourceBufferReadyAt = 0;
  renderedSourceFrame = false;
  scheduledFrameIndex = 0;
  lastKeyframeTimestampUs = -keyframeInterval * framePeriodUs;
  submitted = 0;
  encoded = 0;
  sourceFrames = 0;
  sourceBufferDrops = 0;
  queueDrops = 0;
  repeatedFrames = 0;
  encodedBytes = 0;
  outputPath = "placeholder";
  resetRateControl(message.qp);
  avcHeader = null;
  forceNextKeyframe = true;
  placeholderImageUrl = message.placeholderUrl || "";

  if (!("VideoEncoder" in self) || !("VideoFrame" in self)) {
    throw new Error("Native H.264 WebCodecs video encoder is not available in worker.");
  }
  if (!("OffscreenCanvas" in self)) {
    throw new Error("Worker video pipeline is not available in this browser.");
  }

  const config = encoderConfig(width, height, fps, bitrateLimit);
  await assertEncoderSupport(config);
  ctx = canvas.getContext("2d", {
    alpha: false,
    desynchronized: true,
    colorSpace: "srgb",
  });
  if (!ctx) throw new Error("OffscreenCanvas 2D context is not available.");
  encoder = createEncoder(config);
  await loadPlaceholderImage(placeholderImageUrl);
  drawPlaceholder();
  syncAudioClock(message.audioClockSamples);
  statsTimer = setInterval(postStats, 1000);
  postMessage({ type: "ready" });
}

async function closeAll() {
  closed = true;
  networkPaused = false;
  clearPacingTimer();
  clearInterval(statsTimer);
  statsTimer = 0;
  await stopSource();
  clearSourceBuffer();
  if (placeholderImage) {
    placeholderImage.close();
    placeholderImage = null;
  }
  const currentEncoder = encoder;
  encoder = null;
  if (currentEncoder) {
    try {
      await currentEncoder.flush();
    } catch (_) {}
    try {
      currentEncoder.close();
    } catch (_) {}
  }
  canvas = null;
  ctx = null;
}

async function handleMessage(message) {
  if (message.type === "init") {
    await init(message);
  } else if (message.type === "source" && !closed) {
    await setSource(message.frames);
  } else if (message.type === "placeholder" && !closed) {
    await usePlaceholder();
  } else if (message.type === "transport-pause" && !closed) {
    networkPaused = true;
    clearPacingTimer();
  } else if (message.type === "transport-resume" && !closed) {
    networkPaused = false;
    forceNextKeyframe = true;
    startCurrentOutput();
  } else if (message.type === "audio-clock" && !closed) {
    syncAudioClock(message.timestampSamples);
  } else if (message.type === "close") {
    await closeAll();
    postMessage({ type: "closed" });
  }
}

self.onmessage = (event) => enqueue(() => handleMessage(event.data || {}));
