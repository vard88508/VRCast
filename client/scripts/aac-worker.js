const MEDIA_FRAME_HEADER_BYTES = 5;
let publisher = null;

let sampleRate = 48000;
let channels = 2;
let bitrate = 320000;
let expectedAacConfigHex = "1190";
let nativeEncoder = null;
let nativeS16Scratch = null;
let nativeCaptureTimes = null;
let nativeBlockCount = 0;
let nativeBlockFrames = 0;

let module = null;
let ctx = 0;
let frameSize = 0;
let inputBytesPerFrame = 0;
let initEncoderFn = null;
let getEncoderFrameSizeFn = null;
let getEncoderExtradataFn = null;
let getEncoderExtradataSizeFn = null;
let getEncodeInputPtrFn = null;
let sendFrameFn = null;
let receivePacketFn = null;
let getEncodedDataFn = null;
let getEncodedPtsFn = null;

function errorText(error) {
  if (!error) return "unknown error";
  return error.message || String(error);
}

function kbps(value) {
  return `${Math.round(value / 1000)} kbps`;
}

function bytesToHex(bytes) {
  let out = "";
  for (let i = 0; i < bytes.length; i++) out += bytes[i].toString(16).padStart(2, "0");
  return out;
}

function nativeAacConfigs() {
  const base = { codec: "mp4a.40.2", sampleRate, numberOfChannels: channels, bitrate };
  return [
    [`raw AAC + CBR ${kbps(bitrate)}`, { ...base, bitrateMode: "constant", aac: { format: "aac" } }],
    [`raw AAC ${kbps(bitrate)}`, { ...base, aac: { format: "aac" } }],
    [`default AAC + CBR ${kbps(bitrate)}`, { ...base, bitrateMode: "constant" }],
    [`default AAC ${kbps(bitrate)}`, base],
  ];
}

function copyEncodedChunk(chunk) {
  const packet = new Uint8Array(chunk.byteLength);
  chunk.copyTo(packet);
  return packet;
}

function createMediaPacket(size, rtpTimestamp) {
  const packet = new Uint8Array(size + MEDIA_FRAME_HEADER_BYTES);
  packet[0] = 0x00;
  packet[1] = rtpTimestamp >>> 24;
  packet[2] = rtpTimestamp >>> 16;
  packet[3] = rtpTimestamp >>> 8;
  packet[4] = rtpTimestamp;
  return packet;
}

function validatePacket(packet, configHex, offset = 0) {
  if (!packet || packet.byteLength - offset < 4) {
    throw new Error("Native AAC encoder produced no packet.");
  }
  if (packet[offset] === 0xff && (packet[offset + 1] & 0xf6) === 0xf0) {
    throw new Error("Native AAC encoder produced ADTS instead of raw AAC access units.");
  }
  if (configHex && !configHex.startsWith(expectedAacConfigHex)) {
    throw new Error(`Native AAC config ${configHex} does not match RTSP SDP ${expectedAacConfigHex}.`);
  }
}

async function probeNativeAacEncoder(config) {
  let firstPacket = null;
  let configHex = "";
  let encoderError = null;
  let finishProbe, timer;
  const probeDone = new Promise((resolve) => {
    finishProbe = resolve;
  });
  const encoder = new AudioEncoder({
    output(chunk, metadata) {
      if (!firstPacket) firstPacket = copyEncodedChunk(chunk);
      const description = metadata && metadata.decoderConfig && metadata.decoderConfig.description;
      if (description && !configHex) configHex = bytesToHex(new Uint8Array(description));
      finishProbe();
    },
    error(error) {
      encoderError = error;
      finishProbe();
    },
  });

  try {
    encoder.configure(config);
    const silence = new Int16Array(1024 * channels);
    for (let i = 0; i < 20 && !firstPacket && !encoderError; i++) {
      const audioData = new AudioData({
        format: "s16",
        sampleRate,
        numberOfFrames: 1024,
        numberOfChannels: channels,
        timestamp: Math.round((i * 1024 * 1000000) / sampleRate),
        data: silence,
      });
      try {
        encoder.encode(audioData);
      } finally {
        audioData.close();
      }
    }
    timer = setTimeout(finishProbe, 1500);
    await probeDone;
  } finally {
    clearTimeout(timer);
    try {
      encoder.close();
    } catch (_) {}
  }

  if (encoderError) throw encoderError;
  validatePacket(firstPacket, configHex);
}

async function selectNativeAacConfig() {
  if (!("AudioEncoder" in globalThis)) throw new Error("AudioEncoder is missing in Worker.");
  if (!("AudioData" in globalThis)) throw new Error("AudioData is missing in Worker.");
  if (typeof AudioEncoder.isConfigSupported !== "function") {
    throw new Error("AudioEncoder.isConfigSupported is missing in Worker.");
  }

  const reasons = [];
  for (const [label, config] of nativeAacConfigs()) {
    try {
      const support = await AudioEncoder.isConfigSupported(config);
      if (!support.supported) {
        reasons.push(`${label}: supported=false`);
        continue;
      }
      const selected = support.config || config;
      await probeNativeAacEncoder(selected);
      return { config: selected, label };
    } catch (error) {
      reasons.push(`${label}: ${errorText(error)}`);
    }
  }

  throw new Error(`all AAC configs unsupported (${reasons.join("; ")})`);
}

function float32ToS16View(input) {
  const output = nativeS16Scratch;
  for (let i = 0; i < input.length; i++) {
    const sample = input[i];
    output[i] = sample <= -1 ? -32768 : sample >= 1 ? 32767 : sample < 0 ? sample * 32768 : sample * 32767;
  }
  return output;
}

async function initNative(framesPerChunk) {
  const { config, label } = await selectNativeAacConfig();
  nativeBlockFrames = framesPerChunk;
  nativeS16Scratch = new Int16Array(framesPerChunk * channels);
  // 32 capture blocks cover ~680 ms, longer than the 500 ms live packet budget.
  nativeCaptureTimes = new Float64Array(32);
  let configHex = "";
  const encoder = new AudioEncoder({
    output(chunk, metadata) {
      const description = metadata && metadata.decoderConfig && metadata.decoderConfig.description;
      if (description) configHex = bytesToHex(new Uint8Array(description));

      const sample = Math.round(chunk.timestamp * sampleRate / 1000000);
      const block = Math.floor(sample / nativeBlockFrames);
      if (block < 0 || block >= nativeBlockCount || nativeBlockCount - block > nativeCaptureTimes.length) return;
      const rtpTimestamp = (nativeCaptureTimes[block % nativeCaptureTimes.length] + sample % nativeBlockFrames) >>> 0;
      const packet = createMediaPacket(chunk.byteLength, rtpTimestamp);
      chunk.copyTo(packet.subarray(MEDIA_FRAME_HEADER_BYTES));
      try {
        validatePacket(packet, configHex, MEDIA_FRAME_HEADER_BYTES);
      } catch (error) {
        postError(error);
        return;
      }

      publisher.audio(packet, rtpTimestamp);
    },
    error: postError,
  });

  encoder.configure(config);
  nativeEncoder = encoder;
  return { name: "Native WebCodecs AAC", detail: label };
}

function encodeNative(pcm, timestampSamples) {
  if (pcm.length !== nativeS16Scratch.length) throw new Error("Unexpected native AAC input block size.");
  const audioData = new AudioData({
    format: "s16",
    sampleRate,
    numberOfFrames: nativeBlockFrames,
    numberOfChannels: channels,
    // Platform AAC encoders can ignore gaps. Give them a contiguous clock and
    // map their output back to the capture block, not to the time of delivery.
    timestamp: Math.round(nativeBlockCount * nativeBlockFrames * 1000000 / sampleRate),
    data: float32ToS16View(pcm),
  });
  try {
    nativeCaptureTimes[nativeBlockCount % nativeCaptureTimes.length] = timestampSamples;
    nativeBlockCount++;
    nativeEncoder.encode(audioData);
  } finally {
    audioData.close();
  }
}

async function loadWasmModule() {
  const { default: createModule } = await import("./vendor/mediabunny-aac.js");
  module = await createModule();
  initEncoderFn = module.cwrap("init_encoder", "number", ["number", "number", "number"]);
  getEncoderFrameSizeFn = module.cwrap("get_encoder_frame_size", "number", ["number"]);
  getEncoderExtradataFn = module.cwrap("get_encoder_extradata", "number", ["number"]);
  getEncoderExtradataSizeFn = module.cwrap("get_encoder_extradata_size", "number", ["number"]);
  getEncodeInputPtrFn = module.cwrap("get_encode_input_ptr", "number", ["number", "number"]);
  sendFrameFn = module.cwrap("send_frame", "number", ["number", "number"]);
  receivePacketFn = module.cwrap("receive_packet", "number", ["number"]);
  getEncodedDataFn = module.cwrap("get_encoded_data", "number", ["number"]);
  getEncodedPtsFn = module.cwrap("get_encoded_pts", "number", ["number"]);
}

function drainWasmPackets() {
  let size = 0;
  while ((size = receivePacketFn(ctx)) > 0) {
    const ptr = getEncodedDataFn(ctx);
    const pts = Number(getEncodedPtsFn(ctx));
    if (pts < 0) continue;

    const packet = createMediaPacket(size, pts >>> 0);
    packet.set(module.HEAPU8.subarray(ptr, ptr + size), MEDIA_FRAME_HEADER_BYTES);
    publisher.audio(packet, pts >>> 0);
  }
}

async function initWasm() {
  await loadWasmModule();
  ctx = initEncoderFn(channels, sampleRate, bitrate);
  if (ctx === 0) throw new Error("Failed to initialize AAC encoder.");

  frameSize = getEncoderFrameSizeFn(ctx);
  inputBytesPerFrame = frameSize * channels * Float32Array.BYTES_PER_ELEMENT;

  const extradataPtr = getEncoderExtradataFn(ctx);
  const extradataSize = getEncoderExtradataSizeFn(ctx);
  const extradata = module.HEAPU8.subarray(extradataPtr, extradataPtr + extradataSize);
  const configHex = bytesToHex(extradata);
  if (!configHex.startsWith(expectedAacConfigHex)) {
    throw new Error(`AAC config ${configHex} does not match RTSP SDP ${expectedAacConfigHex}.`);
  }

  return { name: "WASM AAC", detail: kbps(bitrate) };
}

function encodeWasm(pcm, timestampSamples) {
  const bytes = new Uint8Array(pcm.buffer, pcm.byteOffset, pcm.byteLength);
  if (bytes.byteLength % inputBytesPerFrame !== 0) {
    throw new Error("PCM buffer does not contain whole AAC frames.");
  }

  let timestamp = timestampSamples;
  for (let offset = 0; offset < bytes.byteLength; offset += inputBytesPerFrame) {
    const inputPtr = getEncodeInputPtrFn(ctx, inputBytesPerFrame);
    if (inputPtr === 0) throw new Error("Failed to allocate AAC input buffer.");

    module.HEAPU8.set(bytes.subarray(offset, offset + inputBytesPerFrame), inputPtr);
    const ret = sendFrameFn(ctx, BigInt(timestamp));
    if (ret < 0) throw new Error(`AAC encode failed with code ${ret}.`);

    timestamp += frameSize;
    drainWasmPackets();
  }
}

// Each encoder owns one worker. Terminating it releases the codec and WASM heap.
async function init(message) {
  sampleRate = message.sampleRate;
  channels = message.channels;
  bitrate = message.bitrate;
  expectedAacConfigHex = message.expectedAacConfigHex || expectedAacConfigHex;
  if (!message.url) {
    await selectNativeAacConfig();
    return self.postMessage({ type: "ready" });
  }
  const [info, { openPublisher }] = await Promise.all([
    message.native ? initNative(message.framesPerChunk) : initWasm(),
    import("./publisher.js"),
  ]);
  publisher = openPublisher(message, info, message.native ? encodeNative : encodeWasm, () => nativeEncoder?.encodeQueueSize ?? 0);
}

function postError(error) {
  publisher?.close();
  self.postMessage({ type: "error", message: errorText(error) });
}

self.onmessage = ({ data }) => {
  if (data.type === "init") {
    void init(data).catch(postError);
  } else if (data.type === "capture") {
    publisher.attachCapture(data.port);
  } else if (data.type === "video") {
    publisher.attachVideo(data.port);
  } else if (data.type === "close") {
    publisher?.close();
    self.postMessage({ type: "closed" });
  }
};
