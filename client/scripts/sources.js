import { reportError } from "./dom.js";

// Picker order, mixer labels and capture rules use the same source IDs.
const file = { icon: "media", label: "mediaFile", hint: "fileHint" };
export const sources = {
  mic: { icon: "mic", label: "sourceMicInputDevice", hint: "micHint" },
  screen: { icon: "window", label: "tabAudio", hint: "firstSourceTabAudioHint" },
  webcam: { icon: "webcam", label: "webcam", hint: "cameraHint" },
  video: { icon: "window", label: "shareScreen", hint: "videoHint" },
  audioFile: file,
  videoFile: file,
};
export const choices = { audio: ["mic", "screen", "audioFile"], video: ["webcam", "video", "videoFile"] };
export const isVideo = (kind) => choices.video.includes(kind);
export const isFile = (kind) => sources[kind] === file;
export const isDevice = (kind) => kind === "mic" || kind === "webcam";
export const sourceSlot = (kind) => (isVideo(kind) ? "video" : kind);

export function videoCaptureConstraints({ width, height, fps }) {
  return { width: { ideal: width }, height: { ideal: height }, frameRate: { ideal: fps, max: fps } };
}

// Tab audio and screen video compete for the same display capture; webcams do not.
export function displacedCapture(kind, inputs) {
  if (kind === "video") return inputs?.screen;
  if (kind === "screen" && inputs?.video?.kind === "video") return inputs.video;
}

export function audioLimitReached(kind, inputs) {
  if (!inputs) return false;
  const previous = inputs[sourceSlot(kind)];
  const displaced = displacedCapture(kind, inputs);
  return Object.values(inputs).filter((s) => s !== previous && s !== displaced && s.hasAudio).length >= 3;
}

export function sourceIssue(kind, inputs, systemCaptureSupported, replacing = false) {
  if ((kind === "screen" || kind === "video") && !systemCaptureSupported)
    return "firstSourceChromiumRequiredHint";
  if (!replacing && !isVideo(kind) && inputs?.[kind]) return "inUse";
  if (!isVideo(kind) && audioLimitReached(kind, inputs)) return "audioLimit";
  return "";
}

// Files enter the same audio mixer and video encoder as captured devices.
const files = new WeakMap();
export const fileSource = (stream) => files.get(stream);

export function fileType(file) {
  if (file.type.startsWith("image/")) return "image";
  if (file.type.startsWith("video/")) return "video";
  if (file.type.startsWith("audio/")) return "audio";
  if (/\.(png|jpe?g|jfif|webp|gif|avif|bmp|ico|svg)$/i.test(file.name)) return "image";
  if (/\.(mp4|m4v|webm|mov|mkv|ogv)$/i.test(file.name)) return "video";
  if (/\.(mp3|wav|flac|ogg|oga|m4a|aac|opus|aiff?)$/i.test(file.name)) return "audio";
  return null;
}

function fileCanvas(width, height, quality) {
  const scale = Math.min(1, quality.width / width, quality.height / height);
  const canvas = document.createElement("canvas");
  canvas.width = Math.max(1, Math.round(width * scale));
  canvas.height = Math.max(1, Math.round(height * scale));
  return canvas.getContext("2d", { alpha: false });
}

// Canvas draws an <img> GIF as a still. Decode composited frames directly onto the capture canvas.
async function openGifSource(file, quality) {
  if (!globalThis.ImageDecoder || !await ImageDecoder.isTypeSupported("image/gif"))
    throw new Error("This browser cannot play GIF animations. Use an MP4 or WebM file instead.");
  const data = await file.arrayBuffer();
  const decoder = new ImageDecoder({ type: "image/gif", data, transfer: [data], preferAnimation: true });
  let ctx, stream, timer, duration, deadline;
  let index = 0, closed = false;
  function finish() {
    if (closed) return;
    closed = true;
    clearTimeout(timer);
    decoder.close();
  }
  function close() {
    finish();
    stream?.getTracks().forEach(track => track.stop());
  }
  async function paint() {
    const { image } = await decoder.decode({ frameIndex: index });
    try {
      if (closed) return;
      if (!ctx) {
        ctx = fileCanvas(image.displayWidth, image.displayHeight, quality);
        ctx.globalCompositeOperation = "copy";
      }
      ctx.drawImage(image, 0, 0, ctx.canvas.width, ctx.canvas.height);
      duration = image.duration > 0 ? image.duration / 1000 : 100;
    } finally {
      image.close();
    }
  }
  try {
    await decoder.tracks.ready;
    const { frameCount, repetitionCount } = decoder.tracks.selectedTrack;
    let repeats = repetitionCount;
    await paint();
    stream = ctx.canvas.captureStream(quality.fps);
    function schedule() {
      if (closed) return;
      if (++index === frameCount) {
        if (frameCount === 1 || repeats-- <= 0) return finish();
        index = 0;
      }
      const now = performance.now();
      // Compensate for decoding time, but never replay a backlog after a suspended tab.
      if (now - deadline >= duration) deadline = now;
      deadline += duration;
      timer = setTimeout(async () => {
        try {
          await paint();
          schedule();
        } catch (error) {
          if (!closed) {
            finish();
            reportError(error);
          }
        }
      }, Math.max(0, deadline - now));
    }
    function redraw() {
      ctx.drawImage(ctx.canvas, 0, 0);
      if (deadline === undefined) {
        deadline = performance.now();
        schedule();
      }
    }
    files.set(stream, { file, hasAudio: false, redraw, close });
    return stream;
  } catch (error) {
    close();
    throw error;
  }
}

async function openImageSource(file, quality) {
  if (file.type === "image/gif" || /\.gif$/i.test(file.name)) return openGifSource(file, quality);
  const image = new Image();
  const url = URL.createObjectURL(file);
  try {
    image.src = url;
    await image.decode();
    const ctx = fileCanvas(image.naturalWidth, image.naturalHeight, quality);
    const { canvas } = ctx;
    ctx.drawImage(image, 0, 0, canvas.width, canvas.height);
    const stream = canvas.captureStream();
    // Repaint on attachment (including unhide); the encoder repeats the last frame.
    files.set(stream, { file, hasAudio: false, redraw: () => ctx.drawImage(canvas, 0, 0) });
    return stream;
  } finally {
    URL.revokeObjectURL(url);
  }
}

function hasPlayableAudio(media) {
  // A capture track may not exist yet, even when the element has already decoded audio.
  if (!media.videoWidth || media.audioTracks?.length || media.mozHasAudio || media.webkitAudioDecodedByteCount > 0)
    return true;
  const probe = (media.captureStream || media.mozCaptureStream)?.call(media);
  // If the browser exposes no track list, let Web Audio handle the element.
  if (!probe) return !media.audioTracks && media.mozHasAudio == null;
  const hasAudio = probe.getAudioTracks().length > 0;
  probe.getTracks().forEach(track => track.stop());
  return hasAudio;
}

export async function openFileSource(kind, { file, position = 0, playing = false, loop = false, audioTrack }, quality, tr) {
  const type = file && fileType(file);
  if (!type) throw new Error("Choose a supported media file.");
  if (type === "image") {
    if (kind !== "videoFile") throw new Error("Images require video mode.");
    return openImageSource(file, quality);
  }
  const video = kind === "videoFile";
  const media = document.createElement("video");
  media.playsInline = media.muted = true;
  media.loop = loop;
  const url = URL.createObjectURL(file);
  const stream = new MediaStream();
  let audio;
  const close = () => {
    audio?.close();
    media.onerror = null;
    media.pause();
    media.removeAttribute("src");
    media.load();
    URL.revokeObjectURL(url);
    files.delete(stream);
  };
  try {
    await new Promise((resolve, reject) => {
      const finish = (error) => {
        clearTimeout(timer);
        media.onloadeddata = media.onerror = null;
        if (error) reject(error);
        else resolve();
      };
      const timer = setTimeout(() => finish(new Error("Media load timed out.")), 15000);
      media.onerror = () => finish(new Error(video ? media.error?.message || tr("fileError") : tr("noPlayableAudio")));
      media.onloadeddata = () => finish();
      media.preload = "auto";
      media.src = url;
    });
    if (video && !media.videoWidth) throw new Error("The file has no video track.");
    const nativeAudio = hasPlayableAudio(media);
    if (video && /\.(mkv|webm|mp4|mov|m4v)$/i.test(file.name)) {
      try {
        const { openFileAudio } = await import("./file-audio.js");
        audio = await openFileAudio(file, media, nativeAudio, audioTrack, tr);
      } catch (error) {
        if (!nativeAudio) reportError(error);
      }
    }
    const hasAudio = nativeAudio || Boolean(audio);
    if (!video && !hasAudio) throw new Error(tr("noPlayableAudio"));
    if (position) media.currentTime = position;
    files.set(stream, { media, file, audio, hasAudio, playing, close });
    return stream;
  } catch (error) {
    close();
    throw error;
  }
}
