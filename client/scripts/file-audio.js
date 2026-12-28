import { AudioSampleSink, BlobSource, Input, MATROSKA, MP4, QTFF, WEBM } from "./vendor/mediabunny.js";
import { reportError } from "./dom.js";

const decoders = {
  dts: () => import("./vendor/mediabunny-dts.js").then(m => m.registerDtsDecoder()),
  truehd: () => import("./vendor/mediabunny-truehd.js").then(m => m.registerTrueHdDecoder()),
};
const registrations = new Map();

async function prepare({ track, codec }, tr) {
  if (await track.canDecode()) return;
  if (Object.hasOwn(decoders, codec)) {
    if (!registrations.has(codec)) {
      registrations.set(codec, decoders[codec]().catch(error => {
        registrations.delete(codec);
        throw error;
      }));
    }
    await registrations.get(codec);
    if (await track.canDecode()) return;
  }
  throw new Error(tr("noPlayableAudio"));
}

export async function openFileAudio(file, media, nativeAudio, preferred, tr) {
  const input = new Input({ formats: [MP4, QTFF, WEBM, MATROSKA], source: new BlobSource(file) });
  let retained = false;
  try {
    const tracks = await input.getAudioTracks();
    if (!tracks.length || (tracks.length === 1 && nativeAudio)) return;
    const choices = await Promise.all(tracks.map(async track => {
      const [codec, language, name, channels, disposition] = await Promise.all([
        track.getCodec(), track.getLanguageCode(), track.getName(), track.getNumberOfChannels(), track.getDisposition(),
      ]);
      return { track, codec, language, name, channels, primary: disposition.default };
    }));
    const first = choices[preferred] ?? choices.find(t => t.primary) ?? choices[0];
    // Prefer a supported native codec before fetching another optional decoder.
    const order = [first], optional = [];
    for (const choice of choices) {
      if (choice === first) continue;
      if (Object.hasOwn(decoders, choice.codec)) optional.push(choice);
      else order.push(choice);
    }
    order.push(...optional);
    let failure;
    for (const choice of order) {
      try {
        await prepare(choice, tr);
      } catch (error) {
        failure ??= error;
        continue;
      }
      const player = createPlayer(media, input, choices, choices.indexOf(choice), tr);
      retained = true;
      return player;
    }
    throw failure;
  } finally {
    if (!retained) input.dispose();
  }
}

// TrueHD can produce 1200 packets/s. Batch them before scheduling on the audio clock.
async function* blocks(track, start, context) {
  const sink = new AudioSampleSink(track);
  let buffer, offset = 0, time;
  for await (const sample of sink.samples(start)) {
    try {
      const rate = sample.sampleRate;
      if (buffer && (rate !== buffer.sampleRate || sample.numberOfChannels !== buffer.numberOfChannels ||
          Math.abs(sample.timestamp - time - offset / rate) > 0.02)) {
        yield { buffer, time, length: offset / buffer.sampleRate };
        buffer = null;
      }
      let pos = Math.max(0, Math.round((start - sample.timestamp) * rate));
      while (pos < sample.numberOfFrames) {
        if (!buffer) {
          time = sample.timestamp + pos / rate;
          offset = 0;
          buffer = context.createBuffer(sample.numberOfChannels, Math.ceil(rate / 12), rate);
        }
        const count = Math.min(buffer.length - offset, sample.numberOfFrames - pos);
        const options = { format: "f32-planar", planeIndex: 0, frameOffset: pos, frameCount: count };
        for (let c = 0; c < buffer.numberOfChannels; c++) {
          options.planeIndex = c;
          sample.copyTo(buffer.getChannelData(c).subarray(offset), options);
        }
        offset += count;
        pos += count;
        if (offset === buffer.length) {
          yield { buffer, time, length: buffer.duration };
          buffer = null;
        }
      }
    } finally {
      sample.close();
    }
  }
  if (buffer) yield { buffer, time, length: offset / buffer.sampleRate };
}

function createPlayer(media, input, choices, selected, tr) {
  const events = new AbortController();
  const nodes = new Set();
  let output, current, muted = false;

  function stop() {
    current?.iterator.return().catch(() => {});
    current = null;
    for (const node of nodes) {
      node.onended = null;
      node.stop();
      node.disconnect();
    }
    nodes.clear();
  }

  function follow() {
    if (!output || muted || media.paused || media.seeking || media.readyState < media.HAVE_FUTURE_DATA) return;
    const context = output.context;
    if (current && Math.abs(context.currentTime - current.origin - media.currentTime) > 0.08) stop();
    if (!current) {
      current = {
        iterator: blocks(choices[selected].track, media.currentTime, context),
        origin: context.currentTime - media.currentTime,
      };
    }
    void fill(current);
  }

  async function fill(run) {
    if (run.busy || run.done) return;
    run.busy = true;
    try {
      const context = output.context;
      while (current === run && nodes.size < 4) {
        const { value, done } = await run.iterator.next();
        if (current !== run) return;
        if (done) { run.done = true; return; }
        const { buffer, time, length } = value;
        const when = run.origin + time;
        const skipped = Math.max(0, context.currentTime - when);
        if (skipped >= length) continue;
        const node = context.createBufferSource();
        node.buffer = buffer;
        node.connect(output);
        nodes.add(node);
        node.onended = () => {
          nodes.delete(node);
          node.disconnect();
          if (current === run) follow();
        };
        node.start(when + skipped, skipped, length - skipped);
      }
    } catch (error) {
      if (current === run) {
        run.done = true;
        reportError(error);
      }
    } finally {
      run.busy = false;
    }
  }

  for (const type of ["pause", "seeking", "waiting", "ended"])
    media.addEventListener(type, stop, { signal: events.signal });
  for (const type of ["playing", "seeked", "timeupdate"])
    media.addEventListener(type, follow, { signal: events.signal });
  return {
    choices,
    get selected() { return selected; },
    connect(context) {
      output = context.createGain();
      return output;
    },
    async select(index) {
      if (index === selected) return;
      await prepare(choices[index], tr);
      if (events.signal.aborted) return;
      stop();
      selected = index;
      follow();
    },
    setMuted(value) {
      if (value === muted) return;
      muted = value;
      if (muted) stop();
      else follow();
    },
    close() {
      events.abort();
      stop();
      input.dispose();
    },
  };
}
