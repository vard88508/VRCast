class SourceProcessor extends AudioWorkletProcessor {
  constructor() {
    super();
    this.gain = 1;
    this.mute = true; // Stay silent until the first mixer settings arrive.
    this.forceMono = false;
    this.leftPeak = this.rightPeak = 0;
    this.levelFrames = 0;
    this.levelInterval = Math.round(sampleRate / 15);
    this.port.onmessage = event => {
      if (event.data && event.data.type === "settings") {
        const gain = Number(event.data.gain);
        this.gain = Number.isFinite(gain) ? Math.min(4, Math.max(0, gain)) : 1;
        this.mute = Boolean(event.data.mute);
        this.forceMono = Boolean(event.data.forceMono);
      }
    };
  }

  process(inputs, outputs) {
    const input = inputs[0];
    const output = outputs[0];
    const leftOut = output && output[0] ? output[0] : null;
    const rightOut = output && output[1] ? output[1] : leftOut;
    if (!leftOut) return true;

    let leftIn = input?.[0];
    if (!leftIn || this.mute) {
      leftOut.fill(0);
      if (rightOut !== leftOut) rightOut.fill(0);
      this.reportLevel(leftOut.length, 0, 0);
      return true;
    }

    let rightIn = input[1] || leftIn;
    if (input.length === 6 || input.length === 8) {
      this.downmixSurround(input, leftOut, rightOut);
      leftIn = leftOut;
      rightIn = rightOut;
    }
    let leftPeak = 0, rightPeak = 0;
    for (let i = 0; i < leftOut.length; i++) {
      let left;
      let right;
      if (this.forceMono) {
        left = (leftIn[i] + rightIn[i]) * 0.5 * this.gain;
        right = left;
      } else {
        left = leftIn[i] * this.gain;
        right = rightIn[i] * this.gain;
      }
      if (left > 1) left = 1;
      else if (left < -1) left = -1;
      if (right > 1) right = 1;
      else if (right < -1) right = -1;
      leftOut[i] = left;
      if (rightOut !== leftOut) rightOut[i] = right;
      const absLeft = left < 0 ? -left : left;
      const absRight = right < 0 ? -right : right;
      if (absLeft > leftPeak) leftPeak = absLeft;
      if (absRight > rightPeak) rightPeak = absRight;
    }
    this.reportLevel(leftOut.length, leftPeak, rightPeak);
    return true;
  }

  // FL, FR, center, LFE, surround pair, optional second pair. Normalize for coincident peaks.
  downmixSurround(input, left, right) {
    const center = Math.SQRT1_2, lfe = 0.25;
    const pairs = input.length === 8 ? 2 : 1;
    const surround = pairs === 2 ? 0.5 : Math.SQRT1_2;
    const scale = 1 / (1 + center + lfe + pairs * surround);
    for (let i = 0; i < left.length; i++) {
      const shared = input[2][i] * center + input[3][i] * lfe;
      const surroundL = input[4][i] + (pairs === 2 ? input[6][i] : 0);
      const surroundR = input[5][i] + (pairs === 2 ? input[7][i] : 0);
      left[i] = (input[0][i] + shared + surroundL * surround) * scale;
      right[i] = (input[1][i] + shared + surroundR * surround) * scale;
    }
  }

  reportLevel(frames, left, right) {
    this.leftPeak = Math.max(this.leftPeak, left);
    this.rightPeak = Math.max(this.rightPeak, right);
    this.levelFrames += frames;
    if (this.levelFrames < this.levelInterval) return;
    this.port.postMessage({ left: this.leftPeak, right: this.rightPeak });
    this.levelFrames = 0;
    this.leftPeak = this.rightPeak = 0;
  }
}

class CaptureProcessor extends AudioWorkletProcessor {
  constructor(options) {
    super();
    const config = options.processorOptions || {};
    this.frames = config.frames || 1024;
    this.channels = config.channels || 2;
    // Transfer a bounded pool to the encoder. A stalled worker must never
    // leave seconds of PCM waiting in a MessagePort.
    const block = () => new Float32Array(this.frames * this.channels);
    this.pcm = block();
    this.free = Array.from({ length: config.maxPending }, block);
    this.dropped = 0;
    this.port.onmessage = ({ data }) => {
      if (data === null) this.port.postMessage(null); // Mark the end of stale blocks after a stall.
      else this.free.push(data);
    };
    this.offset = 0;
    this.timestamp = 0;
  }

  process(inputs, outputs) {
    const output = outputs[0];
    const monitorOut = output && output[0] ? output[0] : null;
    const input = inputs[0];
    const leftIn = input && input[0] ? input[0] : null;
    const rightIn = input && input[1] ? input[1] : leftIn;
    const frameCount = leftIn ? leftIn.length : monitorOut ? monitorOut.length : 128;

    let sourceOffset = 0;
    while (sourceOffset < frameCount) {
      if (this.offset === 0) this.timestamp = currentFrame + sourceOffset;
      const take = Math.min(this.frames - this.offset, frameCount - sourceOffset);
      for (let i = 0; i < take; i++) {
        const destination = (this.offset + i) * this.channels;
        const source = sourceOffset + i;
        let left = leftIn ? leftIn[source] : 0;
        let right = rightIn ? rightIn[source] : left;
        if (left > 1) left = 1;
        else if (left < -1) left = -1;
        if (right > 1) right = 1;
        else if (right < -1) right = -1;
        this.pcm[destination] = left;
        this.pcm[destination + 1] = right;
        if (monitorOut) monitorOut[source] = (left + right) * 0.5;
      }
      this.offset += take;
      sourceOffset += take;

      if (this.offset === this.frames) {
        const pcm = this.pcm;
        if (this.free.length) {
          this.pcm = this.free.pop();
          this.port.postMessage({ pcm, timestamp: this.timestamp, dropped: this.dropped }, [pcm.buffer]);
        } else {
          this.dropped++;
        }
        this.offset = 0;
      }
    }
    return true;
  }
}

registerProcessor("source-processor", SourceProcessor);
registerProcessor("capture-processor", CaptureProcessor);
