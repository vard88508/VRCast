use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use tokio::time::Instant as TokioInstant;

use super::{AAC_SAMPLE_RATE, AAC_SAMPLES_PER_FRAME, H264_CLOCK_RATE, MEDIA_CLOCK_RATE};

const NTP_UNIX_EPOCH_OFFSET: u64 = 2_208_988_800;
const CLOCK_GAP: i64 = MEDIA_CLOCK_RATE as i64; // One second without samples.

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Track {
    Audio,
    Video,
}

impl Track {
    pub(crate) fn rate(self) -> u32 {
        match self {
            Self::Audio => AAC_SAMPLE_RATE,
            Self::Video => H264_CLOCK_RATE,
        }
    }

    pub(crate) fn timestamp_at(self, base: u32, sample: i64) -> u32 {
        let delta = sample
            .saturating_mul(self.rate() as i64)
            .div_euclid(MEDIA_CLOCK_RATE as i64);
        base.wrapping_add(delta as u32)
    }
}

// 720 kHz is a common multiple of the two wire rates. Multiplying modulo
// 2^32 puts them on the same clock, including after either counter wraps.
const COMMON_RATE: u32 = 720_000;
const TICKS_PER_SAMPLE: u64 = (COMMON_RATE / MEDIA_CLOCK_RATE) as u64;

#[derive(Default)]
struct SourceTrack {
    ticks: u64,
    shift: u32,
}

/// One clock per publisher. Cluster peers receive the same extended sample positions.
#[derive(Default)]
pub(crate) struct IngestClock {
    audio: SourceTrack,
    video: SourceTrack,
    anchor: Option<(Instant, u64)>,
    backlog: MediaBacklog,
}

impl IngestClock {
    pub(crate) fn for_delivery(
        &mut self,
        track: Track,
        timestamp: u32,
        now: Instant,
        keyframe: bool,
    ) -> Option<u64> {
        let sample = self.normalize(track, timestamp, now);
        self.backlog.allows(track, keyframe).then_some(sample)
    }

    pub(crate) fn normalize(&mut self, track: Track, timestamp: u32, now: Instant) -> u64 {
        let (current, other) = match track {
            Track::Audio => (&mut self.audio, &self.video),
            Track::Video => (&mut self.video, &self.audio),
        };
        let raw = timestamp.wrapping_mul(COMMON_RATE / track.rate());
        let Some((started, origin)) = self.anchor else {
            // Reserve room for the second track to arrive with an earlier timestamp.
            current.ticks = (1_u64 << 32) + raw as u64;
            self.anchor = Some((now, current.ticks));
            return current.ticks / TICKS_PER_SAMPLE;
        };

        let elapsed = samples(now.saturating_duration_since(started)) as u64;
        let expected = origin + elapsed * TICKS_PER_SAMPLE;
        let project = |shift: u32| {
            let delta = raw.wrapping_add(shift).wrapping_sub(expected as u32);
            expected.wrapping_add_signed(delta.cast_signed() as i64)
        };
        // Only a jump ahead of both clocks is suspect. The slower encoder
        // may legitimately deliver samples well behind the other track.
        let valid = |ticks: u64| {
            ticks / TICKS_PER_SAMPLE > current.ticks / TICKS_PER_SAMPLE
                && ticks <= expected + COMMON_RATE as u64
        };
        let min_step = match track {
            Track::Audio => AAC_SAMPLES_PER_FRAME as u64,
            Track::Video => 1,
        } * TICKS_PER_SAMPLE;
        let mut ticks = project(current.shift);
        if ticks == current.ticks {
            // A repeated timestamp is not a new epoch. Preserve the next real PTS.
            ticks += min_step;
        } else if !valid(ticks) {
            // A reset may affect one encoder or both. Reuse an already repaired
            // clock when possible; never move the healthy track or split a GOP.
            ticks = project(other.shift);
            if !valid(ticks) {
                ticks = expected.max(current.ticks + min_step);
            }
            current.shift = (ticks as u32).wrapping_sub(raw);
        }
        current.ticks = ticks;
        // A queued packet cannot move the upper bound backwards: the very
        // next packet may jump straight to live after a browser-side drop.
        let latest = ticks.max(other.ticks);
        if latest > expected {
            self.anchor = Some((now, latest));
        }
        self.backlog
            .observe(now, expected.saturating_sub(latest) / TICKS_PER_SAMPLE);
        ticks / TICKS_PER_SAMPLE
    }
}

/// Peers send extended sample positions. Measure only the extra delay on
/// this hop, without changing timestamps or comparing the servers' clocks.
#[derive(Default)]
pub(crate) struct RelayClock {
    anchor: Option<(Instant, u64)>,
    latest: u64,
    backlog: MediaBacklog,
}

impl RelayClock {
    pub(crate) fn allows(
        &mut self,
        track: Track,
        sample: u64,
        now: Instant,
        keyframe: bool,
    ) -> bool {
        self.latest = self.latest.max(sample);
        let (start, origin) = *self.anchor.get_or_insert((now, sample));
        let expected = origin.saturating_add(samples(now.saturating_duration_since(start)) as u64);
        if self.latest > expected {
            self.anchor = Some((now, self.latest));
        }
        self.backlog
            .observe(now, expected.saturating_sub(self.latest));
        self.backlog.allows(track, keyframe)
    }
}

// Measure excess network delay once per stream, using the leading track so
// a slow video encoder never stalls healthy audio. No frames are buffered.
#[derive(Default)]
struct MediaBacklog {
    baseline: u64,
    observation: Option<(Instant, u64)>,
    last_lag: u64,
    draining: bool,
    needs_keyframe: bool,
}

impl MediaBacklog {
    fn allows(&mut self, track: Track, keyframe: bool) -> bool {
        if track == Track::Video {
            self.needs_keyframe = self.draining || (self.needs_keyframe && !keyframe);
            return !self.needs_keyframe;
        }
        !self.draining
    }

    fn observe(&mut self, now: Instant, lag: u64) {
        const SECOND: u64 = MEDIA_CLOCK_RATE as u64;
        const WINDOW_MS: u64 = 250;
        const WINDOW_SAMPLES: u64 = SECOND * WINDOW_MS / 1000;
        // Only a jump between adjacent packets indicates a source-side skip.
        // A queue can also drain by a second over the whole observation window.
        let jumped = self.last_lag.saturating_sub(lag) >= SECOND;
        self.last_lag = lag;
        let Some((at, previous)) = self.observation else {
            // The first IDR can precede the start of continuous delivery.
            self.baseline = lag;
            self.observation = Some((now, lag));
            return;
        };
        self.baseline = self.baseline.min(lag);
        let excess = lag - self.baseline;
        let recovered = previous.saturating_sub(lag);
        let elapsed = now.saturating_duration_since(at);
        if excess <= WINDOW_SAMPLES || (excess <= SECOND && jumped) {
            // Near live, or the browser itself skipped to a fresh frame.
            self.draining = false;
        } else if !self.draining && excess > SECOND && recovered > WINDOW_SAMPLES {
            // A pause alone is ambiguous. Skip only when the upload gains
            // a full window on wall time, not when capture simply resumes.
            self.draining = true;
            self.observation = Some((now, lag));
            return;
        }
        if elapsed >= Duration::from_millis(WINDOW_MS) {
            // Don't starve a slow link once the burst has ended. A capture
            // clock that resumed at normal speed may have lost wall time.
            if self.draining && recovered <= AAC_SAMPLES_PER_FRAME as u64 {
                self.draining = false;
                if lag.abs_diff(previous) <= AAC_SAMPLES_PER_FRAME as u64 {
                    self.baseline = lag;
                }
            } else {
                // Allow slow drift between the device and server clocks.
                self.baseline += samples(elapsed) as u64 / 1000;
            }
            self.observation = Some((now, lag));
        }
    }
}

fn samples(elapsed: Duration) -> i64 {
    let rate = MEDIA_CLOCK_RATE as u64;
    let fraction = elapsed.subsec_nanos() as u64 * rate / 1_000_000_000;
    (elapsed.as_secs() * rate + fraction) as i64
}

// Keep the least delayed observation over each report interval. A late packet
// or a burst draining from the network is not a change of sampling rate.
#[derive(Default)]
struct Observations {
    baseline: Option<i64>,
    resumed_at: i64,
    last_arrival: i64,
    last_offset: i64,
    best: Option<i64>,
}

impl Observations {
    fn record(&mut self, arrival: i64, sample: i64, correction: i64) {
        if arrival - self.last_arrival > CLOCK_GAP {
            // End the pre-stall window even if no report was due during the gap.
            let _ = self.finish_window(arrival, correction);
            self.resumed_at = arrival;
        }
        self.last_arrival = arrival;
        let offset = sample - arrival;
        self.last_offset = offset;
        self.best = Some(self.best.map_or(offset, |best| best.max(offset)));
    }

    fn finish_window(&mut self, now: i64, correction: i64) -> Option<i64> {
        // Calibrate against the best observation of the first window too:
        // the very first packet may be unusually late.
        let best = self.best.take()?;
        let baseline = *self.baseline.get_or_insert(best - correction);
        if now - self.last_arrival > CLOCK_GAP {
            return None;
        }
        let target = best - baseline;
        // The first packets after a stall can still be queued. Wait for a
        // stable observation before applying a large clock correction.
        if (target - correction).abs() > CLOCK_GAP
            && self.last_arrival - self.resumed_at < CLOCK_GAP / 4
        {
            return None;
        }
        // Keep reporting, but don't mistake a growing upload queue for drift.
        if best - self.last_offset > CLOCK_GAP / 4 {
            return Some(correction);
        }
        Some(target)
    }
}

/// One monotonic NTP/RTP mapping per PLAY, shared by both tracks.
pub(crate) struct PlaybackClock {
    pub(crate) started_at: TokioInstant,
    wall_start: SystemTime,
    source_offset: Option<i64>,
    audio: Observations,
    video: Observations,
    correction: i64,
    last_report: i64,
}

#[derive(Clone, Copy)]
pub(crate) struct ReportTime {
    pub(crate) ntp: (u32, u32),
    pub(crate) sample: i64,
}

impl PlaybackClock {
    pub(crate) fn new() -> Self {
        Self {
            started_at: TokioInstant::now(),
            wall_start: SystemTime::now(),
            source_offset: None,
            audio: Observations::default(),
            video: Observations::default(),
            correction: 0,
            last_report: 0,
        }
    }

    pub(crate) fn now(&self) -> i64 {
        samples(self.started_at.elapsed()) + self.correction
    }

    pub(crate) fn reset_source(&mut self, next_sample: i64) {
        // Keep the RTP sequence continuous, but never let the old publisher
        // schedule silence or its successor more than one AAC frame ahead.
        self.correction += (next_sample - self.now() - AAC_SAMPLES_PER_FRAME as i64).max(0);
        self.source_offset = None;
        self.audio = Observations::default();
        self.video = Observations::default();
    }

    // Fix the source-to-PLAY offset once per publisher, not once per track.
    // The second track can legitimately start earlier than the first.
    pub(crate) fn map(
        &mut self,
        track: Track,
        source: u64,
        published: Instant,
        earliest: i64,
    ) -> i64 {
        let source = source as i64;
        let offset = self.source_offset.get_or_insert_with(|| {
            (samples(self.started_at.elapsed()) + self.correction)
                .max(earliest)
                .wrapping_sub(source)
        });
        let sample = source.wrapping_add(*offset);
        let arrival = samples(published.saturating_duration_since(self.started_at.into_std()));
        let observations = match track {
            Track::Audio => &mut self.audio,
            Track::Video => &mut self.video,
        };
        observations.record(arrival, sample, self.correction);
        sample
    }

    pub(crate) fn periodic_report(&mut self) -> Option<ReportTime> {
        let elapsed = self.started_at.elapsed();
        if self.source_offset.is_some() {
            let now = samples(elapsed);
            // Prefer the browser's audio clock. Fall back to video, or stop
            // projecting a clock that has not produced any recent samples.
            let audio = self.audio.finish_window(now, self.correction);
            let video = self.video.finish_window(now, self.correction);
            let target = audio.or(video)?;
            let error = target - self.correction;
            // Smooth oscillator drift, but recover a suspended source immediately.
            let change = if error.abs() > CLOCK_GAP {
                error
            } else {
                error / 8
            };
            self.correction = (self.correction + change).max(self.last_report + 1 - now);
        }
        Some(self.snapshot(elapsed))
    }

    pub(crate) fn initial_report(&mut self) -> ReportTime {
        self.snapshot(self.started_at.elapsed())
    }

    fn snapshot(&mut self, elapsed: Duration) -> ReportTime {
        self.last_report = samples(elapsed) + self.correction;
        let wall = (self.wall_start + elapsed)
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default();
        let seconds = wall.as_secs().wrapping_add(NTP_UNIX_EPOCH_OFFSET) as u32;
        let fraction = ((wall.subsec_nanos() as u64) << 32) / 1_000_000_000;
        ReportTime {
            ntp: (seconds, fraction as u32),
            sample: self.last_report,
        }
    }

    // Absolute deadlines avoid rounding 1024/48000 s on every silence packet.
    pub(crate) fn deadline(&self, sample: i64) -> TokioInstant {
        let sample = (sample - self.correction).max(0) as u64;
        let rate = MEDIA_CLOCK_RATE as u64;
        self.started_at
            + Duration::new(sample / rate, (sample % rate * 1_000_000_000 / rate) as u32)
    }
}
