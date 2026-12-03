use std::{
    fmt::{self, Write as _},
    future::{Future, pending},
    io::ErrorKind,
    pin::Pin,
    sync::{Arc, atomic::Ordering},
    time::{Duration, Instant as StdInstant, SystemTime, UNIX_EPOCH},
};

use tokio::{
    io::{AsyncBufRead, AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, tcp::OwnedWriteHalf},
    sync::{Mutex, broadcast},
    task::JoinHandle,
    time::{Instant as TokioInstant, Sleep, sleep_until, timeout},
};
use tracing::{debug, info, trace, warn};

use super::limits::{
    ConnectionGuard, ListenerIpGuard, TokenBucket, try_acquire_connection, try_acquire_listener_ip,
};
use super::media::{AudioMessage, H264AccessUnit, VideoMessage};
use super::{
    AAC_AUDIO_SPECIFIC_CONFIG, AAC_CHANNELS, AAC_FRAME_DURATION, AAC_SAMPLE_RATE,
    AAC_SAMPLES_PER_FRAME, AAC_SILENCE_ACCESS_UNIT, AppState, Channel, H264_CLOCK_RATE,
    MEDIA_CLOCK_RATE, RTCP_REPORT_INTERVAL, RTP_AUDIO_PAYLOAD_TYPE, RTP_AUDIO_SSRC,
    RTP_MAX_PAYLOAD_BYTES, RTP_VIDEO_PAYLOAD_TYPE, RTP_VIDEO_SSRC, RTSP_DISCARD_BUFFER_BYTES,
    RTSP_MAX_BODY_BYTES, RTSP_MAX_HEADER_BYTES, RTSP_MAX_HEADERS, RTSP_MAX_INTERLEAVED_BYTES,
    RTSP_MAX_LINE_BYTES, StreamMode, cleanup_channel, limit_allows, peer_id, reserve_channel,
    stream_id_for_log, valid_hash,
};

// Take the socket while writing and return it only on success. Cancellation closes it.
type SharedRtspWriter = Arc<Mutex<Option<OwnedWriteHalf>>>;
type RtspResult<T> = Result<T, Box<dyn std::error::Error + Send + Sync>>;
const RTCP_SENDER_REPORT: u8 = 200;
const RTCP_SOURCE_DESCRIPTION: u8 = 202;
pub(crate) const RTSP_CONTROL_MESSAGES_PER_SECOND: usize = 16;
pub(crate) const RTSP_CONTROL_BURST_SECS: usize = 2;
const NTP_UNIX_EPOCH_OFFSET: u64 = 2_208_988_800;
const MAX_AUDIO_BACKLOG_FRAMES: usize = 12;
const MAX_VIDEO_BACKLOG_AGE: Duration = Duration::from_secs(1);
const RTP_PACKET_BUFFER_BYTES: usize = 4 + 12 + RTP_MAX_PAYLOAD_BYTES;
const RTP_TCP_WRITE_BATCH_BYTES: usize = 16 * 1024;
const MEDIA_TIMELINE_REANCHOR_TICKS: i64 = MEDIA_CLOCK_RATE as i64 * 60 * 30;
const RTSP_WRITE_TIMEOUT: Duration = Duration::from_secs(10);
const RTSP_MAX_LEADING_NEWLINES: usize = 8;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum RtspTrack {
    Audio,
    Video,
}

pub(crate) async fn rtsp_server(state: Arc<AppState>, listener: TcpListener) {
    info!(
        port = state.config.rtsp_bind_addr.port(),
        "listening on rtsp"
    );

    loop {
        match listener.accept().await {
            Ok((stream, addr)) => {
                let ip = addr.ip().to_canonical();
                let listener_ip_guard = match try_acquire_listener_ip(&state, ip) {
                    Ok(guard) => guard,
                    Err(_) => continue,
                };
                let connection_guard = match try_acquire_connection(&state) {
                    Ok(guard) => guard,
                    Err(_) => continue,
                };
                let state = state.clone();
                let peer = peer_id(&state, ip);
                tokio::spawn(async move {
                    let _cluster_socket = if let Some(c) = &state.cluster {
                        match c.reserve(&state, super::cluster::Claim::Socket(ip)).await {
                            Ok(lease) => Some(lease),
                            Err(_) => return,
                        }
                    } else {
                        None
                    };
                    if let Err(error) = handle_rtsp_client(
                        stream,
                        &peer,
                        state,
                        listener_ip_guard,
                        connection_guard,
                    )
                    .await
                    {
                        warn!(%peer, %error, "rtsp client error");
                    }
                });
            }
            Err(error) => {
                warn!(%error, "rtsp accept error");
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }
    }
}

async fn handle_rtsp_client(
    stream: tokio::net::TcpStream,
    peer: &str,
    state: Arc<AppState>,
    listener_ip_guard: Option<ListenerIpGuard>,
    _connection_guard: ConnectionGuard,
) -> RtspResult<()> {
    stream.set_nodelay(true)?;
    let (read_half, write_half) = stream.into_split();
    let writer = Arc::new(Mutex::new(Some(write_half)));
    let mut reader = BufReader::with_capacity(RTSP_MAX_LINE_BYTES, read_half);
    let mut session = RtspSession {
        _listener_ip_guard: listener_ip_guard,
        ..RtspSession::default()
    };
    let handshake_deadline = TokioInstant::now() + state.config.rtsp_handshake_timeout;
    let mut control_ingest = TokenBucket::new();
    loop {
        let input = if session.media_rtp_task.is_none() {
            let now = TokioInstant::now();
            if now >= handshake_deadline {
                return Err("rtsp handshake timeout".into());
            }
            match timeout(handshake_deadline - now, read_rtsp_input(&mut reader)).await {
                Ok(result) => result?,
                Err(_) => return Err("rtsp handshake timeout".into()),
            }
        } else {
            tokio::select! {
                input = read_rtsp_input(&mut reader) => input?,
                result = session.media_rtp_task.wait() => {
                    if let Err(error) = result {
                        warn!(%peer, %error, "rtsp media task failed");
                    }
                    break;
                }
            }
        };
        let Some(input) = input else {
            break;
        };
        // Count RTCP as well as commands; a long-lived session has no lifetime request cap.
        if !control_ingest.allow(1, RTSP_CONTROL_MESSAGES_PER_SECOND, RTSP_CONTROL_BURST_SECS) {
            return Err("rtsp control message rate exceeded".into());
        }
        let request = match input {
            RtspInput::Request(request) => request,
            RtspInput::Interleaved => continue,
        };
        if handle_rtsp_request(&request, &writer, &state, &mut session, peer).await? {
            break;
        }
    }

    session.stop();
    info!(%peer, "rtsp client disconnected");
    Ok(())
}

async fn handle_rtsp_request(
    request: &RtspRequest,
    writer: &SharedRtspWriter,
    state: &Arc<AppState>,
    session: &mut RtspSession,
    peer: &str,
) -> RtspResult<bool> {
    let cseq = request.header("cseq").unwrap_or("0");
    let stream_id = stream_id_for_log(key_from_rtsp_uri(&request.uri).unwrap_or_default());
    info!(%peer, method = %request.method, %stream_id, "rtsp request");
    trace!(
        %peer,
        method = %request.method,
        %stream_id,
        headers = ?RtspHeadersForLog(&request.headers),
        "rtsp request headers"
    );
    match request.method.as_str() {
        "OPTIONS" => {
            write_rtsp_response(
                writer,
                "200 OK",
                cseq,
                &[(
                    "Public",
                    "OPTIONS, DESCRIBE, SETUP, PLAY, GET_PARAMETER, TEARDOWN",
                )],
                None,
            )
            .await?;
        }
        "DESCRIBE" => {
            let Some(target) =
                parse_rtsp_target(&request.uri).filter(|target| target.track.is_none())
            else {
                write_rtsp_response(writer, "400 Bad Request", cseq, &[], None).await?;
                return Ok(false);
            };
            if session.guard.is_some() {
                write_rtsp_response(
                    writer,
                    "455 Method Not Valid In This State",
                    cseq,
                    &[],
                    None,
                )
                .await?;
                return Ok(false);
            }
            let key = target.key;
            let description = video_description(state, key, target.audio_only).await;
            let Ok((video_fmtp, epoch)) = description else {
                write_rtsp_response(writer, "503 Service Unavailable", cseq, &[], None).await?;
                return Ok(false);
            };
            session.key = Some(key.to_owned());
            session.audio_only = target.audio_only;
            session.described_epoch = epoch;
            session.video_advertised = video_fmtp.is_some();
            let content_base = rtsp_content_base(&request.uri);
            let sdp = rtsp_sdp(video_fmtp.as_deref());
            write_rtsp_response(
                writer,
                "200 OK",
                cseq,
                &[
                    ("Content-Type", "application/sdp"),
                    ("Content-Base", content_base.as_str()),
                ],
                Some(sdp.as_bytes()),
            )
            .await?;
        }
        "SETUP" => {
            let Some(target) = parse_rtsp_target(&request.uri) else {
                write_rtsp_response(writer, "400 Bad Request", cseq, &[], None).await?;
                return Ok(false);
            };
            if session.key.as_deref() != Some(target.key)
                || session.audio_only != target.audio_only
                || !session.media_rtp_task.is_none()
            {
                write_rtsp_response(
                    writer,
                    "455 Method Not Valid In This State",
                    cseq,
                    &[],
                    None,
                )
                .await?;
                return Ok(false);
            }
            let key = target.key;
            let track = match target.track {
                Some(0) if session.video_advertised => RtspTrack::Video,
                Some(id) if id == usize::from(session.video_advertised) => RtspTrack::Audio,
                _ => {
                    write_rtsp_response(writer, "404 Not Found", cseq, &[], None).await?;
                    return Ok(false);
                }
            };

            let transport = request.header("transport").unwrap_or_default();
            if !transport.to_ascii_lowercase().contains("rtp/avp/tcp") {
                write_rtsp_response(writer, "461 Unsupported Transport", cseq, &[], None).await?;
                return Ok(false);
            }

            if session.guard.is_none() {
                let mode = if session.video_advertised {
                    StreamMode::Video
                } else {
                    StreamMode::Audio
                };
                let lease = if let Some(c) = &state.cluster {
                    match c
                        .reserve(state, super::cluster::Claim::Viewer(Arc::from(key), mode))
                        .await
                    {
                        Ok(lease) => Some(lease),
                        Err(_) => {
                            write_rtsp_response(
                                writer,
                                "453 Not Enough Bandwidth",
                                cseq,
                                &[],
                                None,
                            )
                            .await?;
                            return Ok(false);
                        }
                    }
                } else {
                    None
                };
                match reserve_listener(state, key, mode) {
                    Ok(guard) => {
                        session.guard = Some(guard);
                        session.cluster_view = lease;
                        if let Some(c) = &state.cluster {
                            c.refresh(state, key);
                        }
                    }
                    Err(status) => {
                        write_rtsp_response(writer, status, cseq, &[], None).await?;
                        return Ok(false);
                    }
                }
            }

            if session.id.is_none() {
                let id = state.next_rtsp_session.fetch_add(1, Ordering::AcqRel);
                session.id = Some(format!("{id:016x}"));
            }

            let rtp_channel = select_rtsp_interleaved_channel(
                session,
                track,
                parse_interleaved_channel(transport),
            );
            let (track_name, ssrc) = match track {
                RtspTrack::Audio => {
                    if !session.audio_setup {
                        let guard = session.guard.as_ref().expect("SETUP reserves a listener");
                        session.audio_rx = Some(guard.channel.audio_tx.subscribe());
                    }
                    session.audio_setup = true;
                    session.audio_channel = rtp_channel;
                    ("audio", RTP_AUDIO_SSRC)
                }
                RtspTrack::Video => {
                    session.video_setup = true;
                    session.video_channel = rtp_channel;
                    ("video", RTP_VIDEO_SSRC)
                }
            };

            let transport_header = format!(
                "RTP/AVP/TCP;unicast;interleaved={rtp_channel}-{};ssrc={ssrc:08X}",
                rtp_channel.saturating_add(1),
            );
            write_rtsp_response(
                writer,
                "200 OK",
                cseq,
                &[
                    ("Transport", transport_header.as_str()),
                    ("Session", session.id.as_deref().unwrap_or("1")),
                ],
                None,
            )
            .await?;
            info!(
                %peer,
                stream_id = %stream_id_for_log(key),
                track = track_name,
                rtp_channel,
                "rtsp media setup"
            );
        }
        "PLAY" => {
            if !session.audio_setup && !session.video_setup {
                write_rtsp_response(
                    writer,
                    "455 Method Not Valid In This State",
                    cseq,
                    &[],
                    None,
                )
                .await?;
                return Ok(false);
            }

            let Some(stream) = session.guard.as_ref().map(|guard| guard.channel.clone()) else {
                write_rtsp_response(writer, "454 Session Not Found", cseq, &[], None).await?;
                return Ok(false);
            };
            let Some(key) = session.key.clone() else {
                write_rtsp_response(writer, "454 Session Not Found", cseq, &[], None).await?;
                return Ok(false);
            };

            if !session.audio_only
                && (stream.mode() == Some(StreamMode::Video)) != session.video_advertised
                || session.video_advertised
                    && stream.generation.load(Ordering::Acquire) != session.described_epoch
            {
                write_rtsp_response(
                    writer,
                    "455 Method Not Valid In This State",
                    cseq,
                    &[],
                    None,
                )
                .await?;
                return Ok(true);
            }

            let start_media = session.media_rtp_task.is_none();
            let audio = if start_media && session.audio_setup {
                let Some(rx) = session.audio_rx.take() else {
                    write_rtsp_response(writer, "454 Session Not Found", cseq, &[], None).await?;
                    return Ok(false);
                };
                Some(RtspAudioTrackStart {
                    rx,
                    channel: session.audio_channel,
                    rtp: session.audio_rtp,
                })
            } else {
                None
            };
            let video = if start_media && session.video_setup {
                // Start at the live edge; VideoRtpTrack waits for the next keyframe.
                Some(RtspVideoTrackStart {
                    rx: stream.video_tx.subscribe(),
                    channel: session.video_channel,
                    rtp: session.video_rtp,
                })
            } else {
                None
            };

            let rtp_info = rtsp_rtp_info(&request.uri, session);
            write_rtsp_response(
                writer,
                "200 OK",
                cseq,
                &[
                    ("Range", "npt=now-"),
                    ("RTP-Info", rtp_info.as_str()),
                    ("Session", session.id.as_deref().unwrap_or("1")),
                ],
                None,
            )
            .await?;

            if start_media {
                session
                    .media_rtp_task
                    .start(tokio::spawn(rtsp_media_rtp_task(RtspMediaTask {
                        writer: writer.clone(),
                        stream,
                        key,
                        peer: peer.to_owned(),
                        audio,
                        video,
                        audio_only: session.audio_only,
                        video_session: session.video_advertised,
                        epoch: session.described_epoch,
                    })));
            }
        }
        "GET_PARAMETER" => {
            write_rtsp_response(
                writer,
                "200 OK",
                cseq,
                &[("Session", session.id.as_deref().unwrap_or("1"))],
                None,
            )
            .await?;
        }
        "TEARDOWN" => {
            write_rtsp_response(
                writer,
                "200 OK",
                cseq,
                &[("Session", session.id.as_deref().unwrap_or("1"))],
                None,
            )
            .await?;
            return Ok(true);
        }
        _ => {
            write_rtsp_response(writer, "405 Method Not Allowed", cseq, &[], None).await?;
        }
    }

    Ok(false)
}

fn reserve_listener(
    state: &Arc<AppState>,
    key: &str,
    mode: StreamMode,
) -> Result<ListenerGuard, &'static str> {
    if state
        .active_listeners
        .fetch_update(Ordering::AcqRel, Ordering::Acquire, |current| {
            limit_allows(state.config.max_listeners_total, current)
                .then_some(current.saturating_add(1))
        })
        .is_err()
    {
        return Err("453 Not Enough Bandwidth");
    }

    let (channel, reserved) = reserve_channel(state, key, |channel| {
        channel
            .listeners
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |current| {
                limit_allows(state.config.max_listeners_per_stream, current)
                    .then_some(current.saturating_add(1))
            })
            .is_ok()
    });
    if !reserved {
        state.active_listeners.fetch_sub(1, Ordering::AcqRel);
        cleanup_channel(state, key, &channel);
        return Err("453 Not Enough Bandwidth");
    }

    state.listeners.counter(mode).fetch_add(1, Ordering::AcqRel);
    Ok(ListenerGuard {
        state: state.clone(),
        key: key.to_owned(),
        channel,
        mode,
    })
}

struct RtspAudioTrackStart {
    rx: broadcast::Receiver<AudioMessage>,
    channel: u8,
    rtp: RtpState,
}

struct RtspVideoTrackStart {
    rx: broadcast::Receiver<VideoMessage>,
    channel: u8,
    rtp: RtpState,
}

struct RtspMediaTask {
    writer: SharedRtspWriter,
    stream: Arc<Channel>,
    key: String,
    peer: String,
    audio: Option<RtspAudioTrackStart>,
    video: Option<RtspVideoTrackStart>,
    audio_only: bool,
    video_session: bool,
    epoch: usize,
}

struct RtpTaskContext<'a> {
    writer: &'a SharedRtspWriter,
    stream: &'a Channel,
    generation: usize,
    key: &'a str,
    peer: &'a str,
}

struct AudioRtpTrack {
    rx: broadcast::Receiver<AudioMessage>,
    rtp: RtpState,
    clock: RtpClock,
    next_send_at: TokioInstant,
    silence_sleep: Pin<Box<Sleep>>,
    rtcp: RtcpReporter,
    rtcp_sleep: Pin<Box<Sleep>>,
    packets: usize,
    silence_packets: usize,
    dropped: usize,
    sender: RtpPacketWriter,
}

impl AudioRtpTrack {
    fn new(start: RtspAudioTrackStart, play_started_at: TokioInstant) -> Self {
        let next_send_at = TokioInstant::now();
        Self {
            rx: start.rx,
            rtp: start.rtp,
            clock: RtpClock::new(start.rtp.timestamp, AAC_SAMPLE_RATE, play_started_at),
            next_send_at,
            silence_sleep: Box::pin(sleep_until(next_send_at)),
            rtcp: RtcpReporter::new(RTP_AUDIO_SSRC, AAC_SAMPLE_RATE),
            rtcp_sleep: Box::pin(sleep_until(TokioInstant::now() + RTCP_REPORT_INTERVAL)),
            packets: 0,
            silence_packets: 0,
            dropped: 0,
            sender: RtpPacketWriter::new(start.channel, RTP_PACKET_BUFFER_BYTES),
        }
    }

    fn resync(&mut self, stream: &Channel) {
        self.rx = stream.audio_tx.subscribe();
        self.next_send_at = TokioInstant::now();
        // Preserve the next AAC timestamp when a new streamer replaces silence.
        self.clock = RtpClock::new(self.rtp.timestamp, AAC_SAMPLE_RATE, self.next_send_at);
        self.silence_sleep.as_mut().reset(self.next_send_at);
    }

    fn drop_backlog(&mut self, stream: &Channel) -> usize {
        let queued = self.rx.len();
        if queued <= MAX_AUDIO_BACKLOG_FRAMES {
            return 0;
        }
        self.rx = stream.audio_tx.subscribe();
        self.next_send_at = TokioInstant::now();
        self.silence_sleep.as_mut().reset(self.next_send_at);
        self.dropped = self.dropped.saturating_add(queued);
        queued
    }

    async fn handle_event(
        &mut self,
        event: AudioRtpEvent,
        context: &RtpTaskContext<'_>,
        timeline: &mut RtpMediaTimeline,
    ) -> RtspResult<bool> {
        if context.stream.generation.load(Ordering::Acquire) != context.generation {
            return Ok(true);
        }
        match event {
            AudioRtpEvent::Message(Ok(AudioMessage::Wake)) => {
                self.next_send_at = TokioInstant::now();
                self.silence_sleep.as_mut().reset(self.next_send_at);
            }
            AudioRtpEvent::Message(Ok(AudioMessage::Frame {
                access_unit,
                media_timestamp,
                published_at,
            })) => {
                if context.stream.mode().is_none() {
                    return Ok(true);
                }
                self.rtp.timestamp = timeline.map(context.generation, media_timestamp, &self.clock);
                let media_time = RtcpMediaTime::new(self.rtp.timestamp, published_at);
                self.rtcp
                    .start_if_needed(
                        &mut self.sender,
                        context.writer,
                        media_time,
                        &mut self.rtcp_sleep,
                        &self.rtp,
                        context.key,
                    )
                    .await?;
                self.sender
                    .send_aac(context.writer, &access_unit, &mut self.rtp)
                    .await?;
                self.rtcp.record(media_time);
                self.packets += 1;
            }
            AudioRtpEvent::Message(Err(broadcast::error::RecvError::Lagged(skipped))) => {
                self.rx = context.stream.audio_tx.subscribe();
                self.dropped = self.dropped.saturating_add(skipped as usize);
                debug!(
                    peer = %context.peer,
                    stream_id = %stream_id_for_log(context.key),
                    skipped,
                    "rtsp audio client lagged behind streamer"
                );
            }
            AudioRtpEvent::Message(Err(broadcast::error::RecvError::Closed)) => return Ok(false),
            AudioRtpEvent::Silence => {
                let media_time =
                    RtcpMediaTime::new(self.rtp.timestamp, self.next_send_at.into_std());
                self.rtcp
                    .start_if_needed(
                        &mut self.sender,
                        context.writer,
                        media_time,
                        &mut self.rtcp_sleep,
                        &self.rtp,
                        context.key,
                    )
                    .await?;
                self.sender
                    .send_aac(context.writer, AAC_SILENCE_ACCESS_UNIT, &mut self.rtp)
                    .await?;
                self.rtcp.record(media_time);
                self.packets += 1;
                self.silence_packets += 1;
                self.next_send_at += AAC_FRAME_DURATION;
                let now = TokioInstant::now();
                if now.saturating_duration_since(self.next_send_at) > Duration::from_millis(250) {
                    self.next_send_at = now + AAC_FRAME_DURATION;
                }
                self.silence_sleep.as_mut().reset(self.next_send_at);
            }
            AudioRtpEvent::Report => {
                self.rtcp
                    .send_report(&mut self.sender, context.writer, &self.rtp, context.key)
                    .await?;
                self.rtcp_sleep
                    .as_mut()
                    .reset(TokioInstant::now() + RTCP_REPORT_INTERVAL);
            }
        }
        Ok(true)
    }
}

enum AudioRtpEvent {
    Message(Result<AudioMessage, broadcast::error::RecvError>),
    Silence,
    Report,
}

async fn next_audio_event(
    track: Option<&mut AudioRtpTrack>,
    streamer_active: bool,
) -> AudioRtpEvent {
    let Some(track) = track else {
        return pending().await;
    };
    let report_started = track.rtcp.started();
    tokio::select! {
        message = track.rx.recv() => AudioRtpEvent::Message(message),
        _ = &mut track.silence_sleep, if !streamer_active => AudioRtpEvent::Silence,
        _ = &mut track.rtcp_sleep, if report_started => AudioRtpEvent::Report,
    }
}

struct VideoRtpTrack {
    rx: broadcast::Receiver<VideoMessage>,
    rtp: RtpState,
    clock: RtpClock,
    seen_keyframe: bool,
    rtcp: RtcpReporter,
    rtcp_sleep: Pin<Box<Sleep>>,
    packets: usize,
    dropped: usize,
    sender: RtpPacketWriter,
}

impl VideoRtpTrack {
    fn new(start: RtspVideoTrackStart, play_started_at: TokioInstant) -> Self {
        Self {
            rx: start.rx,
            rtp: start.rtp,
            clock: RtpClock::new(start.rtp.timestamp, H264_CLOCK_RATE, play_started_at),
            seen_keyframe: false,
            rtcp: RtcpReporter::new(RTP_VIDEO_SSRC, H264_CLOCK_RATE),
            rtcp_sleep: Box::pin(sleep_until(TokioInstant::now() + RTCP_REPORT_INTERVAL)),
            packets: 0,
            dropped: 0,
            sender: RtpPacketWriter::new(start.channel, RTP_PACKET_BUFFER_BYTES),
        }
    }

    async fn handle_event(
        &mut self,
        event: VideoRtpEvent,
        context: &RtpTaskContext<'_>,
        timeline: &mut RtpMediaTimeline,
    ) -> RtspResult<bool> {
        if context.stream.generation.load(Ordering::Acquire) != context.generation {
            return Ok(true);
        }
        match event {
            VideoRtpEvent::Message(Ok(VideoMessage::Wake)) => {
                self.seen_keyframe = false;
            }
            VideoRtpEvent::Message(Ok(VideoMessage::Frame(frame))) => {
                if context.stream.mode() != Some(StreamMode::Video) {
                    return Ok(true);
                }
                let queued = self.rx.len();
                if queued > 0 && frame.published_at.elapsed() > MAX_VIDEO_BACKLOG_AGE {
                    self.rx = context.stream.video_tx.subscribe();
                    self.seen_keyframe = false;
                    self.dropped = self.dropped.saturating_add(queued.saturating_add(1));
                    debug!(
                        peer = %context.peer,
                        stream_id = %stream_id_for_log(context.key),
                        queued,
                        "rtsp video backlog expired"
                    );
                    return Ok(true);
                }
                if frame.keyframe {
                    self.seen_keyframe = true;
                }
                if !self.seen_keyframe {
                    return Ok(true);
                }
                self.rtp.timestamp =
                    timeline.map(context.generation, frame.media_timestamp, &self.clock);
                let media_time = RtcpMediaTime::new(self.rtp.timestamp, frame.published_at);
                self.rtcp
                    .start_if_needed(
                        &mut self.sender,
                        context.writer,
                        media_time,
                        &mut self.rtcp_sleep,
                        &self.rtp,
                        context.key,
                    )
                    .await?;
                self.sender
                    .send_h264_access_unit(context.writer, &frame.access_unit, &mut self.rtp)
                    .await?;
                self.rtcp.record(media_time);
                self.packets += 1;
            }
            VideoRtpEvent::Message(Err(broadcast::error::RecvError::Lagged(skipped))) => {
                self.rx = context.stream.video_tx.subscribe();
                self.seen_keyframe = false;
                self.dropped = self.dropped.saturating_add(skipped as usize);
                debug!(
                    peer = %context.peer,
                    stream_id = %stream_id_for_log(context.key),
                    skipped,
                    "rtsp video client lagged behind streamer"
                );
            }
            VideoRtpEvent::Message(Err(broadcast::error::RecvError::Closed)) => return Ok(false),
            VideoRtpEvent::Report => {
                self.rtcp
                    .send_report(&mut self.sender, context.writer, &self.rtp, context.key)
                    .await?;
                self.rtcp_sleep
                    .as_mut()
                    .reset(TokioInstant::now() + RTCP_REPORT_INTERVAL);
            }
        }
        Ok(true)
    }
}

enum VideoRtpEvent {
    Message(Result<VideoMessage, broadcast::error::RecvError>),
    Report,
}

async fn next_video_event(track: Option<&mut VideoRtpTrack>) -> VideoRtpEvent {
    let Some(track) = track else {
        return pending().await;
    };
    let report_started = track.rtcp.started();
    tokio::select! {
        message = track.rx.recv() => VideoRtpEvent::Message(message),
        _ = &mut track.rtcp_sleep, if report_started => VideoRtpEvent::Report,
    }
}

async fn rtsp_media_rtp_task(task: RtspMediaTask) {
    let RtspMediaTask {
        writer,
        stream,
        key,
        peer,
        audio,
        video,
        audio_only,
        video_session,
        epoch,
    } = task;
    let play_started_at = TokioInstant::now();
    let mut timeline = RtpMediaTimeline::default();
    let mut audio = audio.map(|track| AudioRtpTrack::new(track, play_started_at));
    let mut video = video.map(|track| VideoRtpTrack::new(track, play_started_at));
    let mut generation = epoch;
    let stream_id = stream_id_for_log(&key);

    loop {
        let current_generation = stream.generation.load(Ordering::Acquire);
        // A video session belongs to one streamer generation. Audio-only sessions stay alive.
        if video_session
            && (stream.mode() != Some(StreamMode::Video) || current_generation != epoch)
            || !audio_only && !video_session && stream.mode() == Some(StreamMode::Video)
        {
            break;
        }
        if current_generation != generation {
            if let Some(track) = audio.as_mut() {
                track.resync(&stream);
            }
            generation = current_generation;
            debug!(%peer, %stream_id, epoch = current_generation, "rtsp audio listener joined new stream generation");
        }

        if let Some(track) = audio.as_mut() {
            let queued = track.drop_backlog(&stream);
            if queued != 0 {
                debug!(%peer, %stream_id, queued, "rtsp audio backlog dropped");
            }
        }
        if audio.is_none() && video.is_none() {
            break;
        }

        let streamer_active = stream.mode().is_some();
        let context = RtpTaskContext {
            writer: &writer,
            stream: &stream,
            generation,
            key: &key,
            peer: &peer,
        };
        let (track_name, result) = tokio::select! {
            event = next_audio_event(audio.as_mut(), streamer_active) => {
                let Some(track) = audio.as_mut() else {
                    continue;
                };
                ("audio", with_write_timeout(track.handle_event(event, &context, &mut timeline)).await)
            }
            event = next_video_event(video.as_mut()) => {
                let Some(track) = video.as_mut() else {
                    continue;
                };
                ("video", with_write_timeout(track.handle_event(event, &context, &mut timeline)).await)
            }
        };
        match result {
            Ok(true) => {}
            Ok(false) => break,
            Err(error) => {
                warn!(%peer, %stream_id, track = track_name, %error, "rtsp media writer failed");
                break;
            }
        }
    }

    let audio_packets = audio.as_ref().map_or(0, |track| track.packets);
    let silence_packets = audio.as_ref().map_or(0, |track| track.silence_packets);
    let audio_dropped = audio.as_ref().map_or(0, |track| track.dropped);
    let video_packets = video.as_ref().map_or(0, |track| track.packets);
    let video_dropped = video.as_ref().map_or(0, |track| track.dropped);
    info!(
        %peer,
        %stream_id,
        audio_packets,
        silence_packets,
        audio_dropped,
        video_packets,
        video_dropped,
        "rtsp media ended"
    );
}

pub(crate) enum RtspInput {
    Request(RtspRequest),
    Interleaved,
}

pub(crate) async fn read_rtsp_input<R>(reader: &mut R) -> RtspResult<Option<RtspInput>>
where
    R: AsyncBufRead + Unpin,
{
    let mut leading_newlines = 0;
    loop {
        let Some(first) = read_one(reader).await? else {
            return Ok(None);
        };

        if first == b'$' {
            let mut header = [0u8; 3];
            reader.read_exact(&mut header).await?;
            let len = u16::from_be_bytes([header[1], header[2]]) as usize;
            if len > RTSP_MAX_INTERLEAVED_BYTES {
                return Err("rtsp interleaved packet too large".into());
            }
            discard_exact(reader, len).await?;
            return Ok(Some(RtspInput::Interleaved));
        }

        if first == b'\r' || first == b'\n' {
            leading_newlines += 1;
            if leading_newlines > RTSP_MAX_LEADING_NEWLINES {
                return Err("too many leading rtsp newlines".into());
            }
            continue;
        }

        let mut first_line = vec![first];
        read_until_limited(reader, b'\n', &mut first_line, RTSP_MAX_LINE_BYTES).await?;
        let first_line = String::from_utf8(first_line)?;
        let mut parts = first_line.split_ascii_whitespace();
        let method = parts.next().ok_or("missing rtsp method")?;
        let uri = parts.next().ok_or("missing rtsp uri")?;
        if parts.next() != Some("RTSP/1.0") || parts.next().is_some() {
            return Err("invalid rtsp request line".into());
        }
        let mut headers = Vec::new();
        let mut header_bytes = 0usize;
        let mut content_length = None;

        loop {
            let mut line = Vec::new();
            let bytes = read_until_limited(reader, b'\n', &mut line, RTSP_MAX_LINE_BYTES).await?;
            if line == b"\r\n" || line == b"\n" {
                break;
            }
            if headers.len() >= RTSP_MAX_HEADERS {
                return Err("too many rtsp headers".into());
            }
            header_bytes = header_bytes.saturating_add(bytes);
            if header_bytes > RTSP_MAX_HEADER_BYTES {
                return Err("rtsp headers are too large".into());
            }

            let line = String::from_utf8(line)?;
            let (name, value) = line.split_once(':').ok_or("invalid rtsp header")?;
            let name = name.trim().to_ascii_lowercase();
            let value = value.trim();
            if name.is_empty()
                || value
                    .bytes()
                    .any(|byte| byte.is_ascii_control() && byte != b'\t')
            {
                return Err("invalid rtsp header".into());
            }
            if name == "content-length" {
                if content_length.is_some()
                    || value.is_empty()
                    || !value.bytes().all(|byte| byte.is_ascii_digit())
                {
                    return Err("invalid rtsp content-length".into());
                }
                content_length = Some(
                    value
                        .parse::<usize>()
                        .map_err(|_| "invalid rtsp content-length")?,
                );
            }
            headers.push((name, value.to_owned()));
        }

        let content_length = content_length.unwrap_or(0);
        if content_length != 0 {
            if content_length > RTSP_MAX_BODY_BYTES {
                return Err("rtsp request body too large".into());
            }
            discard_exact(reader, content_length).await?;
        }

        return Ok(Some(RtspInput::Request(RtspRequest {
            method: method.to_ascii_uppercase(),
            uri: uri.to_owned(),
            headers,
        })));
    }
}

async fn read_until_limited<R>(
    reader: &mut R,
    delimiter: u8,
    buffer: &mut Vec<u8>,
    limit: usize,
) -> Result<usize, std::io::Error>
where
    R: AsyncBufRead + Unpin,
{
    let started = buffer.len();

    loop {
        let available = reader.fill_buf().await?;
        if available.is_empty() {
            return Err(std::io::Error::new(
                ErrorKind::UnexpectedEof,
                "incomplete rtsp line",
            ));
        }

        let delimiter_index = available.iter().position(|byte| *byte == delimiter);
        let take = delimiter_index.map_or(available.len(), |index| index + 1);

        if buffer.len().saturating_add(take) > limit {
            return Err(std::io::Error::new(
                ErrorKind::InvalidData,
                "rtsp line too long",
            ));
        }

        buffer.extend_from_slice(&available[..take]);
        reader.consume(take);

        if delimiter_index.is_some() {
            return Ok(buffer.len().saturating_sub(started));
        }
    }
}

async fn discard_exact<R>(reader: &mut R, mut len: usize) -> Result<(), std::io::Error>
where
    R: AsyncRead + Unpin,
{
    let mut buffer = [0u8; RTSP_DISCARD_BUFFER_BYTES];
    while len != 0 {
        let chunk = len.min(buffer.len());
        reader.read_exact(&mut buffer[..chunk]).await?;
        len -= chunk;
    }
    Ok(())
}

async fn read_one<R>(reader: &mut R) -> Result<Option<u8>, std::io::Error>
where
    R: AsyncRead + Unpin,
{
    let mut byte = [0u8; 1];
    match reader.read_exact(&mut byte).await {
        Ok(_) => Ok(Some(byte[0])),
        Err(error) if error.kind() == ErrorKind::UnexpectedEof => Ok(None),
        Err(error) => Err(error),
    }
}

// A partial TCP write cannot be skipped: callers must close the connection on failure.
pub(crate) async fn with_write_timeout<T>(
    write: impl Future<Output = RtspResult<T>>,
) -> RtspResult<T> {
    timeout(RTSP_WRITE_TIMEOUT, write)
        .await
        .map_err(|_| "rtsp write timeout")?
}

async fn write_rtsp_response(
    writer: &SharedRtspWriter,
    status: &str,
    cseq: &str,
    headers: &[(&str, &str)],
    body: Option<&[u8]>,
) -> RtspResult<()> {
    let body_len = body.map_or(0, <[u8]>::len);
    let mut response = format!(
        "RTSP/1.0 {status}\r\nCSeq: {cseq}\r\nServer: VRCast\r\nCache-Control: no-cache\r\n"
    );

    for (name, value) in headers {
        response.push_str(name);
        response.push_str(": ");
        response.push_str(value);
        response.push_str("\r\n");
    }

    if body_len != 0 {
        response.push_str("Content-Length: ");
        response.push_str(&body_len.to_string());
        response.push_str("\r\n");
    }

    response.push_str("\r\n");

    with_write_timeout(async {
        let mut slot = writer.lock().await;
        let mut socket = slot.take().ok_or("rtsp writer is closed")?;
        socket.write_all(response.as_bytes()).await?;
        if let Some(body) = body {
            socket.write_all(body).await?;
        }
        *slot = Some(socket);
        Ok(())
    })
    .await
}

pub(crate) struct RtpPacketWriter {
    channel: u8,
    packet: Vec<u8>,
}

#[derive(Clone, Copy)]
struct RtcpMediaTime {
    rtp_timestamp: u32,
    published_at: StdInstant,
}

impl RtcpMediaTime {
    fn new(rtp_timestamp: u32, published_at: StdInstant) -> Self {
        Self {
            rtp_timestamp,
            published_at,
        }
    }

    fn timestamp_at(self, now: StdInstant, clock_rate: u32) -> u32 {
        project_rtp_timestamp(
            self.rtp_timestamp,
            now.saturating_duration_since(self.published_at),
            clock_rate,
        )
    }
}

pub(crate) fn project_rtp_timestamp(timestamp: u32, elapsed: Duration, clock_rate: u32) -> u32 {
    let whole_ticks = elapsed.as_secs().wrapping_mul(clock_rate as u64);
    let fractional_ticks = elapsed.subsec_nanos() as u64 * clock_rate as u64 / 1_000_000_000;
    timestamp.wrapping_add(whole_ticks.wrapping_add(fractional_ticks) as u32)
}

struct RtcpReporter {
    media_time: Option<RtcpMediaTime>,
    ssrc: u32,
    clock_rate: u32,
}

impl RtcpReporter {
    fn new(ssrc: u32, clock_rate: u32) -> Self {
        Self {
            media_time: None,
            ssrc,
            clock_rate,
        }
    }

    fn started(&self) -> bool {
        self.media_time.is_some()
    }

    fn record(&mut self, media_time: RtcpMediaTime) {
        self.media_time = Some(media_time);
    }

    async fn start_if_needed(
        &self,
        sender: &mut RtpPacketWriter,
        writer: &SharedRtspWriter,
        media_time: RtcpMediaTime,
        timer: &mut Pin<Box<Sleep>>,
        rtp: &RtpState,
        cname: &str,
    ) -> RtspResult<()> {
        if self.started() {
            return Ok(());
        }
        sender
            .send_sender_report(writer, self.ssrc, media_time, self.clock_rate, rtp, cname)
            .await?;
        timer
            .as_mut()
            .reset(TokioInstant::now() + RTCP_REPORT_INTERVAL);
        Ok(())
    }

    async fn send_report(
        &self,
        sender: &mut RtpPacketWriter,
        writer: &SharedRtspWriter,
        rtp: &RtpState,
        cname: &str,
    ) -> RtspResult<()> {
        let Some(media_time) = self.media_time else {
            return Ok(());
        };
        sender
            .send_sender_report(writer, self.ssrc, media_time, self.clock_rate, rtp, cname)
            .await
    }
}

impl RtpPacketWriter {
    pub(crate) fn new(channel: u8, packet_capacity: usize) -> Self {
        Self {
            channel,
            packet: Vec::with_capacity(packet_capacity),
        }
    }

    async fn send_aac(
        &mut self,
        writer: &SharedRtspWriter,
        access_unit: &[u8],
        rtp: &mut RtpState,
    ) -> RtspResult<()> {
        let packet_len = 12 + 2 + 2 + access_unit.len();
        if packet_len > u16::MAX as usize {
            return Err("rtp packet too large".into());
        }

        self.packet.clear();
        self.push_rtp_interleaved_header(
            4 + access_unit.len(),
            RTP_AUDIO_PAYLOAD_TYPE,
            true,
            rtp.sequence,
            rtp.timestamp,
            RTP_AUDIO_SSRC,
        );
        self.packet.extend_from_slice(&16u16.to_be_bytes());

        let au_size = access_unit.len() as u16;
        self.packet.push((au_size >> 5) as u8);
        self.packet.push(((au_size & 0x1f) << 3) as u8);
        self.packet.extend_from_slice(access_unit);

        let mut slot = writer.lock().await;
        let mut socket = slot.take().ok_or("rtsp writer is closed")?;
        socket.write_all(&self.packet).await?;
        *slot = Some(socket);
        rtp.advance_by(AAC_SAMPLES_PER_FRAME, 4 + access_unit.len());
        Ok(())
    }

    pub(crate) async fn send_h264_access_unit(
        &mut self,
        writer: &SharedRtspWriter,
        access_unit: &H264AccessUnit,
        rtp: &mut RtpState,
    ) -> RtspResult<()> {
        let mut slot = writer.lock().await;
        let mut socket = slot.take().ok_or("rtsp writer is closed")?;
        self.packet.clear();
        let mut nals = access_unit.nals();
        while let Some(nal) = nals.next() {
            self.send_h264_nal(&mut socket, nal, nals.len() == 0, rtp)
                .await?;
        }
        self.flush_h264_packets(&mut socket).await?;
        *slot = Some(socket);
        Ok(())
    }

    async fn send_h264_nal(
        &mut self,
        writer: &mut OwnedWriteHalf,
        nal: &[u8],
        marker_on_last_packet: bool,
        rtp: &mut RtpState,
    ) -> RtspResult<()> {
        if nal.len() <= RTP_MAX_PAYLOAD_BYTES {
            self.flush_h264_batch_if_full(writer, nal.len()).await?;
            self.push_rtp_interleaved_header(
                nal.len(),
                RTP_VIDEO_PAYLOAD_TYPE,
                marker_on_last_packet,
                rtp.sequence,
                rtp.timestamp,
                RTP_VIDEO_SSRC,
            );
            self.packet.extend_from_slice(nal);
            rtp.record_packet(nal.len());
            return Ok(());
        }

        let nal_header = nal[0];
        let nal_type = nal_header & 0x1f;
        let fu_indicator = (nal_header & 0xe0) | 28;
        let max_chunk = RTP_MAX_PAYLOAD_BYTES - 2;
        let mut offset = 1usize;

        while offset < nal.len() {
            let end = (offset + max_chunk).min(nal.len());
            let start = offset == 1;
            let last = end == nal.len();
            let mut fu_header = nal_type;
            if start {
                fu_header |= 0x80;
            }
            if last {
                fu_header |= 0x40;
            }

            self.flush_h264_batch_if_full(writer, 2 + end - offset)
                .await?;
            self.push_rtp_interleaved_header(
                2 + end - offset,
                RTP_VIDEO_PAYLOAD_TYPE,
                marker_on_last_packet && last,
                rtp.sequence,
                rtp.timestamp,
                RTP_VIDEO_SSRC,
            );
            self.packet.push(fu_indicator);
            self.packet.push(fu_header);
            self.packet.extend_from_slice(&nal[offset..end]);
            rtp.record_packet(2 + end - offset);
            offset = end;
        }

        Ok(())
    }

    async fn flush_h264_batch_if_full(
        &mut self,
        writer: &mut OwnedWriteHalf,
        payload_len: usize,
    ) -> RtspResult<()> {
        if !self.packet.is_empty()
            && self.packet.len() + 4 + 12 + payload_len > RTP_TCP_WRITE_BATCH_BYTES
        {
            self.flush_h264_packets(writer).await?;
        }
        Ok(())
    }

    async fn flush_h264_packets(&mut self, writer: &mut OwnedWriteHalf) -> RtspResult<()> {
        if !self.packet.is_empty() {
            writer.write_all(&self.packet).await?;
            self.packet.clear();
        }
        Ok(())
    }

    async fn send_sender_report(
        &mut self,
        writer: &SharedRtspWriter,
        ssrc: u32,
        media_time: RtcpMediaTime,
        clock_rate: u32,
        rtp: &RtpState,
        cname: &str,
    ) -> RtspResult<()> {
        let now = StdInstant::now();
        let ntp = ntp_timestamp(SystemTime::now());
        let rtp_timestamp = media_time.timestamp_at(now, clock_rate);
        build_rtcp_sender_report(
            &mut self.packet,
            self.channel.saturating_add(1),
            ssrc,
            ntp,
            rtp_timestamp,
            rtp,
            cname,
        );
        let mut slot = writer.lock().await;
        let mut socket = slot.take().ok_or("rtsp writer is closed")?;
        socket.write_all(&self.packet).await?;
        *slot = Some(socket);
        Ok(())
    }

    fn push_rtp_interleaved_header(
        &mut self,
        payload_len: usize,
        payload_type: u8,
        marker: bool,
        sequence: u16,
        timestamp: u32,
        ssrc: u32,
    ) {
        let packet_len = 12 + payload_len;
        self.packet.push(b'$');
        self.packet.push(self.channel);
        self.packet
            .extend_from_slice(&(packet_len as u16).to_be_bytes());
        self.packet.push(0x80);
        self.packet
            .push((if marker { 0x80 } else { 0 }) | payload_type);
        self.packet.extend_from_slice(&sequence.to_be_bytes());
        self.packet.extend_from_slice(&timestamp.to_be_bytes());
        self.packet.extend_from_slice(&ssrc.to_be_bytes());
    }
}

fn ntp_timestamp(now: SystemTime) -> (u32, u32) {
    let elapsed = now.duration_since(UNIX_EPOCH).unwrap_or_default();
    let seconds = elapsed.as_secs().wrapping_add(NTP_UNIX_EPOCH_OFFSET) as u32;
    let fraction = ((elapsed.subsec_nanos() as u64) << 32) / 1_000_000_000;
    (seconds, fraction as u32)
}

pub(crate) fn build_rtcp_sender_report(
    packet: &mut Vec<u8>,
    channel: u8,
    ssrc: u32,
    ntp: (u32, u32),
    rtp_timestamp: u32,
    rtp: &RtpState,
    cname: &str,
) {
    packet.clear();
    packet.extend_from_slice(&[b'$', channel, 0, 0]);

    packet.extend_from_slice(&[0x80, RTCP_SENDER_REPORT, 0, 6]);
    packet.extend_from_slice(&ssrc.to_be_bytes());
    packet.extend_from_slice(&ntp.0.to_be_bytes());
    packet.extend_from_slice(&ntp.1.to_be_bytes());
    packet.extend_from_slice(&rtp_timestamp.to_be_bytes());
    packet.extend_from_slice(&rtp.packet_count.to_be_bytes());
    packet.extend_from_slice(&rtp.octet_count.to_be_bytes());

    let sdes_start = packet.len();
    packet.extend_from_slice(&[0x81, RTCP_SOURCE_DESCRIPTION, 0, 0]);
    packet.extend_from_slice(&ssrc.to_be_bytes());
    let cname = &cname.as_bytes()[..cname.len().min(u8::MAX as usize)];
    packet.extend_from_slice(&[1, cname.len() as u8]);
    packet.extend_from_slice(cname);
    packet.push(0);
    while !(packet.len() - 4).is_multiple_of(4) {
        packet.push(0);
    }

    let sdes_words = ((packet.len() - sdes_start) / 4 - 1) as u16;
    packet[sdes_start + 2..sdes_start + 4].copy_from_slice(&sdes_words.to_be_bytes());
    let interleaved_len = (packet.len() - 4) as u16;
    packet[2..4].copy_from_slice(&interleaved_len.to_be_bytes());
}

pub(crate) fn rtsp_sdp(video_fmtp: Option<&str>) -> String {
    let mut sdp = String::with_capacity(512 + video_fmtp.map_or(0, str::len));
    let _ = write!(
        sdp,
        "v=0\r\n\
         o=- 0 0 IN IP4 127.0.0.1\r\n\
         s=VRCast\r\n\
         c=IN IP4 0.0.0.0\r\n\
         t=0 0\r\n\
         a=range:npt=now-\r\n\
         a=control:*\r\n"
    );
    if let Some(video_fmtp) = video_fmtp {
        let _ = write!(
            sdp,
            "m=video 0 RTP/AVP {RTP_VIDEO_PAYLOAD_TYPE}\r\n\
             a=control:trackID=0\r\n\
             a=rtpmap:{RTP_VIDEO_PAYLOAD_TYPE} H264/{H264_CLOCK_RATE}\r\n\
             a=fmtp:{RTP_VIDEO_PAYLOAD_TYPE} {video_fmtp}\r\n"
        );
    }
    let audio_track_id = usize::from(video_fmtp.is_some());
    let _ = write!(
        sdp,
        "m=audio 0 RTP/AVP {RTP_AUDIO_PAYLOAD_TYPE}\r\n\
         a=control:trackID={audio_track_id}\r\n\
         a=rtpmap:{RTP_AUDIO_PAYLOAD_TYPE} mpeg4-generic/{AAC_SAMPLE_RATE}/{AAC_CHANNELS}\r\n\
         a=fmtp:{RTP_AUDIO_PAYLOAD_TYPE} config={AAC_AUDIO_SPECIFIC_CONFIG}; indexdeltalength=3; indexlength=3; mode=AAC-hbr; profile-level-id=1; sizelength=13; streamtype=5\r\n"
    );
    sdp
}

fn rtsp_content_base(uri: &str) -> String {
    let mut base = uri
        .split(['?', '#'])
        .next()
        .filter(|value| !value.is_empty())
        .unwrap_or(uri)
        .to_owned();
    if !base.ends_with('/') {
        base.push('/');
    }
    base
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct RtspTarget<'a> {
    pub(crate) key: &'a str,
    pub(crate) audio_only: bool,
    pub(crate) track: Option<usize>,
}

pub(crate) fn parse_rtsp_target(uri: &str) -> Option<RtspTarget<'_>> {
    let uri = uri.split(['?', '#']).next()?;
    let path = if let Some((_, rest)) = uri.split_once("://") {
        let slash = rest.find('/')?;
        &rest[slash..]
    } else {
        uri
    };

    let mut parts = path.trim_matches('/').split('/');
    let key = parts.next().filter(|key| valid_hash(key))?;
    let mut next = parts.next();
    let audio_only = next == Some("audio");
    if audio_only {
        next = parts.next();
    }
    let track = match next {
        Some("trackID=0") => Some(0),
        Some("trackID=1") => Some(1),
        None => None,
        _ => return None,
    };
    if parts.next().is_some() {
        return None;
    }
    Some(RtspTarget {
        key,
        audio_only,
        track,
    })
}

pub(crate) fn key_from_rtsp_uri(uri: &str) -> Option<&str> {
    parse_rtsp_target(uri).map(|target| target.key)
}

pub(crate) fn rtsp_rtp_info(uri: &str, session: &RtspSession) -> String {
    let base = rtsp_content_base(uri);
    let base = base.trim_end_matches('/');
    let mut out = String::with_capacity(128);
    if session.video_setup {
        let _ = write!(
            out,
            "url={base}/trackID=0;seq={};rtptime={}",
            session.video_rtp.sequence, session.video_rtp.timestamp
        );
    }
    if session.audio_setup {
        if !out.is_empty() {
            out.push(',');
        }
        let track_id = usize::from(session.video_advertised);
        let _ = write!(
            out,
            "url={base}/trackID={track_id};seq={};rtptime={}",
            session.audio_rtp.sequence, session.audio_rtp.timestamp
        );
    }
    out
}

fn parse_interleaved_channel(transport: &str) -> Option<u8> {
    let lower = transport.to_ascii_lowercase();
    let value = lower.split("interleaved=").nth(1)?;
    value.split(['-', ';']).next()?.trim().parse().ok()
}

pub(crate) fn select_rtsp_interleaved_channel(
    session: &RtspSession,
    track: RtspTrack,
    requested: Option<u8>,
) -> u8 {
    let preferred = requested.unwrap_or(match track {
        RtspTrack::Audio if session.video_advertised => 2,
        RtspTrack::Audio => 0,
        RtspTrack::Video => 0,
    });
    if rtsp_interleaved_channel_available(session, track, preferred) {
        return preferred;
    }

    for channel in (0..=252).step_by(2) {
        if rtsp_interleaved_channel_available(session, track, channel) {
            return channel;
        }
    }
    preferred
}

fn rtsp_interleaved_channel_available(
    session: &RtspSession,
    track: RtspTrack,
    candidate: u8,
) -> bool {
    if candidate == u8::MAX {
        return false;
    }
    match track {
        RtspTrack::Audio => {
            !session.video_setup || !rtsp_channel_pairs_overlap(candidate, session.video_channel)
        }
        RtspTrack::Video => {
            !session.audio_setup || !rtsp_channel_pairs_overlap(candidate, session.audio_channel)
        }
    }
}

fn rtsp_channel_pairs_overlap(left: u8, right: u8) -> bool {
    let left = left as u16;
    let right = right as u16;
    left <= right + 1 && right <= left + 1
}

async fn video_description(
    state: &AppState,
    key: &str,
    audio_only: bool,
) -> Result<(Option<Arc<str>>, usize), ()> {
    if let Some(c) = &state.cluster
        && let Some(description) = c.description(key, audio_only).await?
    {
        return Ok(description);
    }
    let channel = state
        .channels
        .read()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .get(key)
        .cloned();
    let Some(channel) = channel else {
        return Ok((None, 0));
    };
    let epoch = channel.generation.load(Ordering::Acquire);
    if audio_only || channel.mode() != Some(StreamMode::Video) {
        return Ok((None, epoch));
    }
    // Never advertise a temporary audio track or invented SPS/PPS while video starts.
    timeout(Duration::from_secs(5), async {
        loop {
            let changed = channel.configuration_changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            if channel.generation.load(Ordering::Acquire) != epoch
                || channel.mode() != Some(StreamMode::Video)
            {
                return Err(());
            }
            if let Some(fmtp) = channel.video_fmtp() {
                return Ok((Some(fmtp), epoch));
            }
            changed.await;
        }
    })
    .await
    .map_err(|_| ())?
}

#[derive(Default)]
pub(crate) struct RtspSession {
    pub(crate) cluster_view: Option<super::cluster::Lease>,
    pub(crate) id: Option<String>,
    pub(crate) key: Option<String>,
    pub(crate) audio_rx: Option<broadcast::Receiver<AudioMessage>>,
    pub(crate) _listener_ip_guard: Option<ListenerIpGuard>,
    pub(crate) guard: Option<ListenerGuard>,
    pub(crate) media_rtp_task: MediaTaskGuard,
    pub(crate) audio_setup: bool,
    pub(crate) video_setup: bool,
    pub(crate) audio_channel: u8,
    pub(crate) video_channel: u8,
    pub(crate) audio_rtp: RtpState,
    pub(crate) video_rtp: RtpState,
    pub(crate) audio_only: bool,
    pub(crate) video_advertised: bool,
    pub(crate) described_epoch: usize,
}

impl RtspSession {
    fn stop(&mut self) {
        self.media_rtp_task.stop();
    }
}

#[derive(Default)]
pub(crate) struct MediaTaskGuard(Option<JoinHandle<()>>);

impl MediaTaskGuard {
    fn is_none(&self) -> bool {
        self.0.is_none()
    }

    fn start(&mut self, task: JoinHandle<()>) {
        self.stop();
        self.0 = Some(task);
    }

    async fn wait(&mut self) -> Result<(), tokio::task::JoinError> {
        let Some(task) = self.0.as_mut() else {
            return pending().await;
        };
        let result = task.await;
        self.0 = None;
        result
    }

    fn stop(&mut self) {
        if let Some(task) = self.0.take() {
            task.abort();
        }
    }
}

impl Drop for MediaTaskGuard {
    fn drop(&mut self) {
        self.stop();
    }
}

#[derive(Clone, Copy, Default)]
pub(crate) struct RtpState {
    pub(crate) sequence: u16,
    pub(crate) timestamp: u32,
    pub(crate) packet_count: u32,
    pub(crate) octet_count: u32,
}

impl RtpState {
    pub(crate) fn advance_by(&mut self, timestamp_delta: u32, payload_bytes: usize) {
        self.timestamp = self.timestamp.wrapping_add(timestamp_delta);
        self.record_packet(payload_bytes);
    }

    fn record_packet(&mut self, payload_bytes: usize) {
        self.sequence = self.sequence.wrapping_add(1);
        self.packet_count = self.packet_count.wrapping_add(1);
        self.octet_count = self.octet_count.wrapping_add(payload_bytes as u32);
    }
}

pub(crate) struct RtpClock {
    started_at: TokioInstant,
    base_timestamp: u32,
    clock_rate: u32,
}

#[derive(Default)]
pub(crate) struct RtpMediaTimeline {
    epoch: usize,
    anchor: Option<RtpMediaAnchor>,
}

#[derive(Clone, Copy)]
struct RtpMediaAnchor {
    source_timestamp: u64,
    play_timestamp: i64,
}

impl RtpMediaTimeline {
    pub(crate) fn map(&mut self, epoch: usize, source_timestamp: u64, clock: &RtpClock) -> u32 {
        if self.epoch != epoch {
            self.epoch = epoch;
            self.anchor = None;
        }

        let anchor = *self.anchor.get_or_insert_with(|| RtpMediaAnchor {
            source_timestamp,
            play_timestamp: clock.media_timestamp(),
        });
        let media_delta = if source_timestamp >= anchor.source_timestamp {
            (source_timestamp - anchor.source_timestamp).min(i64::MAX as u64) as i64
        } else {
            -((anchor.source_timestamp - source_timestamp).min(i64::MAX as u64) as i64)
        };
        let play_timestamp = anchor.play_timestamp.saturating_add(media_delta);
        if media_delta >= MEDIA_TIMELINE_REANCHOR_TICKS {
            self.anchor = Some(RtpMediaAnchor {
                source_timestamp,
                play_timestamp,
            });
        }
        clock.timestamp_at(play_timestamp)
    }
}

impl RtpClock {
    pub(crate) fn new(base_timestamp: u32, clock_rate: u32, started_at: TokioInstant) -> Self {
        Self {
            started_at,
            base_timestamp,
            clock_rate,
        }
    }

    fn media_timestamp(&self) -> i64 {
        (self.started_at.elapsed().as_nanos() * MEDIA_CLOCK_RATE as u128 / 1_000_000_000) as i64
    }

    fn timestamp_at(&self, media_timestamp: i64) -> u32 {
        let media_ticks =
            media_timestamp.saturating_mul(self.clock_rate as i64) / MEDIA_CLOCK_RATE as i64;
        self.base_timestamp.wrapping_add(media_ticks as u32)
    }
}

pub(crate) struct RtspRequest {
    pub(crate) method: String,
    pub(crate) uri: String,
    headers: Vec<(String, String)>,
}

impl RtspRequest {
    pub(crate) fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(header_name, _)| header_name.eq_ignore_ascii_case(name))
            .map(|(_, value)| value.as_str())
    }
}

struct RtspHeadersForLog<'a>(&'a [(String, String)]);

impl fmt::Debug for RtspHeadersForLog<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut headers = formatter.debug_map();
        for (name, value) in self.0 {
            if matches!(
                name.as_str(),
                "authorization"
                    | "proxy-authorization"
                    | "cookie"
                    | "set-cookie"
                    | "content-base"
                    | "content-location"
                    | "location"
                    | "referer"
            ) {
                headers.entry(name, &"[redacted]");
            } else {
                headers.entry(name, value);
            }
        }
        headers.finish()
    }
}

pub(crate) struct ListenerGuard {
    state: Arc<AppState>,
    key: String,
    channel: Arc<Channel>,
    mode: StreamMode,
}

impl Drop for ListenerGuard {
    fn drop(&mut self) {
        self.channel.listeners.fetch_sub(1, Ordering::AcqRel);
        self.state.active_listeners.fetch_sub(1, Ordering::AcqRel);
        self.state
            .listeners
            .counter(self.mode)
            .fetch_sub(1, Ordering::AcqRel);
        cleanup_channel(&self.state, &self.key, &self.channel);
    }
}
