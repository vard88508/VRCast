use super::config::{
    DEFAULT_VIDEO_INGEST_BURST_SECS, DEFAULT_VIDEO_QUALITIES, H264_DEFAULT_MAX_ACCESS_UNIT_BYTES,
    H264_HARD_MAX_ACCESS_UNIT_BYTES, parse_redirect_url, parse_video_qualities,
};
use super::limits::{
    TokenBucket, try_acquire_connection, try_acquire_listener_ip, try_acquire_streamer_ip,
};
use super::media::{
    H264AccessUnit, StreamerMediaFrame, VideoFrame, parse_streamer_media_frame,
    validate_aac_access_unit,
};
use super::rtsp::{
    RtpPacketWriter, RtpState, RtspInput, RtspSession, build_rtcp_sender_report, parse_rtsp_target,
    read_rtsp_input, rtsp_rtp_info, select_rtsp_interleaved_channel, with_write_timeout,
};
use super::timing::{IngestClock, PlaybackClock, Track};
use super::websocket::{is_websocket_disconnect_noise, parse_stream_start};
use super::*;
use bytes::Bytes;
use std::time::Instant;
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    time::Instant as TokioInstant,
};

const TEST_VIDEO_FMTP: &str =
    "packetization-mode=1; profile-level-id=42e01f; sprop-parameter-sets=Z0LgHw==,aM48gA==";

type TestSocket = BufReader<tokio::net::TcpStream>;

mod cluster_mode;

struct ConfigTestDir(PathBuf);

impl ConfigTestDir {
    fn new() -> Self {
        static NEXT_ID: AtomicUsize = AtomicUsize::new(0);
        let path = std::env::temp_dir().join(format!(
            "vrcast-config-{}-{}-{}",
            process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos(),
            NEXT_ID.fetch_add(1, Ordering::Relaxed),
        ));
        fs::create_dir(&path).unwrap();
        Self(path)
    }
}

impl Drop for ConfigTestDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[test]
fn config_layers_files_then_environment_without_mutating_environment() {
    let directory = ConfigTestDir::new();
    let previous_name = std::env::var_os("SERVER_NAME");
    let load = || Config::from_sources(&directory.0, []).unwrap();
    let defaults = load();
    assert_eq!(defaults.server_name, "Self-Hosted Instance");
    assert_eq!(defaults.max_http_requests_per_ip_per_minute, 60);
    assert_eq!(
        defaults.video_qualities,
        parse_video_qualities(DEFAULT_VIDEO_QUALITIES).unwrap()
    );

    fs::write(
        directory.0.join("VRCast.conf"),
        concat!(
            "SERVER_NAME=Config server\n",
            "SERVER_DESCRIPTION=Shared configuration\n",
            "PASSWORD=secret\n",
            "VIDEO=false\n",
            "RUST_LOG=debug\n",
            "MAX_CONNECTIONS=90\n",
            "MAX_HTTP_REQUESTS_PER_IP_PER_MINUTE=23\n",
            "AVAILABLE_VIDEO_QUALITY=1440x1080*60/6000\n",
        ),
    )
    .unwrap();
    let conf = load();
    assert_eq!(conf.server_name, "Config server");
    assert!(conf.video_qualities.is_empty());
    assert_eq!(conf.log_filter, "debug");
    assert_eq!(conf.max_http_requests_per_ip_per_minute, 23);

    fs::write(
        directory.0.join(".env"),
        concat!(
            "SERVER_NAME=Env server\n",
            "PASSWORD=\n",
            "VIDEO=true\n",
            "MAX_CONNECTIONS=0\n",
        ),
    )
    .unwrap();
    let combined = load();
    assert_eq!(combined.server_name, "Env server");
    assert_eq!(combined.server_description, "Shared configuration");
    assert!(combined.passwords.is_empty());
    assert_eq!(combined.video_qualities[0].width, 1440);
    assert_eq!(combined.max_connections, 0);

    let config = Config::from_sources(
        &directory.0,
        [
            ("SERVER_NAME".into(), "Process server".into()),
            ("RUST_LOG".into(), "trace".into()),
        ],
    )
    .unwrap();
    assert_eq!(config.server_name, "Process server");
    assert_eq!(config.log_filter, "trace");
    assert_eq!(config.server_description, combined.server_description);
    assert_eq!(std::env::var_os("SERVER_NAME"), previous_name);

    fs::remove_file(directory.0.join("VRCast.conf")).unwrap();
    assert_eq!(load().server_name, "Env server");
}

#[test]
fn video_preset_validation_only_applies_to_video_servers() {
    let directory = ConfigTestDir::new();
    for presets in ["", "invalid"] {
        let load = |enabled: &str| {
            Config::from_sources(
                &directory.0,
                [
                    ("VIDEO".into(), enabled.into()),
                    ("AVAILABLE_VIDEO_QUALITY".into(), presets.into()),
                ],
            )
        };
        assert!(load("false").unwrap().video_qualities.is_empty());
        assert!(load("true").is_err());
    }
}

#[tokio::test]
async fn info_advertises_only_configured_video_qp_overrides() {
    use serde_json::json;
    let dir = ConfigTestDir::new();
    let load = |video: &str, start: &str, range: &str| {
        Config::from_sources(
            &dir.0,
            [
                ("VIDEO".into(), video.into()),
                ("VIDEO_QP_START".into(), start.into()),
                ("VIDEO_QP_RANGE".into(), range.into()),
            ],
        )
    };
    for (video, start, range, expected) in [
        ("true", "", "", None),
        ("true", "0", "", Some(json!({"start": 0}))),
        ("true", "", "40-51", Some(json!({"range": [40,51]}))),
        (
            "true",
            "26",
            "22-44",
            Some(json!({"start": 26, "range": [22,44]})),
        ),
        (
            "true",
            "51",
            "51-51",
            Some(json!({"start": 51, "range": [51,51]})),
        ),
        ("false", "invalid", "invalid", None),
    ] {
        let (addr, server) = test_http_server(test_state(load(video, start, range).unwrap())).await;
        let (headers, body) = http_get(addr, "/info").await;
        assert!(headers.starts_with("HTTP/1.1 200"));
        let info: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(info.get("video_qp"), expected.as_ref());
        server.abort();
    }
    for (start, range) in [
        ("-1", ""),
        ("52", ""),
        ("2.5", ""),
        ("", "8"),
        ("", "51-18"),
        ("", "18-52"),
        ("17", "18-40"),
    ] {
        assert!(load("true", start, range).is_err(), "{start} / {range}");
    }
}

#[test]
fn config_accepts_example_quotes_comments_crlf_and_utf8_bom() {
    let directory = ConfigTestDir::new();
    fs::write(
        directory.0.join("VRCast.conf"),
        include_str!("../.env.example"),
    )
    .unwrap();
    let config = Config::from_sources(&directory.0, []).unwrap();
    assert_eq!(config.server_name, "Self-Hosted Instance");
    assert_eq!(config.channel_buffer, 128);
    assert_eq!(config.max_h264_frame_bytes, 1_048_576);
    assert_eq!(config.video_ingest_burst_secs, 12);

    fs::write(
        directory.0.join(".env"),
        concat!(
            "\u{feff}# Local overrides\r\n",
            "SERVER_NAME=\"Vard's server\"\r\n",
            "PASSWORD='p#$$word'\r\n",
            "TLS_CERT_PATH=none\r\n",
            "TLS_KEY_PATH=\r\n",
        ),
    )
    .unwrap();
    let config = Config::from_sources(&directory.0, []).unwrap();
    assert_eq!(config.server_name, "Vard's server");
    assert_eq!(config.passwords, ["p#$$word"]);
    assert!(config.tls_cert_path.is_none());
    assert!(config.tls_key_path.is_none());

    fs::write(
        directory.0.join(".env"),
        concat!(
            "SERVER_NAME=Vard's Server\n",
            "PASSWORD=p#$$word=a\n",
            "TLS_CERT_PATH=C:\\certs\\fullchain.pem\n",
            "SERVER_DESCRIPTION=\u{65e5}\u{672c}\u{8a9e}\n",
        ),
    )
    .unwrap();
    let config = Config::from_sources(&directory.0, []).unwrap();
    assert_eq!(config.server_name, "Vard's Server");
    assert_eq!(config.passwords, ["p#$$word=a"]);
    assert_eq!(
        config.tls_cert_path.as_deref(),
        Some(r"C:\certs\fullchain.pem")
    );
    assert_eq!(config.server_description, "\u{65e5}\u{672c}\u{8a9e}");
}

#[test]
fn config_rejects_broken_files_without_exposing_their_contents() {
    let directory = ConfigTestDir::new();
    for name in ["VRCast.conf", ".env"] {
        let path = directory.0.join(name);
        for contents in [
            "PASSWORD=\"private-secret",
            "PASSWORD='private-secret",
            "private-secret",
            "BAD KEY=private-secret",
        ] {
            fs::write(&path, contents).unwrap();
            let error = Config::from_sources(&directory.0, [])
                .err()
                .unwrap()
                .to_string();
            assert!(error.contains(name));
            assert!(error.contains("line 1"));
            assert!(!error.contains("private-secret"));
        }
        fs::remove_file(&path).unwrap();

        fs::create_dir(&path).unwrap();
        let error = Config::from_sources(&directory.0, [])
            .err()
            .unwrap()
            .to_string();
        assert!(error.contains("cannot read"));
        assert!(error.contains(name));
        fs::remove_dir(&path).unwrap();
    }
}

#[test]
fn config_validates_merged_limits_addresses_and_tls_pair() {
    let directory = ConfigTestDir::new();
    for (key, value) in [
        ("MAX_H264_FRAME_BYTES", "0"),
        ("MAX_H264_FRAME_BYTES", "8388609"),
        ("VIDEO_INGEST_BURST_SECS", "61"),
        ("VIDEO_INGEST_BURST_SECS", "invalid"),
        ("TLS_KEY_PATH", "none"),
        ("BIND_ADDR", "invalid"),
        ("TRUST_LOOPBACK_PROXY", "true"),
        ("ROOT_REDIRECT_URL", "javascript:alert(1)"),
        ("AVAILABLE_VIDEO_QUALITY", "invalid"),
    ] {
        assert!(
            Config::from_sources(&directory.0, [(key.into(), value.into())]).is_err(),
            "{key}"
        );
    }
}

async fn send_ws(socket: &mut TestSocket, opcode: u8, payload: &[u8]) {
    assert!(payload.len() < 126);
    let mut frame = vec![0x80 | opcode, 0x80 | payload.len() as u8, 0, 0, 0, 0];
    frame.extend_from_slice(payload);
    socket.get_mut().write_all(&frame).await.unwrap();
}

async fn recv_ws(socket: &mut TestSocket) -> (u8, Vec<u8>) {
    tokio::time::timeout(Duration::from_secs(5), async {
        let mut header = [0; 2];
        socket.read_exact(&mut header).await.unwrap();
        assert_eq!(header[1] & 0x80, 0);
        let length = match header[1] {
            126 => socket.read_u16().await.unwrap() as usize,
            127 => panic!("unexpected large server message"),
            length => length as usize,
        };
        let mut body = vec![0; length];
        socket.read_exact(&mut body).await.unwrap();
        (header[0] & 0xf, body)
    })
    .await
    .unwrap()
}

async fn start_test_stream(socket: &mut TestSocket, config: &str) -> serde_json::Value {
    send_ws(socket, 1, config.as_bytes()).await;
    let (opcode, body) = recv_ws(socket).await;
    assert_eq!(opcode, 1, "{}", String::from_utf8_lossy(&body));
    let ready: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(ready["type"], "ready");
    ready
}

async fn expect_duplicate_publisher(address: SocketAddr, code: &str) {
    let (status, mut socket) = test_stream_connect(address, code, "").await;
    assert!(status.starts_with("HTTP/1.1 101"), "{status}");
    send_ws(&mut socket, 1, br#"{"mode":"audio"}"#).await;
    let (opcode, body) = recv_ws(&mut socket).await;
    assert_eq!(opcode, 8);
    assert_eq!(&body[..2], &4409_u16.to_be_bytes());
    assert_eq!(&body[2..], b"A stream with this ID is already active.");
    send_ws(&mut socket, 8, &body).await;
}

async fn http_get(address: SocketAddr, path: &str) -> (String, String) {
    http_request(address, "GET", path, "").await
}

async fn http_request(
    address: SocketAddr,
    method: &str,
    path: &str,
    headers: &str,
) -> (String, String) {
    let mut socket = tokio::net::TcpStream::connect(address).await.unwrap();
    socket
        .write_all(
            format!(
                "{method} {path} HTTP/1.1\r\nHost: {address}\r\n{headers}Connection: close\r\n\r\n"
            )
            .as_bytes(),
        )
        .await
        .unwrap();
    let mut response = String::new();
    tokio::time::timeout(Duration::from_secs(5), socket.read_to_string(&mut response))
        .await
        .unwrap()
        .unwrap();
    let (headers, body) = response.split_once("\r\n\r\n").unwrap();
    (headers.to_owned(), body.to_owned())
}

#[test]
fn stream_configuration_is_explicit_and_validated() {
    let mut config = test_config();
    assert_eq!(
        parse_stream_start(r#"{"mode":"audio"}"#, &config).unwrap(),
        (StreamMode::Audio, None)
    );
    assert_eq!(
        parse_stream_start(
            r#"{"mode":"video","video_quality":"1280x720*30/2000"}"#,
            &config
        )
        .unwrap(),
        (StreamMode::Video, Some(config.video_qualities[0]))
    );
    for invalid in [
        "video_start",
        "{}",
        r#"{"mode":"other"}"#,
        r#"{"mode":"video"}"#,
        r#"{"mode":"audio","video_quality":"1280x720*30/2000"}"#,
        r#"{"mode":"video","video_quality":"1280x720*30/9000"}"#,
        r#"{"mode":"audio","extra":true}"#,
    ] {
        assert!(parse_stream_start(invalid, &config).is_err(), "{invalid}");
    }
    assert!(parse_stream_start(&" ".repeat(513), &config).is_err());
    config.video_qualities.clear();
    assert!(
        parse_stream_start(
            r#"{"mode":"video","video_quality":"1280x720*30/2000"}"#,
            &config
        )
        .is_err()
    );
    assert!(parse_stream_start(r#"{"mode":"audio"}"#, &config).is_ok());
}

#[tokio::test]
async fn http_info_reports_configured_tracks_and_mode_counters() {
    for video in [false, true] {
        let mut config = test_config();
        if !video {
            config.video_qualities.clear();
        }
        config.server_name = "A \"quoted\" server".into();
        let state = test_state(config);
        state.streams.audio.store(2, Ordering::Release);
        state.streams.video.store(3, Ordering::Release);
        state.listeners.audio.store(4, Ordering::Release);
        state.listeners.video.store(5, Ordering::Release);
        let (address, server) = test_http_server(state).await;
        let (headers, body) = http_get(address, "/info").await;
        assert!(headers.starts_with("HTTP/1.1 200"));
        let info: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(info["version"], env!("CARGO_PKG_VERSION"));
        assert_eq!(info["name"], "A \"quoted\" server");
        assert_eq!(info["audio_streams"], 2);
        assert_eq!(info["video_streams"], 3);
        assert_eq!(info["audio_listeners"], 4);
        assert_eq!(info["video_listeners"], 5);
        assert_eq!(info["video"], video);
        for key in [
            "official_public",
            "active_streamers",
            "active_streams",
            "active_listeners",
            "active_connections",
            "policies_link",
            "report_abuse_link",
            "estimated_egress_kbps",
        ] {
            assert!(info.get(key).is_none());
        }
        if video {
            assert_eq!(info["video_qualities"][0], "1280x720*30/2000");
        } else {
            assert_eq!(info["video_qualities"], serde_json::json!([]));
        }
        assert_eq!(http_get(address, "/status").await.1, "ok\n");
        for path in ["/", "/anything", "/stats", "/healthz", "/ingest"] {
            let (headers, _) = http_get(address, path).await;
            assert!(headers.starts_with("HTTP/1.1 302"), "{path}");
            assert!(headers.contains("location: https://vrcast.net"));
        }
        server.abort();
    }
}

#[test]
fn playback_base_uses_the_api_host_but_not_its_port() {
    let mut config = test_config();
    config.rtsp_bind_addr = "0.0.0.0:8554".parse().unwrap();
    let mut headers = HeaderMap::new();
    let uri: Uri = "https://eu.example:8443/info".parse().unwrap();
    assert_eq!(
        public_rtsp_base(&config, &uri, &headers),
        "rtspt://eu.example:8554"
    );
    headers.insert(HOST, HeaderValue::from_static("[2001:db8::1]:8080"));
    assert_eq!(
        public_rtsp_base(&config, &uri, &headers),
        "rtspt://eu.example:8554"
    );

    let path = Uri::from_static("/info");
    assert_eq!(
        public_rtsp_base(&config, &path, &headers),
        "rtspt://[2001:db8::1]:8554"
    );
    config.rtsp_bind_addr.set_port(554);
    headers.insert(HOST, HeaderValue::from_static("127.0.0.1:8080"));
    assert_eq!(
        public_rtsp_base(&config, &path, &headers),
        "rtspt://127.0.0.1"
    );

    config.rtsp_public_base = Some("rtspt://play.example:9554/live".into());
    assert_eq!(
        public_rtsp_base(&config, &uri, &headers),
        "rtspt://play.example:9554/live"
    );
}

#[tokio::test]
async fn private_server_info_requires_a_password_before_returning_metadata() {
    let mut config = test_config();
    config.passwords = vec!["first".into(), "sëcret:two".into()];
    config.allowed_origins = vec!["https://vrcast.net".into()];
    let (address, task) = test_http_server(test_state(config)).await;
    let origin = "Origin: https://vrcast.net\r\n";
    let header = |password: &str| {
        format!(
            "{origin}Authorization: Basic {}\r\n",
            STANDARD.encode(format!(":{password}"))
        )
    };
    for auth in [
        origin.to_string(),
        header("wrong"),
        format!("{origin}Authorization: Basic ???\r\n"),
    ] {
        let (headers, body) = http_request(address, "GET", "/info?password=first", &auth).await;
        assert!(headers.starts_with("HTTP/1.1 401"));
        assert!(headers.contains("cache-control: no-store"));
        assert!(headers.contains("access-control-allow-origin: https://vrcast.net"));
        assert_eq!(body, "invalid server password\n");
    }
    assert!(
        http_request(address, "HEAD", "/info", origin)
            .await
            .0
            .starts_with("HTTP/1.1 401")
    );
    let preflight = format!(
        "{origin}Access-Control-Request-Method: GET\r\nAccess-Control-Request-Headers: authorization\r\n"
    );
    let (headers, body) = http_request(address, "OPTIONS", "/info", &preflight).await;
    assert!(headers.starts_with("HTTP/1.1 204"));
    assert!(headers.contains("access-control-allow-headers: Authorization"));
    assert!(body.is_empty());
    let (headers, _) = http_request(
        address,
        "OPTIONS",
        "/info",
        "Origin: https://other.example\r\n",
    )
    .await;
    assert!(!headers.contains("access-control-allow-origin"));
    for password in ["first", "sëcret:two"] {
        let (headers, body) = http_request(address, "GET", "/info", &header(password)).await;
        assert!(headers.starts_with("HTTP/1.1 200"));
        assert!(serde_json::from_str::<serde_json::Value>(&body).unwrap()["name"].is_string());
    }
    task.abort();
}

#[tokio::test]
async fn http_rate_limit_covers_unknown_paths_and_invalid_upgrades() {
    let mut config = test_config();
    config.max_http_requests_per_ip_per_minute = 2;
    let (address, server) = test_http_server(test_state(config)).await;
    assert!(
        http_get(address, "/unknown")
            .await
            .0
            .starts_with("HTTP/1.1 302")
    );
    assert!(
        http_get(address, "/status")
            .await
            .0
            .starts_with("HTTP/1.1 200")
    );
    for path in ["/status", "/stream?code=bad", "/another-unknown"] {
        assert!(http_get(address, path).await.0.starts_with("HTTP/1.1 429"));
    }
    server.abort();
}

#[tokio::test]
async fn loopback_proxy_keeps_http_and_streamer_ip_limits_separate() {
    for (trusted, different_ip_status) in [(true, "101"), (false, "429")] {
        let mut config = test_config();
        config.trust_loopback_proxy = trusted;
        config.max_http_requests_per_ip_per_minute = 2;
        config.max_streamers_per_ip = 1;
        config.max_streamers = 0;
        let (address, server) = test_http_server(test_state(config)).await;
        let first = "a".repeat(STREAM_CODE_BYTES);
        let second = "b".repeat(STREAM_CODE_BYTES);
        let first_ip = "X-Real-IP: 192.0.2.1\r\n";
        let other_ip = "X-Real-IP: 192.0.2.2\r\n";
        let (status, _first_socket) = test_stream_connect(address, &first, first_ip).await;
        assert!(status.starts_with("HTTP/1.1 101"));
        let (status, _) = test_stream_connect(address, &second, first_ip).await;
        assert!(status.starts_with("HTTP/1.1 429"));
        let (status, _second_socket) = test_stream_connect(address, &second, other_ip).await;
        assert!(status.starts_with(&format!("HTTP/1.1 {different_ip_status}")));
        let (status, _) = test_stream_connect(address, &second, first_ip).await;
        assert!(status.starts_with("HTTP/1.1 429"));
        server.abort();
    }
}

#[test]
fn mapped_addresses_share_an_ip_identity_without_trusting_external_headers() {
    let mut headers = HeaderMap::new();
    headers.insert("x-real-ip", HeaderValue::from_static("::ffff:192.0.2.1"));
    let ip: IpAddr = "192.0.2.1".parse().unwrap();
    let mapped_loopback = "::ffff:127.0.0.1".parse().unwrap();
    assert_eq!(http_client_ip(mapped_loopback, &headers, true), ip);
    assert_eq!(
        http_client_ip(mapped_loopback, &headers, false),
        IpAddr::from([127, 0, 0, 1])
    );
    let external = "::ffff:192.0.2.2".parse().unwrap();
    assert_eq!(
        http_client_ip(external, &headers, true),
        IpAddr::from([192, 0, 2, 2])
    );
}

#[tokio::test]
async fn stream_start_and_close_update_counts_and_release_reservation() {
    let mut config = test_config();
    config.max_h264_frame_bytes = 700_000;
    let state = test_state(config);
    let code = "a".repeat(STREAM_CODE_BYTES);
    let (address, server) = test_http_server(state.clone()).await;
    for mode in [StreamMode::Audio, StreamMode::Video] {
        let (status, mut socket) = test_stream_connect(address, &code, "").await;
        assert!(status.starts_with("HTTP/1.1 101"));
        assert_eq!(state.streams.counter(mode).load(Ordering::Acquire), 0);
        let ready = start_test_stream(
            &mut socket,
            match mode {
                StreamMode::Audio => r#"{"mode":"audio"}"#,
                StreamMode::Video => r#"{"mode":"video","video_quality":"1280x720*30/2000"}"#,
            },
        )
        .await;
        assert_eq!(
            ready
                .get("max_h264_frame_bytes")
                .map(|v| v.as_u64().unwrap()),
            (mode == StreamMode::Video).then_some(700_000)
        );
        assert_eq!(state.streams.counter(mode).load(Ordering::Acquire), 1);
        expect_duplicate_publisher(address, &code).await;
        assert_eq!(state.streams.counter(mode).load(Ordering::Acquire), 1);
        send_ws(&mut socket, 8, &1000_u16.to_be_bytes()).await;
        assert_eq!(recv_ws(&mut socket).await.0, 8);
        drop(socket);
        tokio::time::timeout(Duration::from_secs(5), async {
            while state.active_streamers.load(Ordering::Acquire) != 0
                || !state.channels.read().unwrap().is_empty()
            {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(state.streams.counter(mode).load(Ordering::Acquire), 0);
    }
    server.abort();
}

#[tokio::test]
async fn websocket_rejects_early_media_video_in_audio_mode_and_reconfiguration() {
    for (start, opcode, payload) in [
        (false, 2, vec![0, 0, 0, 0, 0, 1]),
        (true, 2, vec![1, 0, 0, 0, 0, 1]),
        (
            true,
            1,
            br#"{"mode":"video","video_quality":"1280x720*30/2000"}"#.to_vec(),
        ),
    ] {
        let state = test_state(test_config());
        let (address, server) = test_http_server(state).await;
        let (status, mut socket) =
            test_stream_connect(address, &"a".repeat(STREAM_CODE_BYTES), "").await;
        assert!(status.starts_with("HTTP/1.1 101"));
        if start {
            start_test_stream(&mut socket, r#"{"mode":"audio"}"#).await;
        }
        send_ws(&mut socket, opcode, &payload).await;
        let (opcode, body) = recv_ws(&mut socket).await;
        assert_eq!(opcode, 8);
        assert_eq!(&body[..2], &1008_u16.to_be_bytes());
        server.abort();
    }
}

#[test]
fn rtsp_audio_suffix_and_track_are_independent() {
    let id = "0123456789abcdef0123456789abcdef";
    for base in [format!("/{id}"), format!("rtspt://example.com:8554/{id}")] {
        let bare = parse_rtsp_target(&base).unwrap();
        assert_eq!(bare.key, id);
        assert!(!bare.audio_only);
        assert_eq!(bare.track, None);
        let queried = format!("{base}/trackID=0?x=1");
        let track = parse_rtsp_target(&queried).unwrap();
        assert_eq!(track.key, id);
        assert_eq!(track.track, Some(0));
        let uri = format!("{base}/audio/trackID=0");
        let audio = parse_rtsp_target(&uri).unwrap();
        assert!(audio.audio_only);
        assert_eq!(audio.track, Some(0));
        assert!(parse_rtsp_target(&format!("{base}/audio/extra")).is_none());
        assert!(parse_rtsp_target(&format!("{base}/trackID=2")).is_none());
    }
    assert!(parse_rtsp_target(&format!("/live/{id}")).is_none());
    assert!(parse_rtsp_target(&format!("/{id}{id}")).is_none());
}

async fn expect_rtsp(
    socket: &mut TestSocket,
    method: &str,
    uri: &str,
    extra: &str,
    status: u16,
) -> String {
    socket
        .get_mut()
        .write_all(format!("{method} {uri} RTSP/1.0\r\nCSeq: 1\r\n{extra}\r\n").as_bytes())
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        // Skip any already queued interleaved RTP/RTCP before the response.
        while socket.fill_buf().await.unwrap().first() == Some(&b'$') {
            read_interleaved(socket).await;
        }
        let mut headers = String::new();
        let mut length = 0;
        loop {
            let mut line = String::new();
            socket.read_line(&mut line).await.unwrap();
            assert!(!line.is_empty(), "RTSP connection closed before response");
            if line == "\r\n" {
                break;
            }
            if let Some(value) = line.to_ascii_lowercase().strip_prefix("content-length:") {
                length = value.trim().parse::<usize>().unwrap();
            }
            headers.push_str(&line);
        }
        let mut body = vec![0; length];
        socket.read_exact(&mut body).await.unwrap();
        assert!(
            headers.starts_with(&format!("RTSP/1.0 {status} ")),
            "{method} {uri}: {headers}"
        );
        if body.is_empty() {
            headers
        } else {
            String::from_utf8(body).unwrap()
        }
    })
    .await
    .unwrap()
}

async fn expect_setup(socket: &mut TestSocket, uri: &str, track: u8, status: u16) -> String {
    let channel = 2 * track;
    let transport = format!(
        "Transport: RTP/AVP/TCP;unicast;interleaved={channel}-{}\r\n",
        channel + 1
    );
    expect_rtsp(
        socket,
        "SETUP",
        &format!("{uri}/trackID={track}"),
        &transport,
        status,
    )
    .await
}

async fn test_rtsp_server(state: Arc<AppState>) -> (SocketAddr, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    (address, tokio::spawn(rtsp_server(state, listener)))
}

#[tokio::test]
async fn rtsp_control_flood_closes_only_the_offending_connection() {
    for playing in [false, true] {
        for interleaved in [false, true] {
            let state = test_state(test_config());
            let (address, server) = test_rtsp_server(state.clone()).await;
            let mut socket = BufReader::new(tokio::net::TcpStream::connect(address).await.unwrap());
            let uri = format!("rtsp://{address}/0123456789abcdef0123456789abcdef/audio");
            let mut healthy =
                BufReader::new(tokio::net::TcpStream::connect(address).await.unwrap());
            expect_rtsp(&mut healthy, "OPTIONS", &uri, "", 200).await;
            expect_rtsp(&mut socket, "OPTIONS", &uri, "", 200).await;
            if playing {
                expect_rtsp(&mut socket, "DESCRIBE", &uri, "", 200).await;
                expect_setup(&mut socket, &uri, 0, 200).await;
                expect_rtsp(&mut socket, "PLAY", &uri, "", 200).await;
            }
            let message: &[u8] = if interleaved {
                b"$\x01\x00\x08\x80\xc9\x00\x01\x00\x00\x00\x01"
            } else {
                b"OPTIONS * RTSP/1.0\r\nCSeq: 100\r\n\r\n"
            };
            let flood = message.repeat(1024);
            let result = tokio::time::timeout(Duration::from_secs(5), async {
                socket.get_mut().write_all(&flood).await?;
                socket.read_to_end(&mut Vec::new()).await
            })
            .await
            .expect("control flood was not disconnected");
            if let Err(error) = result {
                assert!(
                    matches!(
                        error.kind(),
                        std::io::ErrorKind::ConnectionReset
                            | std::io::ErrorKind::ConnectionAborted
                            | std::io::ErrorKind::BrokenPipe
                    ),
                    "{error}"
                );
            }
            tokio::time::timeout(Duration::from_secs(5), async {
                while state.active_connections.load(Ordering::Acquire) != 1 {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            assert_eq!(state.active_listeners.load(Ordering::Acquire), 0);
            assert!(state.channels.read().unwrap().is_empty());

            expect_rtsp(&mut healthy, "OPTIONS", &uri, "", 200).await;
            server.abort();
        }
    }
}

async fn read_interleaved(socket: &mut TestSocket) -> (u8, Vec<u8>) {
    tokio::time::timeout(Duration::from_secs(5), async {
        let mut header = [0; 4];
        socket.read_exact(&mut header).await.unwrap();
        assert_eq!(header[0], b'$');
        let mut body = vec![0; u16::from_be_bytes([header[2], header[3]]) as usize];
        socket.read_exact(&mut body).await.unwrap();
        (header[1], body)
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn audio_view_remains_audio_and_stays_connected_across_video_sessions() {
    let state = test_state(test_config());
    let key = "0123456789abcdef0123456789abcdef";
    let (channel, ()) = reserve_channel(&state, key, |_| ());
    let (address, server) = test_rtsp_server(state.clone()).await;
    let mut socket = BufReader::new(tokio::net::TcpStream::connect(address).await.unwrap());
    let uri = format!("rtsp://{address}/{key}/audio");
    let sdp = expect_rtsp(
        &mut socket,
        "DESCRIBE",
        &uri,
        "User-Agent: AndroidXMedia3/1.8\r\n",
        200,
    )
    .await;
    assert!(sdp.contains("\r\ns=VRCast\r\n"));
    assert!(!sdp.contains("video"));
    assert!(!sdp.contains("H264"));
    assert!(sdp.contains("m=audio 0 RTP/AVP 97\r\n"));
    assert!(sdp.contains("a=control:trackID=0\r\n"));
    assert!(!sdp.contains("trackID=1"));
    expect_setup(&mut socket, &uri, 0, 200).await;
    assert_eq!(state.listeners.audio.load(Ordering::Acquire), 1);
    assert_eq!(state.listeners.video.load(Ordering::Acquire), 0);
    assert_eq!(state.active_streamers.load(Ordering::Acquire), 0);
    expect_rtsp(&mut socket, "PLAY", &uri, "", 200).await;
    let mut previous = None;
    for live in [false, true, false, true, false] {
        advance_stream_generation(&channel);
        channel.mode.store(
            if live { StreamMode::Video as u8 } else { 0 },
            Ordering::Release,
        );
        channel.set_video_fmtp(live.then(|| Arc::from(TEST_VIDEO_FMTP)));
        wake_media_listeners(&channel);
        // Ensure the listener has entered the new generation before publishing test audio.
        expect_rtsp(&mut socket, "OPTIONS", &uri, "", 200).await;
        let feeder = tokio::spawn({
            let channel = channel.clone();
            async move {
                if live {
                    for index in 0..20 {
                        let _ = channel.audio_tx.send(AudioMessage::Frame {
                            access_unit: Bytes::from_static(AAC_SILENCE_ACCESS_UNIT),
                            media_timestamp: index
                                * AAC_SAMPLES_PER_FRAME as u64
                                * MEDIA_CLOCK_RATE as u64
                                / AAC_SAMPLE_RATE as u64,
                            published_at: Instant::now(),
                        });
                        tokio::time::sleep(Duration::from_secs_f64(
                            AAC_SAMPLES_PER_FRAME as f64 / AAC_SAMPLE_RATE as f64,
                        ))
                        .await;
                    }
                }
            }
        });
        loop {
            let (interleaved, packet) = read_interleaved(&mut socket).await;
            assert!(interleaved <= 1);
            if interleaved == 0 {
                assert_eq!(packet[1] & 0x7f, RTP_AUDIO_PAYLOAD_TYPE);
                let timestamp = u32::from_be_bytes(packet[4..8].try_into().unwrap());
                if let Some(previous) = previous {
                    assert!(timestamp.wrapping_sub(previous) < u32::MAX / 2);
                }
                previous = Some(timestamp);
                break;
            }
        }
        feeder.abort();
    }
    expect_rtsp(&mut socket, "TEARDOWN", &uri, "", 200).await;
    drop(socket);
    tokio::time::timeout(Duration::from_secs(5), async {
        while state.active_listeners.load(Ordering::Acquire) != 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(state.listeners.audio.load(Ordering::Acquire), 0);
    server.abort();
}

#[tokio::test]
async fn bare_audio_view_ends_when_video_starts() {
    let state = test_state(test_config());
    let key = "0123456789abcdef0123456789abcdef";
    let (address, server) = test_rtsp_server(state.clone()).await;
    let uri = format!("rtsp://{address}/{key}");
    let mut socket = BufReader::new(tokio::net::TcpStream::connect(address).await.unwrap());
    let sdp = expect_rtsp(&mut socket, "DESCRIBE", &uri, "", 200).await;
    assert!(!sdp.contains("m=video"));
    expect_setup(&mut socket, &uri, 0, 200).await;
    expect_rtsp(&mut socket, "PLAY", &uri, "", 200).await;
    let (channel, ()) = reserve_channel(&state, key, |channel| {
        advance_stream_generation(channel);
        channel
            .mode
            .store(StreamMode::Video as u8, Ordering::Release);
    });
    wake_media_listeners(&channel);
    tokio::time::timeout(Duration::from_secs(5), socket.read_to_end(&mut Vec::new()))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(state.listeners.audio.load(Ordering::Acquire), 0);
    server.abort();
}

#[tokio::test]
async fn video_play_rejects_a_recreated_channel_after_describe() {
    let state = test_state(test_config());
    let key = "0123456789abcdef0123456789abcdef";
    let make_video = |channel: &Channel| {
        advance_stream_generation(channel);
        channel
            .mode
            .store(StreamMode::Video as u8, Ordering::Release);
        channel.set_video_fmtp(Some(Arc::from(TEST_VIDEO_FMTP)));
    };
    let (old, ()) = reserve_channel(&state, key, make_video);
    let (address, server) = test_rtsp_server(state.clone()).await;
    let uri = format!("rtsp://{address}/{key}");
    let mut socket = BufReader::new(tokio::net::TcpStream::connect(address).await.unwrap());
    assert!(
        expect_rtsp(&mut socket, "DESCRIBE", &uri, "", 200)
            .await
            .contains("m=video")
    );
    cleanup_channel(&state, key, &old);
    let (current, ()) = reserve_channel(&state, key, make_video);
    assert!(!Arc::ptr_eq(&old, &current));
    expect_setup(&mut socket, &uri, 0, 200).await;
    expect_rtsp(&mut socket, "PLAY", &uri, "", 455).await;
    server.abort();
}

#[tokio::test]
async fn video_description_waits_for_real_configuration_and_playback_ends_on_disconnect() {
    let state = test_state(test_config());
    let key = "0123456789abcdef0123456789abcdef";
    let (channel, ()) = reserve_channel(&state, key, |channel| {
        channel
            .mode
            .store(StreamMode::Video as u8, Ordering::Release);
    });
    let (address, server) = test_rtsp_server(state.clone()).await;
    let mut socket = BufReader::new(tokio::net::TcpStream::connect(address).await.unwrap());
    let uri = format!("rtsp://{address}/{key}");
    let setter = tokio::spawn({
        let channel = channel.clone();
        async move {
            tokio::time::sleep(Duration::from_millis(20)).await;
            channel.set_video_fmtp(Some(Arc::from(TEST_VIDEO_FMTP)));
        }
    });
    let sdp = expect_rtsp(&mut socket, "DESCRIBE", &uri, "", 200).await;
    setter.await.unwrap();
    assert!(sdp.contains("\r\ns=VRCast\r\n"));
    assert!(sdp.contains(TEST_VIDEO_FMTP));
    assert!(sdp.contains("a=range:npt=now-\r\n"));
    assert!(sdp.contains("a=control:*\r\n"));
    assert!(sdp.contains("m=video 0 RTP/AVP 96\r\n"));
    assert!(sdp.contains("a=control:trackID=0\r\n"));
    assert!(sdp.contains("a=rtpmap:96 H264/90000\r\n"));
    assert!(sdp.contains("m=audio 0 RTP/AVP 97\r\n"));
    assert!(sdp.contains("a=control:trackID=1\r\n"));
    assert!(sdp.contains("a=rtpmap:97 mpeg4-generic/48000/2\r\n"));
    assert!(sdp.contains("config=1190"));
    assert!(sdp.find("m=video").unwrap() < sdp.find("m=audio").unwrap());
    expect_setup(&mut socket, &uri, 0, 200).await;
    assert_eq!(channel.audio_tx.receiver_count(), 0);
    assert_eq!(channel.video_tx.receiver_count(), 0);
    expect_setup(&mut socket, &uri, 1, 200).await;
    assert_eq!(channel.audio_tx.receiver_count(), 0);
    assert_eq!(state.listeners.video.load(Ordering::Acquire), 1);
    assert_eq!(state.listeners.audio.load(Ordering::Acquire), 0);
    expect_rtsp(&mut socket, "PLAY", &uri, "", 200).await;
    assert_eq!(channel.audio_tx.receiver_count(), 1);
    assert_eq!(channel.video_tx.receiver_count(), 1);
    channel.mode.store(0, Ordering::Release);
    advance_stream_generation(&channel);
    wake_media_listeners(&channel);
    let mut rest = Vec::new();
    tokio::time::timeout(Duration::from_secs(5), socket.read_to_end(&mut rest))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(state.active_listeners.load(Ordering::Acquire), 0);
    assert_eq!(state.listeners.video.load(Ordering::Acquire), 0);
    server.abort();
}

fn rtp_sequence(packet: &[u8]) -> u16 {
    u16::from_be_bytes(packet[2..4].try_into().unwrap())
}

fn rtp_timestamp(packet: &[u8]) -> u32 {
    u32::from_be_bytes(packet[4..8].try_into().unwrap())
}

fn assert_coincident_start(play: &str, audio: &[u8], video: &[u8]) {
    let start = |id, packet: &[u8]| {
        let prefix = format!("trackID={id};seq={};rtptime=", rtp_sequence(packet));
        let (_, value) = play.split_once(&prefix).unwrap();
        let base: u32 = value.split([',', '\r']).next().unwrap().parse().unwrap();
        rtp_timestamp(packet).wrapping_sub(base).cast_signed() as i64
    };
    let a = start(1, audio) * H264_CLOCK_RATE as i64;
    let v = start(0, video) * AAC_SAMPLE_RATE as i64;
    assert!((a - v).abs() < H264_CLOCK_RATE as i64);
}

#[tokio::test]
async fn rtsp_reports_preserve_source_sync_despite_different_arrival_times() {
    let state = test_state(test_config());
    let key = "0123456789abcdef0123456789abcdef";
    let (channel, ()) = reserve_channel(&state, key, |channel| {
        channel
            .mode
            .store(StreamMode::Video as u8, Ordering::Release);
        channel.set_video_fmtp(Some(Arc::from(TEST_VIDEO_FMTP)));
    });
    let (address, server) = test_rtsp_server(state).await;
    let uri = format!("rtsp://{address}/{key}");
    let mut socket = BufReader::new(tokio::net::TcpStream::connect(address).await.unwrap());
    expect_rtsp(&mut socket, "DESCRIBE", &uri, "", 200).await;
    let audio_setup = expect_setup(&mut socket, &uri, 1, 200).await;
    let audio_frame = |media_timestamp, published_at| AudioMessage::Frame {
        access_unit: Bytes::from_static(AAC_SILENCE_ACCESS_UNIT),
        media_timestamp,
        published_at,
    };
    // Audio published while the receiver is still setting up must not be replayed.
    let pts = 30 * 3600 * MEDIA_CLOCK_RATE as u64;
    let earlier = Instant::now() - Duration::from_millis(150);
    let _ = channel.audio_tx.send(audio_frame(pts - 1024, earlier));
    let video_setup = expect_setup(&mut socket, &uri, 0, 200).await;
    let play = expect_rtsp(&mut socket, "PLAY", &uri, "", 200).await;

    // A late join can be hours into the source. Arrival time is not presentation time.
    assert!(channel.audio_tx.send(audio_frame(pts, earlier)).is_ok());
    let (ch, audio_sr) = read_interleaved(&mut socket).await;
    assert_eq!(ch, 3);
    let (ch, audio) = read_interleaved(&mut socket).await;
    assert_eq!(ch, 2);

    for (keyframe, nal) in [(false, 0x41), (true, 0x65)] {
        let frame = VideoFrame {
            access_unit: test_video_unit(&[0, 0, 1, nal, 0x88], keyframe).unwrap(),
            keyframe,
            media_timestamp: pts,
            published_at: Instant::now(),
        };
        assert!(channel.video_tx.send(VideoMessage::Frame(frame)).is_ok());
    }
    let (ch, video_sr) = read_interleaved(&mut socket).await;
    assert_eq!(ch, 1);
    let (ch, video) = read_interleaved(&mut socket).await;
    assert_eq!(ch, 0);
    assert_eq!(video[12] & 0x1f, 5);

    assert_coincident_start(&play, &audio, &video);
    assert_ne!(audio[8..12], video[8..12]);
    for (setup, packet) in [(audio_setup, &audio), (video_setup, &video)] {
        let ssrc = u32::from_be_bytes(packet[8..12].try_into().unwrap());
        assert!(setup.contains(&format!("ssrc={ssrc:08X}")));
    }

    // Reconstruct both sample times from the wire, as an RTCP-aware receiver would.
    let presentation = |sr: &[u8], packet: &[u8], rate: u32| {
        assert_eq!(sr[1], 200);
        assert_eq!(sr[4..8], packet[8..12]);
        let ntp = u64::from_be_bytes(sr[8..16].try_into().unwrap());
        let rtp = u32::from_be_bytes(sr[16..20].try_into().unwrap());
        let delta = rtp_timestamp(packet).wrapping_sub(rtp).cast_signed() as i64;
        ntp.wrapping_add_signed((delta << 32) / rate as i64)
    };
    let audio_time = presentation(&audio_sr, &audio, AAC_SAMPLE_RATE);
    let video_time = presentation(&video_sr, &video, H264_CLOCK_RATE);
    let skew = audio_time
        .wrapping_sub(video_time)
        .cast_signed()
        .unsigned_abs();
    assert!(
        skew <= (2 << 32) / AAC_SAMPLE_RATE as u64,
        "skew: {skew} NTP ticks"
    );
    let keepalive = expect_rtsp(&mut socket, "PLAY", &uri, "", 200).await;
    assert!(!keepalive.contains("RTP-Info"));
    // Queue a burst including a source gap. TCP batching must preserve every RTP header.
    for index in [1, 2, 6] {
        let frame = audio_frame(pts + index * AAC_SAMPLES_PER_FRAME as u64, Instant::now());
        assert!(channel.audio_tx.send(frame).is_ok());
    }
    let mut previous = audio;
    for gap in [1, 1, 4] {
        let (ch, next) = read_interleaved(&mut socket).await;
        assert_eq!(ch, 2);
        assert_eq!(rtp_sequence(&next), rtp_sequence(&previous).wrapping_add(1));
        assert_eq!(&next[16..], AAC_SILENCE_ACCESS_UNIT);
        assert_eq!(
            rtp_timestamp(&next).wrapping_sub(rtp_timestamp(&previous)),
            gap * AAC_SAMPLES_PER_FRAME
        );
        previous = next;
    }
    server.abort();
}

fn test_config() -> Config {
    Config {
        cluster: None,
        log_filter: "warn".to_owned(),
        server_name: "VRCast".to_owned(),
        server_description: "Test server".to_owned(),
        redirect_url: HeaderValue::from_static("https://vrcast.net"),
        bind_addr: "127.0.0.1:8080".parse().unwrap(),
        trust_loopback_proxy: false,
        rtsp_bind_addr: "127.0.0.1:8554".parse().unwrap(),
        rtsp_public_base: None,
        tls_cert_path: None,
        tls_key_path: None,
        video_qualities: parse_video_qualities(DEFAULT_VIDEO_QUALITIES).unwrap(),
        video_qp: None,
        max_h264_frame_bytes: H264_DEFAULT_MAX_ACCESS_UNIT_BYTES,
        video_ingest_burst_secs: DEFAULT_VIDEO_INGEST_BURST_SECS,
        max_connections: 0,
        max_streamers: 1,
        max_streamers_per_ip: 3,
        max_listeners_total: 1,
        max_listeners_per_stream: 1,
        max_listeners_per_ip: 16,
        max_http_requests_per_ip_per_minute: 120,
        rtsp_handshake_timeout: Duration::from_secs(30),
        channel_buffer: 8,
        streamer_idle_timeout: Duration::from_secs(1),
        passwords: Vec::new(),
        allowed_origins: Vec::new(),
    }
}

fn test_state(config: Config) -> Arc<AppState> {
    Arc::new(AppState {
        cluster: config
            .cluster
            .as_ref()
            .map(cluster::Cluster::new)
            .transpose()
            .unwrap(),
        config,
        channels: StdRwLock::new(HashMap::new()),
        stream_blacklist: StdRwLock::new(HashSet::new()),
        blocked_streamer_ips: StdRwLock::new(StreamerIpBans::default()),
        ip_limits: StdMutex::new(IpLimitTable::new()),
        streams: MediaCounts::default(),
        listeners: MediaCounts::default(),
        active_connections: AtomicUsize::new(0),
        active_streamers: AtomicUsize::new(0),
        active_listeners: AtomicUsize::new(0),
        next_rtsp_session: AtomicUsize::new(1),
        log_salt: [7; 16],
    })
}

#[test]
fn hash_code_matches_sha256_128_bit_hex_prefix() {
    assert_eq!(hash_code("abc"), "ba7816bf8f01cfea414140de5dae2223");
}

#[test]
fn stream_id_log_only_exposes_suffix() {
    assert_eq!(
        stream_id_for_log("0123456789abcdef0123456789abcdef").to_string(),
        "...cdef"
    );
    assert_eq!(
        stream_id_for_log("not-a-stream-id").to_string(),
        "[invalid]"
    );
}

#[test]
fn stream_blacklist_parses_semicolons_whitespace_and_duplicates() {
    let entries = parse_stream_blacklist(
        "A85C0211C512828C4C52DC5716A79E3A;\n1dd5a1d78b07336b21496ccf7bf79b8a;\n\
         a85c0211c512828c4c52dc5716a79e3a",
    )
    .unwrap();

    assert_eq!(entries.len(), 2);
    assert!(entries.contains("a85c0211c512828c4c52dc5716a79e3a"));
    assert!(entries.contains("1dd5a1d78b07336b21496ccf7bf79b8a"));
    assert!(parse_stream_blacklist("not-a-stream-id").is_err());
}

#[test]
fn shared_ip_stays_blocked_until_all_its_stream_ids_are_removed() {
    let state = test_state(test_config());
    let first = "a85c0211c512828c4c52dc5716a79e3a";
    let second = "1dd5a1d78b07336b21496ccf7bf79b8a";
    let shared_ip: IpAddr = "203.0.113.42".parse().unwrap();
    let first_only_ip: IpAddr = "2001:db8::1".parse().unwrap();
    replace_stream_blacklist(&state, HashSet::from([first.to_owned(), second.to_owned()]));
    assert!(block_streamer_ip_if_blacklisted(&state, first, shared_ip));
    assert!(block_streamer_ip_if_blacklisted(&state, first, shared_ip));
    assert!(block_streamer_ip_if_blacklisted(&state, second, shared_ip));
    assert_eq!(state.blocked_streamer_ips.read().unwrap().associations, 2);
    assert!(block_streamer_ip_if_blacklisted(
        &state,
        first,
        first_only_ip
    ));

    // Re-reading the same file must not discard the IP associations.
    assert!(
        replace_stream_blacklist(&state, HashSet::from([first.to_owned(), second.to_owned()]))
            .is_none()
    );
    replace_stream_blacklist(&state, HashSet::from([second.to_owned()]));
    assert!(streamer_ip_is_blocked(&state, shared_ip));
    assert!(!streamer_ip_is_blocked(&state, first_only_ip));
    assert!(!block_streamer_ip_if_blacklisted(
        &state,
        first,
        first_only_ip
    ));
    assert!(!streamer_ip_is_blocked(&state, first_only_ip));

    replace_stream_blacklist(&state, HashSet::new());
    assert!(!streamer_ip_is_blocked(&state, shared_ip));
}

#[test]
fn concurrent_blacklist_removal_cannot_leave_a_stale_ip_ban() {
    let state = test_state(test_config());
    let key = "a85c0211c512828c4c52dc5716a79e3a";
    let ip: IpAddr = "203.0.113.42".parse().unwrap();
    let barrier = std::sync::Barrier::new(2);
    for _ in 0..32 {
        replace_stream_blacklist(&state, HashSet::from([key.to_owned()]));
        std::thread::scope(|scope| {
            scope.spawn(|| {
                barrier.wait();
                block_streamer_ip_if_blacklisted(&state, key, ip);
            });
            barrier.wait();
            replace_stream_blacklist(&state, HashSet::new());
        });
        assert!(!streamer_ip_is_blocked(&state, ip));
    }
}

#[test]
fn ip_ban_overflow_remains_linked_to_its_stream_id() {
    let state = test_state(test_config());
    let first = "a85c0211c512828c4c52dc5716a79e3a";
    let second = "1dd5a1d78b07336b21496ccf7bf79b8a";
    replace_stream_blacklist(&state, HashSet::from([first.to_owned(), second.to_owned()]));
    for index in 0..MAX_STREAMER_IP_BANS {
        let ip = IpAddr::V6((index as u128 + 1).into());
        assert!(block_streamer_ip_if_blacklisted(&state, first, ip));
    }
    let overflow_ip: IpAddr = "203.0.113.42".parse().unwrap();
    let other_ip: IpAddr = "203.0.113.43".parse().unwrap();
    assert!(block_streamer_ip_if_blacklisted(
        &state,
        second,
        overflow_ip
    ));
    assert!(streamer_ip_is_blocked(&state, overflow_ip));
    assert!(streamer_ip_is_blocked(&state, other_ip));
    assert_eq!(
        state.blocked_streamer_ips.read().unwrap().associations,
        MAX_STREAMER_IP_BANS
    );

    replace_stream_blacklist(&state, HashSet::from([second.to_owned()]));
    assert!(streamer_ip_is_blocked(&state, overflow_ip));
    assert!(streamer_ip_is_blocked(&state, other_ip));

    replace_stream_blacklist(&state, HashSet::new());
    assert!(!streamer_ip_is_blocked(&state, overflow_ip));
    assert!(!streamer_ip_is_blocked(&state, other_ip));
    assert_eq!(state.blocked_streamer_ips.read().unwrap().associations, 0);
}

async fn test_http_server(state: Arc<AppState>) -> (SocketAddr, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let app = http_router(state);
    let server = tokio::spawn(async move {
        axum::serve(
            listener,
            app.into_make_service_with_connect_info::<SocketAddr>(),
        )
        .await
        .unwrap();
    });
    (address, server)
}

async fn test_stream_connect(
    address: SocketAddr,
    code: &str,
    extra_headers: &str,
) -> (String, BufReader<tokio::net::TcpStream>) {
    let mut socket = tokio::net::TcpStream::connect(address).await.unwrap();
    let request = format!(
        "GET /stream?code={code} HTTP/1.1\r\nHost: {address}\r\n\
         Connection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Version: 13\r\n\
         Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n{extra_headers}\r\n"
    );
    socket.write_all(request.as_bytes()).await.unwrap();
    let mut socket = BufReader::new(socket);
    let mut response = String::new();
    tokio::time::timeout(Duration::from_secs(5), socket.read_line(&mut response))
        .await
        .unwrap()
        .unwrap();
    loop {
        let mut header = String::new();
        socket.read_line(&mut header).await.unwrap();
        if header == "\r\n" || header.is_empty() {
            break;
        }
    }
    (response, socket)
}

#[tokio::test]
async fn rejected_ingest_remembers_each_blacklisted_id_for_the_same_ip() {
    let state = test_state(test_config());
    let first = "a".repeat(STREAM_CODE_BYTES);
    let second = "b".repeat(STREAM_CODE_BYTES);
    let third = "c".repeat(STREAM_CODE_BYTES);
    replace_stream_blacklist(
        &state,
        HashSet::from([hash_code(&first), hash_code(&second)]),
    );
    let (address, server) = test_http_server(state.clone()).await;
    for code in [&first, &second] {
        let (status, _) = test_stream_connect(address, code, "").await;
        assert!(status.starts_with("HTTP/1.1 403"));
    }
    replace_stream_blacklist(&state, HashSet::from([hash_code(&second)]));
    let (status, _) = test_stream_connect(address, &third, "").await;
    assert!(status.starts_with("HTTP/1.1 403"));
    assert_eq!(state.active_streamers.load(Ordering::Acquire), 0);
    replace_stream_blacklist(&state, HashSet::new());
    let (status, _) = test_stream_connect(address, &third, "").await;
    assert!(status.starts_with("HTTP/1.1 101"));

    server.abort();
}

#[tokio::test]
async fn blacklist_reload_bans_active_streamer_without_kicking_other_streams_from_its_ip() {
    let mut config = test_config();
    config.max_streamers = 2;
    config.streamer_idle_timeout = Duration::from_secs(30);
    let state = test_state(config);
    let first = "a".repeat(STREAM_CODE_BYTES);
    let second = "b".repeat(STREAM_CODE_BYTES);
    let (address, server) = test_http_server(state.clone()).await;
    let (status, mut first_socket) = test_stream_connect(address, &first, "").await;
    assert!(status.starts_with("HTTP/1.1 101"));
    let (status, mut second_socket) = test_stream_connect(address, &second, "").await;
    assert!(status.starts_with("HTTP/1.1 101"));

    start_test_stream(&mut first_socket, r#"{"mode":"audio"}"#).await;
    start_test_stream(&mut second_socket, r#"{"mode":"audio"}"#).await;
    assert_eq!(
        replace_stream_blacklist(&state, HashSet::from([hash_code(&first)])),
        Some((1, 1))
    );
    tokio::time::timeout(Duration::from_secs(5), async {
        while state.active_streamers.load(Ordering::Acquire) != 1 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(streamer_ip_is_blocked(&state, address.ip()));
    let second_channel = state.channels.read().unwrap()[&hash_code(&second)].clone();
    assert!(second_channel.streamer.load(Ordering::Acquire));

    replace_stream_blacklist(&state, HashSet::new());
    assert!(!streamer_ip_is_blocked(&state, address.ip()));
    drop((first_socket, second_socket));
    tokio::time::timeout(Duration::from_secs(5), async {
        while state.active_streamers.load(Ordering::Acquire) != 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(!streamer_ip_is_blocked(&state, address.ip()));

    server.abort();
}

#[test]
fn peer_id_hides_raw_ip() {
    let state = test_state(test_config());
    let ip: IpAddr = "203.0.113.42".parse().unwrap();
    let peer = peer_id(&state, ip);

    assert!(peer.starts_with("peer:"));
    assert_eq!(peer, peer_id(&state, ip));
    assert!(!peer.contains("203.0.113.42"));
}

#[test]
fn websocket_disconnect_noise_is_not_warning_worthy() {
    assert!(is_websocket_disconnect_noise(
        &"WebSocket protocol error: Connection reset without closing handshake"
    ));
    assert!(is_websocket_disconnect_noise(&"connection reset by peer"));
    assert!(is_websocket_disconnect_noise(&"Broken pipe"));
    assert!(!is_websocket_disconnect_noise(
        &"WebSocket protocol error: invalid frame opcode"
    ));
}

#[tokio::test]
async fn rtsp_parser_consumes_interleaved_client_data_before_next_request() {
    let input = b"\r\n$\x01\x00\x04testOPTIONS rtspt://127.0.0.1/abc RTSP/1.0\r\nCSeq: 2\r\nContent-Length: 4\r\n\r\nbodyOPTIONS * RTSP/1.0\r\nCSeq: 3\r\n\r\n";
    let mut reader = BufReader::new(&input[..]);
    assert!(matches!(
        read_rtsp_input(&mut reader).await.unwrap(),
        Some(RtspInput::Interleaved)
    ));
    let Some(RtspInput::Request(request)) = read_rtsp_input(&mut reader).await.unwrap() else {
        panic!("expected RTSP request");
    };
    assert_eq!(request.method, "OPTIONS");
    assert_eq!(request.uri, "rtspt://127.0.0.1/abc");
    assert_eq!(request.header("cseq"), Some("2"));
    let Some(RtspInput::Request(request)) = read_rtsp_input(&mut reader).await.unwrap() else {
        panic!("expected the next request after the body");
    };
    assert_eq!(request.header("cseq"), Some("3"));
    assert!(read_rtsp_input(&mut reader).await.unwrap().is_none());
}

#[tokio::test]
async fn rtsp_parser_rejects_malformed_or_incomplete_messages() {
    for input in [
        "\r\n\r\n\r\n\r\n\r\n",
        "OPTIONS\r\n",
        "OPTIONS * HTTP/1.1\r\n\r\n",
        "OPTIONS * RTSP/1.0 extra\r\n\r\n",
        "OPTIONS * RTSP/1.0",
        "OPTIONS * RTSP/1.0\r\n",
        "OPTIONS * RTSP/1.0\r\nCSeq: 1\r\n",
        "OPTIONS * RTSP/1.0\r\nBroken header\r\n\r\n",
        "OPTIONS * RTSP/1.0\r\nCSeq: 1\rInjected: yes\r\n\r\n",
        "OPTIONS * RTSP/1.0\r\nContent-Length: nope\r\n\r\n",
        "OPTIONS * RTSP/1.0\r\nContent-Length: -1\r\n\r\n",
        "OPTIONS * RTSP/1.0\r\nContent-Length: +1\r\n\r\na",
        "OPTIONS * RTSP/1.0\r\nContent-Length: 999999999999999999999\r\n\r\n",
        "OPTIONS * RTSP/1.0\r\nContent-Length: 1\r\nContent-Length: 0\r\n\r\na",
        "OPTIONS * RTSP/1.0\r\nContent-Length: 4\r\n\r\nab",
    ] {
        assert!(
            read_rtsp_input(&mut BufReader::new(input.as_bytes()))
                .await
                .is_err(),
            "accepted {input:?}"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn rtsp_write_timeout_cancels_stalled_work_and_releases_resources() {
    assert_eq!(with_write_timeout(async { Ok(42) }).await.unwrap(), 42);
    assert_eq!(
        with_write_timeout::<()>(async { Err("write failed".into()) })
            .await
            .unwrap_err()
            .to_string(),
        "write failed"
    );
    let state = test_state(test_config());
    let error = tokio::time::timeout(
        Duration::from_secs(12),
        with_write_timeout(async {
            let _guard = try_acquire_connection(&state).unwrap();
            std::future::pending::<Result<(), Box<dyn std::error::Error + Send + Sync>>>().await
        }),
    )
    .await
    .expect("stalled write did not time out")
    .unwrap_err();
    assert_eq!(error.to_string(), "rtsp write timeout");
    assert_eq!(state.active_connections.load(Ordering::Acquire), 0);
}

#[tokio::test]
async fn rtsp_parser_rejects_oversized_interleaved_client_data() {
    let length = (RTSP_MAX_INTERLEAVED_BYTES + 1) as u16;
    let mut input = vec![b'$', 1];
    input.extend_from_slice(&length.to_be_bytes());
    let mut reader = BufReader::new(input.as_slice());
    let error = match read_rtsp_input(&mut reader).await {
        Ok(_) => panic!("oversized interleaved packet was accepted"),
        Err(error) => error,
    };
    assert!(error.to_string().contains("interleaved packet too large"));
}

#[tokio::test]
async fn rtsp_parser_rejects_unbounded_request_line() {
    let input = vec![b'A'; RTSP_MAX_LINE_BYTES + 1];
    let mut reader = BufReader::new(input.as_slice());
    let error = match read_rtsp_input(&mut reader).await {
        Ok(_) => panic!("oversized request line was accepted"),
        Err(error) => error,
    };
    assert!(error.to_string().contains("rtsp line too long"));
}

#[tokio::test]
async fn rtsp_parser_rejects_oversized_header_block() {
    let mut input = b"OPTIONS rtspt://127.0.0.1/abc RTSP/1.0\r\n".to_vec();
    let value = vec![b'A'; RTSP_MAX_LINE_BYTES - 6];
    for _ in 0..5 {
        input.extend_from_slice(b"X: ");
        input.extend_from_slice(&value);
        input.extend_from_slice(b"\r\n");
    }
    input.extend_from_slice(b"\r\n");
    let mut reader = BufReader::new(input.as_slice());
    let error = match read_rtsp_input(&mut reader).await {
        Ok(_) => panic!("oversized RTSP headers were accepted"),
        Err(error) => error,
    };
    assert!(error.to_string().contains("rtsp headers are too large"));
}

#[test]
fn video_quality_parser_accepts_custom_presets() {
    assert_eq!(
        parse_video_qualities("640x360*24/700, 3840X2160*60/12000").unwrap(),
        vec![
            VideoQuality {
                width: 640,
                height: 360,
                fps: 24,
                bitrate_kbps: 700,
            },
            VideoQuality {
                width: 3840,
                height: 2160,
                fps: 60,
                bitrate_kbps: 12000,
            },
        ]
    );
    assert!(parse_video_qualities("1280x720*30/0").is_err());
    assert!(parse_video_qualities("invalid").is_err());
}

#[test]
fn redirect_url_requires_absolute_http_url() {
    assert!(parse_redirect_url("https://vrcast.net/path").is_ok());
    assert!(parse_redirect_url("javascript:alert(1)").is_err());
    assert!(parse_redirect_url("/relative").is_err());
}

#[test]
fn token_bucket_bounds_bursts_and_refills_after_idle() {
    let now = Instant::now();
    let mut limiter = TokenBucket::new();
    assert!(limiter.allow_at(now, 2000, 1000, 2));
    assert!(!limiter.allow_at(now, 1000, 1000, 2));
    assert_eq!(limiter.available_units(), 0);
    let later = now + Duration::from_secs(1);
    assert!(limiter.allow_at(later, 1000, 1000, 2));
    assert!(!limiter.allow_at(later, 1, 1000, 2));

    let after_idle = later + Duration::from_secs(60);
    assert!(limiter.allow_at(after_idle, 2000, 1000, 2));
    assert!(!limiter.allow_at(after_idle, 1, 1000, 2));

    let mut larger_burst = TokenBucket::new();
    assert!(larger_burst.allow_at(now, 3000, 1000, 3));
    assert!(!larger_burst.allow_at(now, 1, 1000, 3));
}

#[test]
fn video_quality_rate_matches_selected_bitrate() {
    let quality = VideoQuality {
        width: 1280,
        height: 720,
        fps: 30,
        bitrate_kbps: 2000,
    };
    assert_eq!(quality.video_bytes_per_second(), 250_000);
    assert_eq!(quality.max_ingest_frames_per_second(), 45);
}

#[test]
fn code_accepts_exact_length_printable_ascii_without_spaces() {
    assert!(validate_code("Abc123!@Abc123!@Abc123!@Abc123!@").is_ok());
    assert!(validate_code("Abc 123!Abc123!@Abc123!@Abc123!@").is_err());
    assert!(validate_code("short").is_err());
}

#[test]
fn streamer_and_listener_ip_slots_are_independent_and_reusable() {
    let mut config = test_config();
    config.max_streamers_per_ip = 1;
    config.max_listeners_per_ip = 1;
    let state = test_state(config);
    let ip = "127.0.0.1".parse().unwrap();

    let streamer = try_acquire_streamer_ip(&state, ip).unwrap();
    let listener = try_acquire_listener_ip(&state, ip).unwrap();
    assert!(try_acquire_streamer_ip(&state, ip).is_err());
    assert!(try_acquire_listener_ip(&state, ip).is_err());
    drop(streamer);
    assert!(try_acquire_streamer_ip(&state, ip).unwrap().is_some());
    assert!(try_acquire_listener_ip(&state, ip).is_err());
    drop(listener);
    assert!(try_acquire_listener_ip(&state, ip).unwrap().is_some());
}

#[test]
fn zero_limit_means_disabled() {
    assert!(limit_allows(0, usize::MAX));
    assert!(limit_allows(3, 2));
    assert!(!limit_allows(3, 3));
}

#[test]
fn connection_limit_is_atomic_and_releases() {
    let mut config = test_config();
    config.max_connections = 2;
    let state = test_state(config);

    let first = try_acquire_connection(&state).unwrap();
    let second = try_acquire_connection(&state).unwrap();
    assert_eq!(state.active_connections.load(Ordering::Acquire), 2);
    assert!(try_acquire_connection(&state).is_err());

    drop(first);
    assert!(try_acquire_connection(&state).is_ok());
    drop(second);
}

#[test]
fn channel_reservation_cannot_race_cleanup() {
    let state = test_state(test_config());
    let (channel, ()) = reserve_channel(&state, "stream", |_| ());
    let (entered_tx, entered_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();

    let reserve_state = state.clone();
    let reserve = std::thread::spawn(move || {
        reserve_channel(&reserve_state, "stream", |channel| {
            entered_tx.send(()).unwrap();
            release_rx.recv().unwrap();
            channel.listeners.fetch_add(1, Ordering::AcqRel);
        })
        .0
    });

    entered_rx.recv().unwrap();
    let cleanup_state = state.clone();
    let cleanup_channel_ref = channel.clone();
    let cleanup = std::thread::spawn(move || {
        cleanup_channel(&cleanup_state, "stream", &cleanup_channel_ref);
    });
    release_tx.send(()).unwrap();

    let reserved = reserve.join().unwrap();
    cleanup.join().unwrap();
    let channels = state
        .channels
        .read()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    assert!(Arc::ptr_eq(channels.get("stream").unwrap(), &reserved));
}

#[test]
fn websocket_message_limit_ignores_h264_size_when_video_is_disabled() {
    let mut config = test_config();
    config.max_h264_frame_bytes = 2 * 1024 * 1024;
    assert_eq!(
        max_ws_message_bytes(&config),
        config.max_h264_frame_bytes + MEDIA_FRAME_HEADER_BYTES
    );
    config.video_qualities.clear();
    assert_eq!(
        max_ws_message_bytes(&config),
        AAC_MAX_ACCESS_UNIT_BYTES + MEDIA_FRAME_HEADER_BYTES
    );
}

#[test]
fn passwords_are_optional_and_exact() {
    let mut config = test_config();
    assert!(password_allowed(None, &config));

    config.passwords = vec!["alpha".to_owned(), "beta".to_owned()];
    assert!(!password_allowed(None, &config));
    assert!(!password_allowed(Some(""), &config));
    assert!(!password_allowed(Some("Alpha"), &config));
    assert!(password_allowed(Some("alpha"), &config));
    assert!(password_allowed(Some("beta"), &config));
}

#[test]
fn websocket_origin_and_cors_share_one_policy() {
    let mut config = test_config();
    config.allowed_origins = vec!["https://client.example".to_owned()];
    let mut headers = HeaderMap::new();

    assert!(origin_allowed(&headers, &config));

    headers.insert(ORIGIN, HeaderValue::from_static("https://client.example"));
    assert!(origin_allowed(&headers, &config));
    assert!(cors_origin(&headers, &config).is_some());

    headers.insert(ORIGIN, HeaderValue::from_static("https://other.example"));
    headers.insert(HOST, HeaderValue::from_static("server.example"));
    assert!(!origin_allowed(&headers, &config));
    assert!(cors_origin(&headers, &config).is_none());

    headers.insert(ORIGIN, HeaderValue::from_static("https://server.example"));
    assert!(origin_allowed(&headers, &config));
    assert!(cors_origin(&headers, &config).is_some());

    headers.insert(ORIGIN, HeaderValue::from_static("https://other.example"));
    config.allowed_origins = vec!["https://*.example".to_owned()];
    assert!(!origin_allowed(&headers, &config));
    assert!(cors_origin(&headers, &config).is_none());

    for allowed in [vec!["*"], vec!["https://client.example", "*"]] {
        config.allowed_origins = allowed.into_iter().map(str::to_owned).collect();
        assert!(origin_allowed(&headers, &config));
        let mut response = HeaderMap::new();
        apply_http_cors(&mut response, &headers, &config);
        assert_eq!(response[ACCESS_CONTROL_ALLOW_ORIGIN], "*");
        assert_eq!(response[VARY], "Origin");
    }

    config.allowed_origins.clear();
    assert!(!origin_allowed(&headers, &config));
    assert!(cors_origin(&headers, &config).is_none());
}

#[test]
fn streamer_preserves_audio_source_timestamp() {
    let frame = Bytes::from_static(&[0x00, 0x12, 0x34, 0x56, 0x78, 0x21, 0x10, 0x56, 0xe5]);

    let StreamerMediaFrame::Audio {
        access_unit,
        source_timestamp,
    } = parse_streamer_media_frame(frame, &test_config()).unwrap()
    else {
        panic!("expected audio frame");
    };

    assert_eq!(source_timestamp, 0x1234_5678);
    assert_eq!(access_unit.as_ref(), &[0x21, 0x10, 0x56, 0xe5]);
}

#[test]
fn streamer_rejects_untyped_audio_frame() {
    assert!(matches!(
        parse_streamer_media_frame(
            Bytes::from_static(&[0x21, 0x10, 0x56, 0xe5]),
            &test_config()
        ),
        Err("unknown media frame type")
    ));
}

#[test]
fn aac_ingest_requires_raw_access_units_within_the_size_limit() {
    for (bytes, reason) in [
        (
            &[0xff, 0xf1, 0x4c, 0x80, 1, 0x7f, 0xfc, 0, 0, 0, 0][..],
            "expected raw AAC access units, got ADTS",
        ),
        (b"OggSnot aac", "container formats are not accepted"),
        (b"ID3not aac", "container formats are not accepted"),
        (
            &[0, 0, 0, 1, 0x67, 0x42, 0, 0x1f],
            "video codecs are not accepted",
        ),
    ] {
        assert_eq!(validate_aac_access_unit(bytes), Err(reason), "{bytes:?}");
    }
    assert_eq!(
        validate_aac_access_unit(&vec![0; AAC_MAX_ACCESS_UNIT_BYTES + 1]),
        Err("aac frame is too large")
    );
}

fn test_video_unit(bytes: &[u8], keyframe: bool) -> Result<H264AccessUnit, &'static str> {
    H264AccessUnit::parse(
        Bytes::copy_from_slice(bytes),
        keyframe,
        H264_DEFAULT_MAX_ACCESS_UNIT_BYTES,
    )
}

#[test]
fn validator_accepts_standard_non_vcl_h264_nal_units() {
    for nal_type in 10..=12 {
        let access_unit = [0, 0, 0, 1, 0x65, 0x88, 0x84, 0, 0, 0, 1, nal_type, 0x80];
        assert!(
            test_video_unit(&access_unit, true).is_ok(),
            "NAL type {nal_type} should be accepted",
        );
    }
}

#[test]
fn validator_accepts_h264_prefix_nal_units() {
    let access_unit = [
        0, 0, 0, 1, 0x09, 0x30, 0, 0, 0, 1, 0x4e, 0x80, 0x80, 0x0f, 0x20, 0, 0, 0, 1, 0x41, 0x9a,
    ];

    assert!(test_video_unit(&access_unit, false).is_ok());
}

#[test]
fn validator_still_rejects_unapproved_h264_extension_nal_units() {
    let access_unit = [0, 0, 0, 1, 0x65, 0x88, 0x84, 0, 0, 0, 1, 0x0d, 0x80];
    assert_eq!(
        test_video_unit(&access_unit, true).unwrap_err(),
        "unsupported h264 nal unit"
    );
}

#[test]
fn h264_sdp_uses_in_band_sps_and_pps() {
    let access_unit = [
        0, 0, 0, 1, 0x67, 0x42, 0xe0, 0x1f, 0, 0, 0, 1, 0x68, 0xce, 0x3c, 0x80, 0, 0, 1, 0x65,
        0x88, 0x84,
    ];
    let fmtp = test_video_unit(&access_unit, true)
        .unwrap()
        .sdp_fmtp()
        .unwrap();

    assert!(fmtp.contains("profile-level-id=42e01f"));
    assert!(fmtp.contains("sprop-parameter-sets=Z0LgHw==,aM48gA=="));
}

#[test]
fn streamer_preserves_video_source_timestamp() {
    let frame = Bytes::from_static(&[
        0x01, 0x12, 0x34, 0x56, 0x78, 0, 0, 0, 1, 0x67, 0x42, 0xe0, 0x1f, 0, 0, 1, 0x65, 0x88, 0x84,
    ]);

    let StreamerMediaFrame::Video {
        access_unit,
        keyframe,
        source_timestamp,
    } = parse_streamer_media_frame(frame, &test_config()).unwrap()
    else {
        panic!("expected video frame");
    };

    assert!(keyframe);
    assert_eq!(access_unit.nals().len(), 2);
    assert_eq!(source_timestamp, 0x1234_5678);
    assert_eq!(access_unit.nals().next().unwrap()[0] & 0x1f, 7);
}

#[test]
fn annex_b_index_skips_empty_units_and_bounds_per_frame_metadata() {
    let frame = test_video_unit(&[0, 0, 1, 0, 0, 0, 1, 0x41, 0x9a, 0, 0, 1], false).unwrap();
    assert_eq!(frame.nals().collect::<Vec<_>>(), [&[0x41, 0x9a]]);
    let nals = [0, 0, 1, 0x41, 0x88].repeat(H264_MAX_NAL_UNITS + 1);
    assert_eq!(
        test_video_unit(&nals[..nals.len() - 5], false)
            .unwrap()
            .nals()
            .len(),
        H264_MAX_NAL_UNITS
    );
    assert_eq!(
        test_video_unit(&nals, false).unwrap_err(),
        "too many h264 nal units"
    );
}

#[test]
fn streamer_applies_configured_h264_frame_limit() {
    let frame = Bytes::from_static(&[
        0x01, 0, 0, 0, 0, 0, 0, 0, 1, 0x67, 0x42, 0xe0, 0x1f, 0, 0, 1, 0x65, 0x88, 0x84,
    ]);
    let mut config = test_config();
    config.max_h264_frame_bytes = frame.len() - MEDIA_FRAME_HEADER_BYTES - 1;

    assert!(matches!(
        parse_streamer_media_frame(frame, &config),
        Err("h264 access unit is too large")
    ));
}

#[test]
fn streamer_rejects_video_frame_without_timestamp_header() {
    let frame = Bytes::from_static(&[0x01, 0, 0, 0]);

    assert!(matches!(
        parse_streamer_media_frame(frame, &test_config()),
        Err("video frame header is too small")
    ));
}

#[tokio::test(start_paused = true)]
async fn shared_media_timeline_preserves_offsets_through_rtp_wraps() {
    let mut timeline = PlaybackClock::new();
    tokio::time::advance(Duration::from_millis(10)).await;
    let source = 3 * (1_u64 << 32);
    assert_eq!(
        timeline.map(Track::Video, source, TokioInstant::now().into_std(), 0),
        480
    );
    // The second track can arrive later but have an earlier sampling time.
    tokio::time::advance(Duration::from_millis(250)).await;
    assert_eq!(
        timeline.map(
            Track::Audio,
            source - 1024,
            TokioInstant::now().into_std(),
            0
        ),
        -544
    );
    for hours in [0, 14, 25, 72, 720] {
        let seconds = hours * 3600;
        let start = source + seconds * MEDIA_CLOCK_RATE as u64;
        let sample = timeline.map(Track::Audio, start, TokioInstant::now().into_std(), 0);
        let next = timeline.map(
            Track::Audio,
            start + 1024,
            TokioInstant::now().into_std(),
            0,
        );
        for (track, rate, step) in [
            (Track::Audio, AAC_SAMPLE_RATE, 1024),
            (Track::Video, H264_CLOCK_RATE, 1920),
        ] {
            let base = u32::MAX - 100;
            let timestamp = track.timestamp_at(base, sample);
            assert_eq!(
                timestamp,
                base.wrapping_add((seconds * rate as u64 + rate as u64 / 100) as u32)
            );
            assert_eq!(track.timestamp_at(base, next).wrapping_sub(timestamp), step);
        }
    }
}

#[test]
fn ingest_clock_unwraps_both_rates_together_in_either_arrival_order() {
    let start_time = Instant::now();
    for (first, second) in [(Track::Audio, Track::Video), (Track::Video, Track::Audio)] {
        for start in [0_u64, 47_720, 48_000, 89_477, 864_000] {
            let mut clock = IngestClock::default();
            let origin = clock.normalize(first, (start * first.rate() as u64) as u32, start_time);
            for secs in (0..=72 * 3600).step_by(60) {
                let now = start_time + Duration::from_secs(secs);
                let expected = origin + secs * MEDIA_CLOCK_RATE as u64;
                let at = |track: Track| ((start + secs) * track.rate() as u64) as u32;
                if secs != 0 {
                    assert_eq!(clock.normalize(first, at(first), now), expected);
                }
                // A delayed encoder can straddle a wrap, even by more than a second.
                let early = at(second).wrapping_sub(second.rate() * 3 / 2);
                assert_eq!(
                    clock.normalize(second, early, now),
                    expected - MEDIA_CLOCK_RATE as u64 * 3 / 2
                );
                assert_eq!(clock.normalize(second, at(second), now), expected);
                assert_eq!(
                    clock.normalize(Track::Video, at(Track::Video).wrapping_add(3000), now),
                    expected + 1600
                );
            }
        }
    }
}

#[test]
fn upload_backlog_then_skipped_frames_preserves_source_time() {
    let start = Instant::now();
    for (first, second) in [(Track::Audio, Track::Video), (Track::Video, Track::Audio)] {
        let mut clock = IngestClock::default();
        let pts = |track: Track, ms: u64| ((89_475_000 + ms) * track.rate() as u64 / 1000) as u32;
        let origin = clock
            .for_delivery(first, pts(first, 0), start, first == Track::Video)
            .unwrap();
        assert_eq!(
            clock.for_delivery(second, pts(second, 0), start, second == Track::Video),
            Some(origin)
        );
        // Three seconds of queued data drain at 5x, then the browser skips to live.
        for ms in (20..=3000).step_by(20).chain([6000, 6020, 6040]) {
            let arrival =
                start + Duration::from_millis(if ms <= 3000 { 5700 + ms / 5 } else { ms + 300 });
            for track in [first, second] {
                let idr = track == Track::Video && ms % 1000 == 0;
                assert_eq!(
                    clock.for_delivery(track, pts(track, ms), arrival, idr),
                    // The first packets are ambiguous. Once the burst gains
                    // a full 250 ms on wall time, skip until the live IDR.
                    (!(340..6000).contains(&ms)).then_some(origin + ms * 48)
                );
            }
        }
    }
}

#[test]
fn repeated_upload_stalls_skip_to_live_audio_and_require_an_idr_for_video() {
    let start = Instant::now();
    let mut clock = IngestClock::default();
    let origin = clock.for_delivery(Track::Video, 0, start, true).unwrap();
    assert_eq!(
        clock.for_delivery(Track::Audio, 0, start, false),
        Some(origin)
    );
    for cycle in 0..100 {
        let t = cycle * 4;
        let now = start + Duration::from_secs(t + 3);
        let video = |s: u64| s as u32 * H264_CLOCK_RATE;
        let audio = |s: u64| s as u32 * AAC_SAMPLE_RATE;
        // The pause alone is not evidence of queued data.
        assert_eq!(
            clock.for_delivery(Track::Audio, audio(t) + 1024, now, false),
            Some(origin + audio(t) as u64 + 1024)
        );
        assert_eq!(
            clock.for_delivery(Track::Video, video(t + 1), now, true),
            None
        );
        assert_eq!(
            clock.for_delivery(Track::Audio, audio(t + 1), now, false),
            None
        );
        assert_eq!(
            clock.for_delivery(Track::Video, video(t + 3), now, false),
            None
        );
        assert_eq!(
            clock.for_delivery(Track::Audio, audio(t + 3), now, false),
            Some(origin + audio(t + 3) as u64)
        );
        assert_eq!(
            clock.for_delivery(
                Track::Video,
                video(t + 4),
                now + Duration::from_secs(1),
                true
            ),
            Some(origin + audio(t + 4) as u64)
        );
    }
}

#[tokio::test(start_paused = true)]
async fn slow_upload_preserves_continuous_audio_and_skips_only_the_catch_up_burst() {
    let mut ingest = IngestClock::default();
    let mut playback = PlaybackClock::new();
    let start = playback.started_at.into_std();
    let origin = ingest.for_delivery(Track::Audio, 0, start, false).unwrap();
    playback.map(Track::Audio, origin, start, 0);
    for i in 1..=450 {
        // The link only carries 75% of the stream, but packets are still flowing.
        let pts = i * AAC_SAMPLES_PER_FRAME;
        let elapsed = Duration::from_micros(pts as u64 * 1_000_000 / 36_000);
        tokio::time::advance(elapsed - playback.started_at.elapsed()).await;
        let sample = ingest.for_delivery(Track::Audio, pts, start + elapsed, false);
        assert_eq!(sample, Some(origin + pts as u64));
        playback.map(Track::Audio, sample.unwrap(), start + elapsed, 0);
        if i % 175 == 0 {
            let report = playback.periodic_report().unwrap();
            assert_eq!(
                report.sample,
                i as i64 * AAC_SAMPLES_PER_FRAME as i64 * 4 / 3
            );
        }
    }
    // At 12.8 s the upload suddenly drains three seconds of old packets.
    let now = TokioInstant::now().into_std();
    assert_eq!(
        ingest.for_delivery(Track::Audio, 10 * AAC_SAMPLE_RATE, now, false),
        None
    );
    let live = 13 * AAC_SAMPLE_RATE;
    tokio::time::advance(Duration::from_millis(200)).await;
    let arrival = TokioInstant::now().into_std();
    assert_eq!(
        ingest.for_delivery(Track::Audio, live, arrival, false),
        Some(origin + live as u64)
    );
    playback.map(Track::Audio, origin + live as u64, arrival, 0);
    assert_eq!(playback.periodic_report().unwrap().sample, live as i64);
}

#[test]
fn paused_capture_clock_keeps_the_first_idr_and_all_audio() {
    let mut clock = IngestClock::default();
    let start = Instant::now();
    let origin = clock.for_delivery(Track::Audio, 0, start, false).unwrap();
    let mut now = start;
    for i in 1..=200 {
        let pts = i * AAC_SAMPLES_PER_FRAME;
        let pause = if i < 10 { 0 } else { 3 };
        // Alternating delay causes short bursts on an ordered TCP connection.
        let jitter = if i % 24 < 12 { 180 } else { 0 };
        now = now.max(
            start
                + Duration::from_secs(pause)
                + Duration::from_millis(jitter)
                + Duration::from_micros(pts as u64 * 1_000_000 / AAC_SAMPLE_RATE as u64),
        );
        if i == 10 {
            let video = pts * H264_CLOCK_RATE / AAC_SAMPLE_RATE;
            assert_eq!(
                clock.for_delivery(Track::Video, video, now, true),
                Some(origin + pts as u64)
            );
        }
        assert_eq!(
            clock.for_delivery(Track::Audio, pts, now, false),
            Some(origin + pts as u64)
        );
    }
}

#[test]
fn repeated_initial_video_timestamp_does_not_shift_the_stream() {
    let mut clock = IngestClock::default();
    let now = Instant::now();
    let start = clock.normalize(Track::Video, 0, now);
    let later = now + Duration::from_millis(500);
    assert_eq!(clock.normalize(Track::Audio, 0, later), start);
    assert_eq!(clock.normalize(Track::Video, 0, later), start + 1);
    assert_eq!(clock.normalize(Track::Video, 3000, later), start + 1600);
    assert_eq!(clock.normalize(Track::Audio, 3200, later), start + 3200);
    assert_eq!(clock.normalize(Track::Video, 6000, later), start + 3200);
}

#[test]
fn ingest_clock_discontinuities_do_not_retime_the_other_track() {
    let now = Instant::now();
    for bad in [0, 48000, 4_800_000] {
        let mut clock = IngestClock::default();
        let start = clock.normalize(Track::Audio, 48000, now);
        assert_eq!(clock.normalize(Track::Video, 90000, now), start);
        assert_eq!(clock.normalize(Track::Audio, bad, now), start + 1024);
        assert_eq!(clock.normalize(Track::Video, 93000, now), start + 1600);
        assert_eq!(clock.normalize(Track::Audio, bad + 1024, now), start + 2048);
    }

    let mut clock = IngestClock::default();
    let start = clock.normalize(Track::Video, 90000, now);
    let later = now + Duration::from_secs(5);
    assert_eq!(clock.normalize(Track::Video, 540000, later), start + 240000);
    assert_eq!(clock.normalize(Track::Audio, 288000, later), start + 240000);
}

#[tokio::test(start_paused = true)]
async fn initial_packet_jitter_does_not_change_the_reported_clock_rate() {
    let mut clock = PlaybackClock::new();
    tokio::time::advance(Duration::from_millis(17)).await;
    clock.map(Track::Audio, 0, TokioInstant::now().into_std(), 0);
    for step in 1..=120 {
        let ms = step * 500;
        tokio::time::sleep_until(clock.started_at + Duration::from_millis(ms)).await;
        let pts = ms * MEDIA_CLOCK_RATE as u64 / 1000;
        clock.map(Track::Audio, pts, TokioInstant::now().into_std(), 0);
        if step % 10 == 0 {
            assert_eq!(clock.periodic_report().unwrap().sample, pts as i64);
        }
    }
}

#[tokio::test(start_paused = true)]
async fn periodic_reports_follow_slow_and_fast_capture_clocks_without_retiming_packets() {
    let rate = MEDIA_CLOCK_RATE as i64;
    for ppm in [-100, 100] {
        let mut clock = PlaybackClock::new();
        clock.map(Track::Audio, 0, clock.started_at.into_std(), 0);
        let mut previous = clock.initial_report();
        let ntp = |(seconds, fraction): (u32, u32)| (seconds as u64) << 32 | fraction as u64;
        for seconds in (5..=24 * 3600).step_by(5) {
            tokio::time::advance(Duration::from_secs(5)).await;
            let now = TokioInstant::now().into_std();
            let source = seconds * rate * (1_000_000 + ppm) / 1_000_000;
            let sample = clock.map(Track::Audio, source as u64, now, 0);
            assert_eq!(sample, source);
            let report = clock.periodic_report().unwrap();
            assert_eq!(ntp(report.ntp).wrapping_sub(ntp(previous.ntp)), 5 << 32);
            assert!(report.sample > previous.sample);
            assert!((report.sample - source).abs() < rate / 200);
            previous = report;
        }
    }
}

#[tokio::test(start_paused = true)]
async fn clock_distinguishes_suspension_from_network_backlog_and_keeps_video_alive() {
    let rate = MEDIA_CLOCK_RATE as i64;
    for queued in [false, true] {
        let mut clock = PlaybackClock::new();
        for track in [Track::Audio, Track::Video] {
            clock.map(track, 0, clock.started_at.into_std(), 0);
        }
        tokio::time::advance(Duration::from_secs(2)).await;
        assert!(clock.periodic_report().is_none());
        tokio::time::advance(Duration::from_secs(3)).await;
        let now = TokioInstant::now().into_std();
        for track in [Track::Audio, Track::Video] {
            clock.map(track, (3 * rate) as u64, now, 0);
            if queued {
                clock.map(track, (5 * rate) as u64, now, 0);
            }
        }
        let mut expected = if queued { 5 * rate } else { 3 * rate };
        if !queued {
            // A report exactly on the first delayed packet must not jump.
            assert!(clock.periodic_report().is_none());
            tokio::time::advance(Duration::from_millis(300)).await;
            expected += rate * 3 / 10;
            clock.map(
                Track::Audio,
                expected as u64,
                TokioInstant::now().into_std(),
                0,
            );
        }
        assert_eq!(clock.periodic_report().unwrap().sample, expected);

        tokio::time::advance(Duration::from_secs(5)).await;
        let next = expected + 5 * rate;
        clock.map(Track::Video, next as u64, TokioInstant::now().into_std(), 0);
        assert_eq!(clock.periodic_report().unwrap().sample, next);
        clock.reset_source(next);
        assert_eq!(clock.deadline(next), TokioInstant::now());
        let after_silence = next + AAC_SAMPLES_PER_FRAME as i64;
        assert_eq!(
            clock.map(
                Track::Audio,
                17,
                TokioInstant::now().into_std(),
                after_silence
            ),
            after_silence
        );
    }
}

#[tokio::test(start_paused = true)]
async fn future_source_timestamps_cannot_stall_silence_after_disconnect() {
    let mut clock = PlaybackClock::new();
    let next = 30 * MEDIA_CLOCK_RATE as i64;
    clock.reset_source(next);
    assert_eq!(next - clock.now(), AAC_SAMPLES_PER_FRAME as i64);
    assert!(clock.deadline(next) - TokioInstant::now() < Duration::from_millis(22));
}

#[test]
fn streamer_rejects_video_frames_when_video_is_disabled() {
    let mut config = test_config();
    config.video_qualities.clear();
    let frame = Bytes::from_static(&[
        0x01, 0, 0, 0, 0, 0, 0, 0, 1, 0x67, 0x42, 0xe0, 0x1f, 0, 0, 1, 0x65, 0x88, 0x84,
    ]);

    assert!(matches!(
        parse_streamer_media_frame(frame, &config),
        Err("video is disabled on this server")
    ));
}

#[test]
fn validator_rejects_h264_keyframe_without_idr() {
    let access_unit = [0, 0, 0, 1, 0x41, 0x9a, 0x22];
    assert_eq!(
        test_video_unit(&access_unit, true).unwrap_err(),
        "h264 keyframe has no idr slice"
    );
}

#[test]
fn rtsp_interleaved_channels_do_not_overlap_between_tracks() {
    let mut session = RtspSession {
        audio_setup: true,
        audio_channel: 0,
        ..RtspSession::default()
    };

    assert_eq!(
        select_rtsp_interleaved_channel(&session, Track::Video, Some(0)),
        2
    );
    assert_eq!(
        select_rtsp_interleaved_channel(&session, Track::Video, Some(2)),
        2
    );

    session.video_setup = true;
    session.video_channel = 2;
    assert_eq!(
        select_rtsp_interleaved_channel(&session, Track::Audio, Some(2)),
        0
    );

    let empty = RtspSession::default();
    assert_eq!(
        select_rtsp_interleaved_channel(&empty, Track::Video, Some(u8::MAX)),
        0
    );
}

#[test]
fn rtsp_live_tracks_match_advertised_order() {
    let session = RtspSession {
        video_advertised: true,
        video_setup: true,
        audio_setup: true,
        audio_channel: 2,
        video_rtp: RtpState {
            sequence: 10,
            timestamp: 20,
            ..RtpState::default()
        },
        audio_rtp: RtpState {
            sequence: 30,
            timestamp: 40,
            ..RtpState::default()
        },
        ..RtspSession::default()
    };
    assert_eq!(
        rtsp_rtp_info("rtsp://example.com/stream", &session),
        "url=rtsp://example.com/stream/trackID=0;seq=10;rtptime=20,url=rtsp://example.com/stream/trackID=1;seq=30;rtptime=40"
    );
    assert_eq!(
        select_rtsp_interleaved_channel(&session, Track::Video, None),
        0
    );
    assert_eq!(
        select_rtsp_interleaved_channel(&session, Track::Audio, None),
        2
    );

    let audio_only = RtspSession {
        audio_setup: true,
        audio_rtp: RtpState {
            sequence: 30,
            timestamp: 40,
            ..RtpState::default()
        },
        ..RtspSession::default()
    };
    assert_eq!(
        rtsp_rtp_info("rtsp://example.com/stream", &audio_only),
        "url=rtsp://example.com/stream/trackID=0;seq=30;rtptime=40"
    );
    assert_eq!(
        select_rtsp_interleaved_channel(&audio_only, Track::Audio, None),
        0
    );
}

#[tokio::test]
async fn batched_h264_keeps_rtp_packet_boundaries() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (client, accepted) =
        tokio::join!(tokio::net::TcpStream::connect(address), listener.accept());
    let mut client = client.unwrap();
    let (server, _) = accepted.unwrap();
    let (read_half, write_half) = server.into_split();
    drop(read_half);
    let writer = Arc::new(tokio::sync::Mutex::new(Some(write_half)));

    let mut access_unit = vec![0, 0, 0, 1, 0x65];
    access_unit.resize(4 + 1 + RTP_MAX_PAYLOAD_BYTES * 3, 0x55);
    let nal_payload_bytes = access_unit.len() - 5;
    access_unit.extend_from_slice(&[0, 0, 1, 0x0c, 0x80]);
    let expected_packets = nal_payload_bytes.div_ceil(RTP_MAX_PAYLOAD_BYTES - 2) + 1;
    let access_unit = test_video_unit(&access_unit, true).unwrap();
    let mut rtp = RtpState {
        sequence: 10,
        timestamp: 90_000,
        ..RtpState::default()
    };
    let mut sender = RtpPacketWriter::new(2, 4 + 12 + RTP_MAX_PAYLOAD_BYTES);
    sender
        .send_h264_access_unit(&writer, &access_unit, &mut rtp)
        .await
        .unwrap();
    drop(sender);
    drop(writer);

    let mut bytes = Vec::new();
    client.read_to_end(&mut bytes).await.unwrap();
    let mut offset = 0usize;
    let mut packets = 0usize;
    while offset < bytes.len() {
        assert_eq!(bytes[offset], b'$');
        assert_eq!(bytes[offset + 1], 2);
        let packet_len = u16::from_be_bytes([bytes[offset + 2], bytes[offset + 3]]) as usize;
        let packet = &bytes[offset + 4..offset + 4 + packet_len];
        assert_eq!(packet[0], 0x80);
        assert_eq!(packet[1] & 0x7f, RTP_VIDEO_PAYLOAD_TYPE);
        assert_eq!(
            u16::from_be_bytes([packet[2], packet[3]]),
            10 + packets as u16
        );
        assert_eq!(
            u32::from_be_bytes([packet[4], packet[5], packet[6], packet[7]]),
            90_000
        );
        packets += 1;
        assert_eq!(packet[1] & 0x80 != 0, packets == expected_packets);
        if packets == expected_packets {
            assert_eq!(&packet[12..], &[0x0c, 0x80]);
        }
        offset += 4 + packet_len;
    }

    assert_eq!(packets, expected_packets);
    assert_eq!(rtp.packet_count as usize, expected_packets);
    assert_eq!(rtp.sequence, 10 + expected_packets as u16);
}

#[tokio::test]
async fn cancelling_a_media_write_closes_the_writer_before_other_writes() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut client = tokio::net::TcpStream::connect(listener.local_addr().unwrap())
        .await
        .unwrap();
    let (server, _) = listener.accept().await.unwrap();
    let (_read_half, write_half) = server.into_split();
    let writer = Arc::new(tokio::sync::Mutex::new(Some(write_half)));
    let mut packet_writer = RtpPacketWriter::new(2, 16 * 1024);
    let mut rtp = RtpState::default();
    let mut access_unit = vec![0x61; H264_HARD_MAX_ACCESS_UNIT_BYTES];
    access_unit[..4].copy_from_slice(&[0, 0, 0, 1]);
    let access_unit =
        H264AccessUnit::parse(access_unit.into(), false, H264_HARD_MAX_ACCESS_UNIT_BYTES).unwrap();
    {
        let send = packet_writer.send_h264_access_unit(&writer, &access_unit, &mut rtp);
        tokio::pin!(send);
        // Stop while the large write waits for socket readiness or a cooperative yield.
        let poll = std::future::poll_fn(|cx| {
            std::task::Poll::Ready(std::future::Future::poll(send.as_mut(), cx))
        })
        .await;
        assert!(poll.is_pending());
        assert!(writer.try_lock().is_err());
    }
    assert!(writer.lock().await.is_none());
    assert!(
        packet_writer
            .send_h264_access_unit(&writer, &access_unit, &mut rtp)
            .await
            .is_err()
    );
    tokio::time::timeout(Duration::from_secs(2), client.read_to_end(&mut Vec::new()))
        .await
        .unwrap()
        .unwrap();
}

#[test]
fn rtcp_sender_report_contains_counts_and_cname() {
    let rtp = RtpState {
        ssrc: 0x1234_5678,
        sequence: 7,
        timestamp: 9,
        packet_count: 11,
        octet_count: 13,
    };
    let mut packet = Vec::new();
    build_rtcp_sender_report(
        &mut packet,
        3,
        (0x1122_3344, 0x5566_7788),
        0x99aa_bbcc,
        &rtp,
        "test",
    );

    assert_eq!(&packet[..4], &[b'$', 3, 0, 44]);
    assert_eq!(&packet[4..8], &[0x80, 200, 0, 6]);
    assert_eq!(&packet[8..12], &rtp.ssrc.to_be_bytes());
    assert_eq!(&packet[12..16], &0x1122_3344u32.to_be_bytes());
    assert_eq!(&packet[16..20], &0x5566_7788u32.to_be_bytes());
    assert_eq!(&packet[20..24], &0x99aa_bbccu32.to_be_bytes());
    assert_eq!(&packet[24..28], &11u32.to_be_bytes());
    assert_eq!(&packet[28..32], &13u32.to_be_bytes());
    assert_eq!(&packet[32..36], &[0x81, 202, 0, 3]);
    assert_eq!(&packet[36..40], &rtp.ssrc.to_be_bytes());
    assert!(packet.windows(4).any(|bytes| bytes == b"test"));
}

#[tokio::test(start_paused = true)]
async fn silence_deadlines_do_not_accumulate_fractional_sample_error() {
    let start = TokioInstant::now();
    let timeline = PlaybackClock::new();
    for frames in [1, 3, 168_750, 12_150_000] {
        let sample = frames * AAC_SAMPLES_PER_FRAME as i64;
        let elapsed = timeline.deadline(sample) - start;
        assert_eq!(
            elapsed.as_nanos(),
            sample as u128 * 1_000_000_000 / AAC_SAMPLE_RATE as u128
        );
    }
}
