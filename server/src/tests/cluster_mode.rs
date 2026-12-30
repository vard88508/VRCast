use super::*;
use crate::timing::RelayClock;

#[test]
fn relay_skips_a_tunnel_burst_but_keeps_live_audio_and_waits_for_an_idr() {
    let mut relay = RelayClock::default();
    let start = Instant::now();
    let pts = |ms: u64| 5_000_000_000 + ms * MEDIA_CLOCK_RATE as u64 / 1000;
    assert!(relay.allows(Track::Video, pts(0), start, true));
    let now = start + Duration::from_secs(3);
    // A pause alone isn't a backlog. Several seconds arriving at once are.
    assert!(relay.allows(Track::Audio, pts(20), now, false));
    assert!(!relay.allows(Track::Video, pts(500), now, false));
    assert!(!relay.allows(Track::Video, pts(1000), now, true));
    assert!(!relay.allows(Track::Audio, pts(1500), now, false));
    // A series of buffered frames is not a single jump to the live edge.
    assert!(!relay.allows(Track::Video, pts(2000), now, true));
    assert!(!relay.allows(Track::Audio, pts(2200), now, false));
    assert!(relay.allows(Track::Audio, pts(3000), now, false));
    assert!(!relay.allows(Track::Video, pts(3000), now, false));
    let now = now + Duration::from_secs(1);
    assert!(relay.allows(Track::Video, pts(4000), now, true));
    assert!(relay.allows(Track::Video, pts(4033), now, false));
}

async fn eventually(mut ready: impl FnMut() -> bool) {
    tokio::time::timeout(Duration::from_secs(8), async {
        while !ready() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("cluster state did not converge");
}

#[test]
fn cluster_mode_is_explicit_and_never_uses_a_wildcard_listener() {
    let dir = ConfigTestDir::new();
    let load = |enabled: &str, bind: &str, peers: &str| {
        Config::from_sources(
            &dir.0,
            [
                ("CLUSTER_MODE", enabled),
                ("CLUSTER_BIND_ADDR", bind),
                ("CLUSTER_PEERS", peers),
            ]
            .map(|(k, v)| (k.to_owned(), v.to_owned())),
        )
    };
    assert!(load("false", "unused", "unused").unwrap().cluster.is_none());
    assert!(
        load("TRUE", "127.0.0.1:7443", "127.0.0.2:7443")
            .unwrap()
            .cluster
            .is_some()
    );
    for (bind, peers) in [
        ("0.0.0.0:7443", "127.0.0.2:7443"),
        ("127.0.0.1:7443", ""),
        ("127.0.0.1:7443", "127.0.0.1:8888"),
        ("127.0.0.1:7443", "127.0.0.2:7443,127.0.0.2:7443"),
    ] {
        assert!(load("true", bind, peers).is_err());
    }
}

// Generate disposable identities rather than shipping a usable cluster private key.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires openssl on PATH and TCP loopback on 127.0.0.1 and 127.0.0.2"]
async fn two_node_cluster() {
    const VIEWER_LIMIT: usize = 3; // First audio listener, first video listener, then another audio listener.
    let dir = ConfigTestDir::new();
    fs::write(
        dir.0.join("openssl.cnf"),
        "[req]\ndistinguished_name=dn\n[dn]\n",
    )
    .unwrap();
    let openssl = |args: &[&str]| {
        let out = std::process::Command::new("openssl")
            .current_dir(&dir.0)
            .env("OPENSSL_CONF", dir.0.join("openssl.cnf"))
            .args(args)
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
    };
    openssl(&[
        "req",
        "-x509",
        "-newkey",
        "ec",
        "-pkeyopt",
        "ec_paramgen_curve:P-256",
        "-nodes",
        "-days",
        "1",
        "-subj",
        "/CN=test-ca",
        "-keyout",
        "ca.key",
        "-out",
        "ca.pem",
        "-addext",
        "basicConstraints=critical,CA:TRUE",
    ]);
    let mut addrs = Vec::new();
    for (i, ip) in ["127.0.0.1", "127.0.0.2"].iter().enumerate() {
        let listener = TcpListener::bind((*ip, 0)).await.unwrap();
        addrs.push(listener.local_addr().unwrap());
        openssl(&[
            "req",
            "-new",
            "-newkey",
            "ec",
            "-pkeyopt",
            "ec_paramgen_curve:P-256",
            "-nodes",
            "-subj",
            "/CN=node",
            "-keyout",
            &format!("{i}.key"),
            "-out",
            "node.csr",
        ]);
        fs::write(dir.0.join("extensions"),format!("subjectAltName=IP:{ip}\nextendedKeyUsage=clientAuth,serverAuth\nbasicConstraints=critical,CA:FALSE\n")).unwrap();
        openssl(&[
            "x509",
            "-req",
            "-in",
            "node.csr",
            "-CA",
            "ca.pem",
            "-CAkey",
            "ca.key",
            "-set_serial",
            &(i + 1).to_string(),
            "-days",
            "1",
            "-extfile",
            "extensions",
            "-out",
            &format!("{i}.pem"),
        ]);
    }
    let mut nodes = Vec::new();
    let mut services = Vec::new();
    for i in 0..2 {
        let mut cfg = test_config();
        cfg.max_listeners_per_ip = 0;
        cfg.max_streamers = 0;
        cfg.max_listeners_per_stream = VIEWER_LIMIT;
        cfg.max_listeners_total = 0;
        cfg.streamer_idle_timeout = Duration::from_secs(90);
        cfg.cluster = Some(
            cluster::Settings::parse(
                &addrs[i].to_string(),
                &addrs[1 - i].to_string(),
                dir.0.join("ca.pem"),
                dir.0.join(format!("{i}.pem")),
                dir.0.join(format!("{i}.key")),
            )
            .unwrap(),
        );
        let wrong_identity = cluster::Settings::parse(
            &addrs[1 - i].to_string(),
            &addrs[i].to_string(),
            dir.0.join("ca.pem"),
            dir.0.join(format!("{i}.pem")),
            dir.0.join(format!("{i}.key")),
        )
        .unwrap();
        assert!(cluster::Cluster::new(&wrong_identity).is_err());
        let state = test_state(cfg);
        services.push(Some(
            state.cluster.as_ref().unwrap().start(&state).await.unwrap(),
        ));
        let (http, _) = test_http_server(state.clone()).await;
        let (rtsp, _) = test_rtsp_server(state.clone()).await;
        nodes.push((state, http, rtsp));
    }
    let code = "a".repeat(32);
    let key = hash_code(&code);
    for (origin, edge) in [(0, 1), (1, 0)] {
        let (status, mut publisher) = test_stream_connect(nodes[origin].1, &code, "").await;
        assert!(status.contains("101"), "{status}");
        start_test_stream(
            &mut publisher,
            r#"{"mode":"video","video_quality":"1280x720*30/2000"}"#,
        )
        .await;
        let idr = [
            0, 0, 1, 0x67, 0x42, 0xe0, 0x1f, 0, 0, 1, 0x68, 0xce, 0x3c, 0x80, 0, 0, 1, 0x65, 0x89,
        ];
        let frame = |ts: u32| [&[1][..], &ts.to_be_bytes(), &idr].concat();
        // Join after the video counter has wrapped but the audio counter has not.
        let video_ts = H264_CLOCK_RATE.wrapping_mul(48_000);
        let audio_ts = AAC_SAMPLE_RATE.wrapping_mul(48_000);
        send_ws(
            &mut publisher,
            2,
            &frame(video_ts.wrapping_sub(H264_CLOCK_RATE)),
        )
        .await;
        let info = || async {
            serde_json::from_str::<serde_json::Value>(&http_get(nodes[edge].1, "/info").await.1)
                .unwrap()
        };
        tokio::time::timeout(Duration::from_secs(15), async {
            while info().await["video_streams"] != 1 {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        })
        .await
        .unwrap();
        expect_duplicate_publisher(nodes[edge].1, &code).await;
        let uri = format!("rtsp://{}/{key}", nodes[edge].2);
        let mut viewers = Vec::new();
        let mut video_play = String::new();
        let channel = nodes[origin]
            .0
            .channels
            .read()
            .unwrap()
            .get(&key)
            .unwrap()
            .clone();
        assert_eq!(channel.audio_tx.receiver_count(), 0);
        for n in 0..=VIEWER_LIMIT {
            let mut socket =
                BufReader::new(tokio::net::TcpStream::connect(nodes[edge].2).await.unwrap());
            let audio = n != 1;
            let url = if audio {
                format!("{uri}/audio")
            } else {
                uri.clone()
            };
            let sdp = expect_rtsp(&mut socket, "DESCRIBE", &url, "", 200).await;
            assert_eq!(sdp.contains(TEST_VIDEO_FMTP), !audio);
            if n == VIEWER_LIMIT {
                expect_setup(&mut socket, &url, 0, 453).await;
                break;
            }
            expect_setup(&mut socket, &url, 0, 200).await;
            if !audio {
                expect_setup(&mut socket, &url, 1, 200).await;
            }
            let play = expect_rtsp(&mut socket, "PLAY", &url, "", 200).await;
            if !audio {
                video_play = play;
            }
            viewers.push(socket);
            if n == 0 {
                eventually(|| channel.audio_tx.receiver_count() == 1).await;
                assert_eq!(channel.video_tx.receiver_count(), 0);
            }
        }
        assert_eq!(info().await["audio_listeners"], VIEWER_LIMIT - 1);
        let origin_cluster = nodes[origin].0.cluster.as_ref().unwrap();
        assert_eq!(origin_cluster.remote_listeners(&key), VIEWER_LIMIT);
        assert_eq!(channel.audio_tx.receiver_count(), 1);
        eventually(|| channel.video_tx.receiver_count() == 1).await;
        let aac = &[0x21, 0x12, 0x34, 0x56];
        send_ws(&mut publisher, 2, &frame(video_ts)).await;
        send_ws(
            &mut publisher,
            2,
            &[&[0][..], &audio_ts.to_be_bytes(), aac].concat(),
        )
        .await;
        tokio::time::timeout(Duration::from_secs(5), async {
            let (mut video, mut audio) = (None, None);
            let mut idr_received = false;
            while !idr_received || audio.is_none() {
                let (ch, packet) = read_interleaved(&mut viewers[1]).await;
                match ch {
                    0 => {
                        idr_received |= packet.ends_with(&[0x65, 0x89]);
                        video.get_or_insert(packet);
                    }
                    2 if packet.ends_with(aac) => audio = Some(packet),
                    _ => {}
                }
            }
            assert_coincident_start(&video_play, &audio.unwrap(), &video.unwrap());
            while !read_interleaved(&mut viewers[0]).await.1.ends_with(aac) {}
        })
        .await
        .unwrap();
        let url = format!("rtsp://{}/{key}/audio", nodes[origin].2);
        let mut local = BufReader::new(
            tokio::net::TcpStream::connect(nodes[origin].2)
                .await
                .unwrap(),
        );
        expect_rtsp(&mut local, "DESCRIBE", &url, "", 200).await;
        expect_setup(&mut local, &url, 0, 453).await;
        drop(viewers.swap_remove(1));
        eventually(|| channel.video_tx.receiver_count() == 0).await;
        assert_eq!(channel.audio_tx.receiver_count(), 1);
        // The last viewer can leave between a new SETUP's cluster reservation
        // and its local channel registration. That reservation isn't a receiver.
        let edge_state = &nodes[edge].0;
        let pending = edge_state
            .cluster
            .as_ref()
            .unwrap()
            .reserve(
                edge_state,
                cluster::Claim::Viewer(Arc::from(key.as_str()), StreamMode::Audio),
            )
            .await
            .ok()
            .unwrap();
        drop(viewers);
        eventually(|| {
            !edge_state.channels.read().unwrap().contains_key(&key)
                && origin_cluster.remote_listeners(&key) == 1
                && channel.audio_tx.receiver_count() == 0
        })
        .await;
        let mut next = BufReader::new(tokio::net::TcpStream::connect(nodes[edge].2).await.unwrap());
        expect_rtsp(&mut next, "DESCRIBE", &uri, "", 200).await;
        expect_setup(&mut next, &uri, 0, 200).await;
        expect_rtsp(&mut next, "PLAY", &uri, "", 200).await;
        drop(pending);
        eventually(|| channel.video_tx.receiver_count() == 1).await;
        send_ws(
            &mut publisher,
            2,
            &frame(video_ts.wrapping_add(H264_CLOCK_RATE)),
        )
        .await;
        tokio::time::timeout(Duration::from_secs(5), async {
            while !read_interleaved(&mut next).await.1.ends_with(&[0x65, 0x89]) {}
        })
        .await
        .unwrap();
        drop(next);
        eventually(|| {
            channel.audio_tx.receiver_count() == 0 && origin_cluster.remote_listeners(&key) == 0
        })
        .await;
        drop(publisher);
        tokio::time::timeout(Duration::from_secs(5), async {
            while info().await["video_streams"] != 0 {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap();
    }
    // An /audio session opened before its remote publisher is not tied to a generation.
    let url = format!("rtsp://{}/{key}/audio", nodes[1].2);
    let mut waiting = BufReader::new(tokio::net::TcpStream::connect(nodes[1].2).await.unwrap());
    expect_rtsp(&mut waiting, "DESCRIBE", &url, "", 200).await;
    expect_setup(&mut waiting, &url, 0, 200).await;
    expect_rtsp(&mut waiting, "PLAY", &url, "", 200).await;
    // Both halves still accept the same ID while disconnected. After reconnection
    // only the publisher on the lower private endpoint keeps the ID.
    drop(services[1].take());
    eventually(|| {
        nodes
            .iter()
            .all(|(s, _, _)| s.cluster.as_ref().unwrap().connected_peers() == 0)
    })
    .await;
    let mut publishers = Vec::new();
    for (_, http, _) in &nodes {
        let (status, mut publisher) = test_stream_connect(*http, &code, "").await;
        assert!(status.contains("101"), "{status}");
        start_test_stream(&mut publisher, r#"{"mode":"audio"}"#).await;
        publishers.push(publisher);
    }
    let b = &nodes[1].0;
    services[1] = Some(b.cluster.as_ref().unwrap().start(b).await.unwrap());
    eventually(|| {
        nodes[0].0.streams.audio.load(Ordering::Acquire) == 1
            && nodes[1].0.streams.audio.load(Ordering::Acquire) == 0
            && b.cluster.as_ref().unwrap().totals()[0] == 1
    })
    .await;
    let source = nodes[0]
        .0
        .channels
        .read()
        .unwrap()
        .get(&key)
        .unwrap()
        .clone();
    eventually(|| source.audio_tx.receiver_count() == 1).await;
    let live = [0x21, 0x12, 0x34, 0x78];
    send_ws(
        &mut publishers[0],
        2,
        &[&[0, 0, 0, 0, 0][..], &live].concat(),
    )
    .await;
    tokio::time::timeout(Duration::from_secs(5), async {
        while !read_interleaved(&mut waiting).await.1.ends_with(&live) {}
    })
    .await
    .unwrap();
    let other_code = "b".repeat(STREAM_CODE_BYTES);
    let other_key = hash_code(&other_code);
    replace_stream_blacklist(b, HashSet::from([key.clone(), other_key.clone()]));
    eventually(|| nodes[0].0.streams.audio.load(Ordering::Acquire) == 0).await;
    let ip = "127.0.0.1".parse().unwrap();
    eventually(|| {
        streamer_ip_is_blocked(b, ip) && nodes[0].0.cluster.as_ref().unwrap().remote_block("", ip)
    })
    .await;
    let (status, _) = test_stream_connect(nodes[0].1, &other_code, "").await;
    assert!(status.starts_with("HTTP/1.1 403"));
    eventually(|| b.blocked_streamer_ips.read().unwrap().by_ip[&ip].contains(&other_key)).await;
    replace_stream_blacklist(b, HashSet::from([other_key]));
    assert!(streamer_ip_is_blocked(b, ip));
    replace_stream_blacklist(b, HashSet::new());
    eventually(|| !nodes[0].0.cluster.as_ref().unwrap().remote_block("", ip)).await;
    // Leave three slots on A. B can spend exactly those three (not a fresh budget).
    let test_ip = "192.0.2.10".parse().unwrap();
    let a = nodes[0].0.cluster.as_ref().unwrap();
    let b = b.cluster.as_ref().unwrap();
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs()
        % 60;
    if now >= 58 {
        tokio::time::sleep(Duration::from_secs(61 - now)).await;
    }
    for _ in 0..117 {
        assert!(a.allow_http(test_ip, 120).await);
    }
    for _ in 0..3 {
        assert!(b.allow_http(test_ip, 120).await);
    }
    assert!(!b.allow_http(test_ip, 120).await);
    assert!(!a.allow_http(test_ip, 120).await);
}
