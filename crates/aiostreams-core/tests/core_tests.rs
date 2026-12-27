use std::collections::HashMap;

use aiostreams_core::crypto::{
    decrypt_string, encrypt_string, is_encrypted, IdParser, IdType,
};
use aiostreams_core::formatter::{Formatter, FormatterContext};
use aiostreams_core::models::{
    Addon, DeduplicatorConfig, FormatterConfig, FormatterDefinitions, FormatterTemplate,
    ParsedStream, Preset, PresetRef, ResultLimitOptions, SortCriteria, SortCriterion,
    StreamContext, StreamExpressionEntry, StreamServiceInfo, TorrentInfo, UserData,
};
use aiostreams_core::parser::{select_streams, FileParser};
use aiostreams_core::streams::{StreamDeduplicator, StreamFilterer, StreamLimiter, StreamSorter};
use aiostreams_core::Database;

fn make_addon(id: &str, name: &str) -> Addon {
    Addon {
        instance_id: Some(format!("{id}0001")),
        preset: PresetRef {
            id: id.to_string(),
            preset_type: id.to_string(),
            options: HashMap::new(),
        },
        manifest_url: format!("https://{id}.example.com/manifest.json"),
        enabled: true,
        resources: None,
        media_types: None,
        name: name.to_string(),
        identifier: None,
        display_identifier: None,
        timeout: 10_000,
        library: None,
        format_passthrough: None,
        result_passthrough: None,
        pin_position: None,
        service_wrapped: None,
        headers: None,
        ip: None,
    }
}

#[allow(clippy::too_many_arguments)]
fn make_stream(
    id: &str,
    addon_id: &str,
    filename: &str,
    res: &str,
    quality: &str,
    size: u64,
    service: Option<(&str, bool)>,
    info_hash: Option<&str>,
) -> ParsedStream {
    let mut pf = FileParser::parse(filename);
    pf.resolution = Some(res.to_string());
    pf.quality = Some(quality.to_string());
    ParsedStream {
        id: id.to_string(),
        proxied: Some(false),
        addon: make_addon(addon_id, addon_id),
        parsed_file: Some(pf),
        message: None,
        regex_matched: None,
        ranked_regexes_matched: None,
        regex_score: None,
        keyword_matched: None,
        stream_expression_matched: None,
        ranked_stream_expressions_matched: None,
        stream_expression_score: None,
        size: Some(size),
        folder_size: None,
        stream_type: if service.is_some() {
            "debrid".to_string()
        } else {
            "p2p".to_string()
        },
        indexer: Some("1337x".to_string()),
        age: Some(12.0),
        torrent: info_hash.map(|h| TorrentInfo {
            info_hash: Some(h.to_string()),
            seeders: Some(50),
            ..Default::default()
        }),
        country_whitelist: None,
        not_web_ready: None,
        binge_group: None,
        request_headers: None,
        response_headers: None,
        video_hash: None,
        subtitles: None,
        filename: Some(filename.to_string()),
        folder_name: None,
        service: service.map(|(sid, cached)| StreamServiceInfo {
            id: sid.to_string(),
            cached,
        }),
        duration: Some(7_200_000),
        bitrate: Some(25_000_000),
        library: None,
        id_matched: None,
        seadex: None,
        passthrough: None,
        url: Some(format!("https://cdn.example.com/{id}.mkv")),
        nzb_url: None,
        info_url: None,
        release_key: None,
        failover_variants: None,
        servers: None,
        rar_urls: None,
        zip_urls: None,
        seven_zip_urls: None,
        tgz_urls: None,
        tar_urls: None,
        yt_id: None,
        external_url: None,
        preloading: None,
        error: None,
        original_name: None,
        original_description: None,
        extra: None,
        other_behavior_hints: None,
    }
}

#[test]
fn test_crypto_roundtrip() {
    let key = [0x11u8; 32];
    let payload = r#"{"hello":"world","nums":[1,2,3]}"#;
    let encrypted = encrypt_string(payload, Some(&key)).expect("encrypt");
    assert!(is_encrypted(&encrypted));
    let decrypted = decrypt_string(&encrypted, Some(&key)).expect("decrypt");
    assert_eq!(decrypted, payload);

    let wrong_key = [0x22u8; 32];
    assert!(decrypt_string(&encrypted, Some(&wrong_key)).is_err());
}

#[test]
fn test_id_parser() {
    let imdb = IdParser::parse("tt1375666", "movie").expect("imdb");
    assert_eq!(imdb.id_type, IdType::ImdbId);
    assert_eq!(imdb.value, "tt1375666");
    assert_eq!(imdb.season, None);

    let imdb_ep = IdParser::parse("tt0903747:2:5", "series").expect("imdb ep");
    assert_eq!(imdb_ep.season.as_deref(), Some("2"));
    assert_eq!(imdb_ep.episode.as_deref(), Some("5"));
    assert_eq!(imdb_ep.generate(Some("2"), Some("6")), "tt0903747:2:6");

    let mal = IdParser::parse("mal:5114:12", "series").expect("mal");
    assert_eq!(mal.id_type, IdType::MalId);
    assert_eq!(mal.value, "5114");
    assert_eq!(mal.episode.as_deref(), Some("12"));
}

#[test]
fn test_file_parser() {
    let pf = FileParser::parse(
        "Dune.Part.Two.2024.2160p.UHD.BluRay.REMUX.DV.HDR10+.TrueHD.Atmos.7.1.HEVC-FraMeSToR.mkv",
    );
    assert_eq!(pf.resolution.as_deref(), Some("2160p"));
    assert_eq!(pf.quality.as_deref(), Some("BluRay REMUX"));
    assert_eq!(pf.encode.as_deref(), Some("HEVC"));
    assert_eq!(pf.release_group.as_deref(), Some("FraMeSToR"));
    assert_eq!(pf.year.as_deref(), Some("2024"));
    assert!(pf.visual_tags.contains(&"DV".to_string()));
    assert!(pf.visual_tags.contains(&"HDR10+".to_string()));
    assert!(pf.audio_tags.contains(&"TrueHD".to_string()));
    assert!(pf.audio_tags.contains(&"Atmos".to_string()));
    assert!(pf.audio_channels.contains(&"7.1".to_string()));

    let ep = FileParser::parse("Severance.S02E04.1080p.ATVP.WEB-DL.DDP5.1.H264-NTb.mkv");
    assert_eq!(ep.seasons, Some(vec![2]));
    assert_eq!(ep.episodes, Some(vec![4]));
    assert_eq!(ep.resolution.as_deref(), Some("1080p"));
    assert_eq!(ep.quality.as_deref(), Some("WEB-DL"));
    assert_eq!(ep.encode.as_deref(), Some("AVC"));
    assert_eq!(ep.season_pack, Some(false));
}

#[test]
fn test_stream_expression_language() {
    let user_data = UserData::default();
    let ctx = StreamContext::new("tt1375666", "movie", &user_data);
    let streams = vec![
        make_stream(
            "s1",
            "torrentio",
            "Movie.2024.2160p.BluRay.REMUX.HEVC-GRP.mkv",
            "2160p",
            "BluRay REMUX",
            40_000_000_000,
            Some(("realdebrid", true)),
            Some("aaaa1111"),
        ),
        make_stream(
            "s2",
            "comet",
            "Movie.2024.1080p.WEB-DL.AVC-GRP.mkv",
            "1080p",
            "WEB-DL",
            4_000_000_000,
            Some(("realdebrid", false)),
            Some("bbbb2222"),
        ),
    ];

    let (cached_2160, _) =
        select_streams(&streams, "cached(resolution(streams, '2160p'))", &ctx).expect("sel");
    assert_eq!(cached_2160.len(), 1);
    assert_eq!(cached_2160[0].id, "s1");

    let (sized, _) =
        select_streams(&streams, "size(streams, 1GB, 10GB)", &ctx).expect("sel size");
    assert_eq!(sized.len(), 1);
    assert_eq!(sized[0].id, "s2");

    let (cond, _) = select_streams(
        &streams,
        "count(cached(streams)) > 0 ? cached(streams) : uncached(streams)",
        &ctx,
    )
    .expect("sel ternary");
    assert_eq!(cond.len(), 1);
    assert_eq!(cond[0].id, "s1");
}

#[test]
fn test_formatter_engine() {
    let user_data = UserData {
        formatter: FormatterConfig {
            id: "custom".to_string(),
            selected_saved: None,
            definitions: Some(FormatterDefinitions {
                custom: Some(FormatterTemplate {
                    name: "{service.shortName::exists[\"[{service.shortName}\"||\"[\"]}{service.cached[\"⚡] \"||\"⏳] \"]}{addon.name} {?{stream.resolution}?}".to_string(),
                    description: "{?🎥 {stream.quality} ?}{stream.size::>0[\"📦 {stream.size::sbytes}\"||\"\"]}".to_string(),
                }),
                overrides: None,
                saved: None,
            }),
        },
        ..Default::default()
    };
    let ctx = FormatterContext {
        user_data,
        addon_name: "AIOStreams-RS".to_string(),
        media_type: "movie".to_string(),
        is_anime: false,
        query_type: "movie".to_string(),
        season: None,
        episode: None,
        metadata: None,
        max_se_score: 0.0,
        max_regex_score: 0.0,
    };
    let stream = make_stream(
        "s1",
        "Torrentio",
        "Movie.2024.2160p.BluRay.HEVC-GRP.mkv",
        "2160p",
        "BluRay",
        10_737_418_240,
        Some(("realdebrid", true)),
        None,
    );
    let fmt = Formatter::from_context(ctx);
    let out = fmt.format(&stream);
    assert!(out.name.contains("[RD⚡] Torrentio 2160p"));
    assert!(out.description.contains("🎥 BluRay"));
    assert!(out.description.contains("📦 10.00 GB"));
}

#[test]
fn test_filter_dedup_sort_limit_pipeline() {
    let user_data = UserData {
        presets: Some(vec![
            Preset {
                preset_type: "torrentio".to_string(),
                instance_id: "torrentio".to_string(),
                enabled: true,
                options: HashMap::new(),
                category: None,
            },
            Preset {
                preset_type: "comet".to_string(),
                instance_id: "comet".to_string(),
                enabled: true,
                options: HashMap::new(),
                category: None,
            },
        ]),
        preferred_resolutions: Some(vec!["2160p".to_string(), "1080p".to_string()]),
        excluded_resolutions: Some(vec!["480p".to_string()]),
        deduplicator: Some(DeduplicatorConfig {
            enabled: Some(true),
            keys: Some(vec!["filename".to_string(), "infoHash".to_string()]),
            ..Default::default()
        }),
        sort_criteria: SortCriteria {
            global: vec![
                SortCriterion {
                    key: "cached".to_string(),
                    direction: "desc".to_string(),
                },
                SortCriterion {
                    key: "resolution".to_string(),
                    direction: "desc".to_string(),
                },
            ],
            ..Default::default()
        },
        result_limits: Some(ResultLimitOptions {
            global: Some(2),
            ..Default::default()
        }),
        excluded_stream_expressions: Some(vec![StreamExpressionEntry {
            expression: "size(streams, 0, 100MB)".to_string(),
            enabled: true,
        }]),
        ..Default::default()
    };

    let ctx = StreamContext::new("tt1375666", "movie", &user_data);
    let streams = vec![
        make_stream(
            "dup_a",
            "torrentio",
            "Inception.2010.2160p.BluRay.HEVC-GRP.mkv",
            "2160p",
            "BluRay",
            20_000_000_000,
            Some(("realdebrid", true)),
            Some("deadbeef"),
        ),
        make_stream(
            "dup_b",
            "comet",
            "Inception.2010.2160p.BluRay.HEVC-GRP.mkv",
            "2160p",
            "BluRay",
            20_000_000_000,
            Some(("realdebrid", true)),
            Some("deadbeef"),
        ),
        make_stream(
            "low_res",
            "comet",
            "Inception.2010.480p.WEBRip.mkv",
            "480p",
            "WEBRip",
            900_000_000,
            Some(("realdebrid", true)),
            Some("11112222"),
        ),
        make_stream(
            "uncached_1080",
            "comet",
            "Inception.2010.1080p.WEB-DL.mkv",
            "1080p",
            "WEB-DL",
            5_000_000_000,
            Some(("realdebrid", false)),
            Some("33334444"),
        ),
    ];

    let filterer = StreamFilterer::new(user_data.clone());
    let filtered = filterer.filter(streams, &ctx);
    assert_eq!(filtered.len(), 3); // 480p removed

    let deduped = StreamDeduplicator::new(user_data.clone()).deduplicate(filtered);
    assert_eq!(deduped.len(), 2); // dup_a and dup_b collapsed into torrentio winner

    let sorted = StreamSorter::new(user_data.clone()).sort(deduped, &ctx);
    assert_eq!(sorted[0].id, "dup_a");
    assert_eq!(sorted[1].id, "uncached_1080");

    let sel_filtered = filterer.apply_stream_expression_filters(sorted, &ctx);
    let limited = StreamLimiter::new(user_data).limit(sel_filtered);
    assert_eq!(limited.len(), 2);
}

#[tokio::test]
async fn test_sqlite_user_lifecycle() {
    let db = Database::open(":memory:").expect("open in-memory db");
    db.ping().await.expect("ping");

    let cfg = UserData {
        addon_name: Some("My Rust AIO".to_string()),
        ..Default::default()
    };
    let creds = db
        .create_user(cfg, "supersecret123")
        .await
        .expect("create user");

    assert!(db.check_user_exists(&creds.uuid).await.expect("exists"));
    let loaded = db
        .get_user(&creds.uuid, &creds.encrypted_password)
        .await
        .expect("get user");
    assert_eq!(loaded.addon_name.as_deref(), Some("My Rust AIO"));

    let mut updated_cfg = loaded;
    updated_cfg.addon_name = Some("Updated AIO".to_string());
    db.update_user(&creds.uuid, "supersecret123", updated_cfg)
        .await
        .expect("update user");

    let reloaded = db
        .get_user(&creds.uuid, "supersecret123")
        .await
        .expect("reload");
    assert_eq!(reloaded.addon_name.as_deref(), Some("Updated AIO"));

    db.set_alias("my-alias", &creds.uuid, &creds.encrypted_password)
        .await
        .expect("alias");
    let resolved = db.resolve_alias("my-alias").await.expect("resolve").unwrap();
    assert_eq!(resolved.0, creds.uuid);

    db.delete_user(&creds.uuid, "supersecret123")
        .await
        .expect("delete");
    assert!(!db.check_user_exists(&creds.uuid).await.expect("exists"));
}
