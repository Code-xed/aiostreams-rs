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

#[test]
fn test_nab_xml_parsing() {
    use aiostreams_core::builtins::parse_nab_xml;

    let torznab_xml = r#"<?xml version="1.0" encoding="UTF-8"?>
<rss version="2.0" xmlns:torznab="http://torznab.com/schemas/2015/feed">
  <channel>
    <item>
      <title>Inception.2010.2160p.REMUX.mkv</title>
      <torznab:attr name="infohash" value="ABCDEF1234567890ABCDEF1234567890ABCDEF12" />
      <torznab:attr name="seeders" value="88" />
      <torznab:attr name="size" value="52000000000" />
    </item>
  </channel>
</rss>"#;
    let items = parse_nab_xml(torznab_xml, false);
    assert_eq!(items.len(), 1);
    assert_eq!(
        items[0].info_hash.as_deref(),
        Some("abcdef1234567890abcdef1234567890abcdef12")
    );
    assert_eq!(items[0].seeders, Some(88));
    assert_eq!(items[0].size, Some(52_000_000_000));

    let newznab_xml = r#"<?xml version="1.0" encoding="UTF-8"?>
<rss version="2.0" xmlns:newznab="http://www.newznab.com/DTD/2010/feeds/attributes/">
  <channel>
    <item>
      <title>Inception.2010.1080p.WEB-DL</title>
      <enclosure url="https://nzb.example.com/get/123.nzb" length="8500000000" type="application/x-nzb" />
      <newznab:attr name="size" value="8500000000" />
    </item>
  </channel>
</rss>"#;
    let nzb_items = parse_nab_xml(newznab_xml, true);
    assert_eq!(nzb_items.len(), 1);
    assert_eq!(
        nzb_items[0].nzb_url.as_deref(),
        Some("https://nzb.example.com/get/123.nzb")
    );
    assert_eq!(nzb_items[0].size, Some(8_500_000_000));
}

#[test]
fn test_poster_services_and_catalog_rewrite() {
    use aiostreams_core::models::MetaPreview;
    use aiostreams_core::poster::{apply_poster_to_catalog, create_poster_service_from_params};

    let params = HashMap::new();
    let rpdb = create_poster_service_from_params("rpdb", "t0-free-rpdb", &params)
        .expect("rpdb poster service");
    assert_eq!(
        rpdb.get_poster_url("movie", "tt1375666").as_deref(),
        Some("https://api.ratingposterdb.com/t0-free-rpdb/imdb/poster-default/tt1375666.jpg?fallback=true")
    );

    let custom =
        create_poster_service_from_params("custom", "https://posters.local/{id}.jpg", &params)
            .expect("custom poster");
    assert!(custom
        .get_poster_url("movie", "tt1375666")
        .unwrap()
        .contains("posters.local"));

    let mut metas = vec![MetaPreview {
        id: "tt1375666".to_string(),
        meta_type: "movie".to_string(),
        name: Some("Inception".to_string()),
        poster: Some("https://orig.example.com/poster.jpg".to_string()),
        poster_shape: None,
        description: None,
        release_info: None,
        imdb_rating: None,
        genres: None,
        extra: HashMap::new(),
    }];
    let ud = UserData {
        rpdb_api_key: Some("my-rpdb-key".to_string()),
        poster_service: Some("rpdb".to_string()),
        ..Default::default()
    };
    apply_poster_to_catalog(&mut metas, &ud);
    assert!(metas[0].poster.as_deref().unwrap().contains("my-rpdb-key"));
}

#[tokio::test]
async fn test_templates_load_all() {
    use aiostreams_core::templates::TemplateManager;

    let http = reqwest::Client::new();
    let templates = TemplateManager::load_all(&http).await;
    assert!(
        !templates.is_empty(),
        "embedded debrid-starter template should load"
    );
    assert!(templates[0].metadata.id.contains("debrid") || !templates[0].metadata.name.is_empty());
}

#[test]
fn test_merge_configs_parent_inheritance() {
    use aiostreams_core::sync::merge_configs;

    let parent = UserData {
        addon_name: Some("Parent AIO".to_string()),
        excluded_keywords: Some(vec!["CAM".to_string(), "TS".to_string()]),
        enable_seadex: Some(true),
        ..Default::default()
    };
    let child = UserData {
        addon_name: Some("Child AIO".to_string()),
        excluded_keywords: Some(vec!["HDCAM".to_string()]),
        ..Default::default()
    };
    let merged = merge_configs(&parent, &child);
    assert_eq!(merged.addon_name.as_deref(), Some("Child AIO"));
    assert_eq!(merged.enable_seadex, Some(true));
    let kw = merged.excluded_keywords.unwrap();
    assert!(kw.contains(&"CAM".to_string()));
    assert!(kw.contains(&"HDCAM".to_string()));
}

#[test]
fn test_playback_url_and_play_chain() {
    use aiostreams_core::debrid::{
        decode_fallback_key, generate_playback_url, parse_playback_url, FileInfo,
        PlaybackUrlRequest, StoreAuth,
    };
    use aiostreams_core::models::FailoverConfig;
    use aiostreams_core::play_chain::build_play_chain;

    let mut creds_rd = HashMap::new();
    creds_rd.insert("apiKey".to_string(), "rd-secret-key".to_string());
    let auth_rd = StoreAuth {
        id: "realdebrid".to_string(),
        credentials: creds_rd,
    };

    let mut creds_tb = HashMap::new();
    creds_tb.insert("apiKey".to_string(), "tb-secret-key".to_string());
    let auth_tb = StoreAuth {
        id: "torbox".to_string(),
        credentials: creds_tb,
    };

    let file_info = FileInfo::Torrent {
        hash: "1111222233334444555566667777888899990000".to_string(),
        magnet: None,
        private_torrent: None,
        index: Some(0),
        filename: Some("Movie.2160p.mkv".to_string()),
        size: Some(10_000_000_000),
        sources: Vec::new(),
    };

    let url1 = generate_playback_url(PlaybackUrlRequest {
        base_url: Some("http://localhost:3000"),
        store_auth: &auth_rd,
        fallback_key: None,
        file_info: &file_info,
        metadata_id: "tt1375666",
        filename: Some("Movie.2160p.mkv"),
    })
    .expect("generate playback url1");

    let parsed = parse_playback_url(&url1).expect("parse playback url");
    assert_eq!(parsed.store_auth.id, "realdebrid");
    assert_eq!(
        parsed.store_auth.credentials.get("apiKey").map(String::as_str),
        Some("rd-secret-key")
    );
    assert_eq!(parsed.metadata_id, "tt1375666");

    let url2 = generate_playback_url(PlaybackUrlRequest {
        base_url: Some("http://localhost:3000"),
        store_auth: &auth_tb,
        fallback_key: None,
        file_info: &file_info,
        metadata_id: "tt1375666",
        filename: Some("Movie.2160p.mkv"),
    })
    .expect("generate playback url2");

    let mut s1 = make_stream(
        "s1",
        "torrentio",
        "Movie.2160p.mkv",
        "2160p",
        "BluRay",
        10_000_000_000,
        Some(("realdebrid", true)),
        Some("1111222233334444555566667777888899990000"),
    );
    s1.url = Some(url1);
    s1.release_key = Some("rel1".to_string());

    let mut s2 = make_stream(
        "s2",
        "comet",
        "Movie.2160p.mkv",
        "2160p",
        "BluRay",
        10_000_000_000,
        Some(("torbox", true)),
        Some("1111222233334444555566667777888899990000"),
    );
    s2.url = Some(url2);
    s2.release_key = Some("rel1".to_string());

    let mut streams = vec![s1, s2];
    let ud = UserData {
        failover: Some(FailoverConfig {
            enabled: Some(true),
            count: Some(2),
            ..Default::default()
        }),
        ..Default::default()
    };
    build_play_chain(&mut streams, &ud);
    assert!(streams[0].failover_variants.as_ref().map(|v| v.len()).unwrap_or(0) == 1);
    let reparsed = parse_playback_url(streams[0].url.as_deref().unwrap()).unwrap();
    let fb_key = reparsed.fallback_key.expect("fallback key injected");
    let decoded_fb = decode_fallback_key(&fb_key).expect("decode fallback");
    assert_eq!(decoded_fb.len(), 1);
    assert_eq!(decoded_fb[0].store_auth.id, "torbox");
}

#[test]
fn test_nab_and_search_api_transformers() {
    use aiostreams_core::models::AioStreamsResponse;
    use aiostreams_core::transformers::{
        build_nab_caps_xml, build_nab_search_xml, transform_search_api_streams, StreamsDataPayload,
    };

    let caps = build_nab_caps_xml(false);
    assert!(caps.contains("<caps>"));
    assert!(caps.contains("tv-search"));

    let mut s = make_stream(
        "n1",
        "knaben",
        "Dune.2021.1080p.WEB-DL.mkv",
        "1080p",
        "WEB-DL",
        4_000_000_000,
        Some(("realdebrid", true)),
        Some("aaaa1111bbbb2222cccc3333dddd4444eeee5555"),
    );
    s.url = Some("https://cdn.example.com/dune.mkv".to_string());

    let xml = build_nab_search_xml(&[s.clone()], false, "http://localhost:3000");
    assert!(xml.contains("<torznab:attr name=\"infohash\""));
    assert!(xml.contains("Dune.2021.1080p.WEB-DL.mkv"));

    let resp = AioStreamsResponse {
        success: true,
        data: StreamsDataPayload {
            streams: vec![s],
            statistics: Vec::new(),
        },
        errors: Vec::new(),
    };
    let search_res = transform_search_api_streams(&resp, 2);
    assert_eq!(search_res.results.len(), 1);
    assert_eq!(search_res.filtered, 2);
}

#[test]
fn test_digital_release_filter() {
    use aiostreams_core::models::{DigitalReleaseFilter, ExtendedMetadata};

    let ud = UserData {
        digital_release_filter: Some(DigitalReleaseFilter {
            enabled: Some(true),
            tolerance: Some(2),
            check_result_age: Some(false),
            ..Default::default()
        }),
        ..Default::default()
    };
    let mut ctx = StreamContext::new("tt9999999", "movie", &ud);
    ctx.metadata = Some(ExtendedMetadata {
        title: Some("Future Film".to_string()),
        days_since_release: Some(-10),
        ..Default::default()
    });

    let stream = make_stream(
        "f1",
        "torrentio",
        "Future.Film.2026.1080p.mkv",
        "1080p",
        "WEB-DL",
        2_000_000_000,
        None,
        None,
    );
    let filterer = StreamFilterer::new(ud);
    assert!(filterer.filter(vec![stream.clone()], &ctx).is_empty());

    ctx.metadata.as_mut().unwrap().days_since_release = Some(-1); // within tolerance of 2 days
    assert_eq!(filterer.filter(vec![stream], &ctx).len(), 1);
}

#[test]
fn test_app_config_env_validation() {
    use aiostreams_core::{AppConfig, GLOBAL_CONFIG};
    let _ = &*GLOBAL_CONFIG;

    struct EnvGuard(&'static str, Option<String>);
    impl Drop for EnvGuard {
        fn drop(&mut self) {
            match &self.1 {
                Some(v) => std::env::set_var(self.0, v),
                None => std::env::remove_var(self.0),
            }
        }
    }
    let save = |k: &'static str| EnvGuard(k, std::env::var(k).ok());

    let _g_port = save("PORT");
    let _g_base = save("BASE_URL");
    let _g_int = save("INTERNAL_URL");
    let _g_db = save("DATABASE_URI");
    let _g_sk = save("SECRET_KEY");
    let _g_ss = save("SESSION_SECRET");
    let _g_self = save("DISABLE_SELF_SCRAPING");

    // Empty vars should fall back cleanly to defaults
    std::env::set_var("PORT", "");
    std::env::set_var("BASE_URL", "");
    std::env::set_var("INTERNAL_URL", "");
    std::env::set_var("DATABASE_URI", "");
    std::env::set_var("DISABLE_SELF_SCRAPING", "");
    std::env::remove_var("SECRET_KEY");
    std::env::remove_var("SESSION_SECRET");
    let cfg = AppConfig::from_env().expect("defaults on empty vars");
    assert_eq!(cfg.port, 3000);
    assert_eq!(cfg.base_url, "http://localhost:3000");
    assert_eq!(cfg.internal_url, "http://127.0.0.1:3000");
    assert!(cfg.disable_self_scraping);

    // Invalid BASE_URL without scheme fails cleanly
    std::env::set_var("BASE_URL", "aio.example.com");
    assert!(AppConfig::from_env().is_err());
    std::env::set_var("BASE_URL", "https://aio.example.com/");
    let cfg2 = AppConfig::from_env().expect("trailing slash trimmed");
    assert_eq!(cfg2.base_url, "https://aio.example.com");

    // PostgreSQL URI rejected clearly on SQLite build
    std::env::set_var("DATABASE_URI", "postgres://user:pass@db:5432/aio");
    assert!(AppConfig::from_env().is_err());
    std::env::remove_var("DATABASE_URI");

    // Invalid SECRET_KEY rejected; valid SESSION_SECRET accepted
    std::env::set_var("SECRET_KEY", "not-hex");
    assert!(AppConfig::from_env().is_err());
    std::env::remove_var("SECRET_KEY");
    std::env::set_var(
        "SESSION_SECRET",
        "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
    );
    let cfg3 = AppConfig::from_env().expect("SESSION_SECRET alias");
    assert!(!cfg3.secret_key_auto_generated);
}

#[test]
fn test_auth_sessions_and_oidc_helpers() {
    use aiostreams_core::auth::{
        decode_signed_payload, encode_signed_payload, issue_session, normalise_groups,
        parse_credential, resolve_oidc_permissions, sanitise_next_path, sanitise_oidc_username,
        session_has_permission, verify_session, Permission, SessionSource,
    };

    // Signed payload roundtrip & tamper rejection
    #[derive(serde::Serialize, serde::Deserialize, PartialEq, Debug)]
    struct Blob {
        x: String,
    }
    let tok = encode_signed_payload(&Blob {
        x: "hello".to_string(),
    })
    .expect("sign payload");
    let decoded: Blob = decode_signed_payload(Some(&tok)).expect("verify payload");
    assert_eq!(decoded.x, "hello");
    assert!(decode_signed_payload::<Blob>(Some(&format!("{tok}tampered"))).is_none());

    // OIDC stateless session preserves explicit permissions (including empty login-only)
    let oidc_tok = issue_session(
        "sso:alice",
        Some(vec![Permission::Proxy, Permission::CreateConfig]),
        SessionSource::Oidc,
    )
    .expect("issue oidc session");
    let session = verify_session(Some(&oidc_tok)).expect("verify oidc session");
    assert_eq!(session.username, "sso:alice");
    assert!(!session.is_admin);
    assert!(session_has_permission(&session, Permission::Proxy));
    assert!(!session_has_permission(&session, Permission::Admin));

    // OIDC permissions & path/username sanitisation
    let mut group_map = HashMap::new();
    group_map.insert("ops".to_string(), "admin".to_string());
    group_map.insert("viewers".to_string(), "proxy|createConfig".to_string());
    let perms_ops = resolve_oidc_permissions(&["ops".to_string()], &group_map, "")
        .expect("ops admin permissions");
    assert!(perms_ops.contains(&Permission::Admin));
    assert!(perms_ops.contains(&Permission::Webdav));
    assert!(resolve_oidc_permissions(&["unknown".to_string()], &group_map, "").is_none());
    let none_perms = resolve_oidc_permissions(&["unknown".to_string()], &group_map, "none")
        .expect("explicit none");
    assert!(none_perms.is_empty());

    assert_eq!(
        sanitise_next_path(Some("/dashboard/logs"), "/"),
        "/dashboard/logs"
    );
    assert_eq!(sanitise_next_path(Some("//evil.com"), "/"), "/");
    assert_eq!(sanitise_next_path(Some("https://evil.com"), "/"), "/");
    assert_eq!(
        sanitise_oidc_username(Some(&serde_json::json!("bob")), "sso:"),
        Some("sso:bob".to_string())
    );
    assert_eq!(
        normalise_groups(Some(&serde_json::json!("a b,c"))),
        vec!["a".to_string(), "b".to_string(), "c".to_string()]
    );
    assert_eq!(
        parse_credential(Some("alice:pw")).as_ref(),
        Some(&("alice".to_string(), "pw".to_string()))
    );
}

#[tokio::test]
async fn test_db_config_sessions_and_password_change() {
    let db = Database::open(":memory:").expect("open db");
    let creds = db
        .create_user(
            UserData {
                addon_name: Some("Session Test".to_string()),
                ..Default::default()
            },
            "initialpass1",
        )
        .await
        .expect("create user");

    db.verify_user(&creds.uuid, "initialpass1")
        .await
        .expect("verify password");
    let sess = db
        .create_config_session(&creds.uuid, "initialpass1", true, 3600, 7200)
        .await
        .expect("create config session");
    let resolved = db
        .resolve_config_session(&sess.token, 3600)
        .await
        .expect("resolve config session")
        .expect("session active");
    assert_eq!(resolved.0, creds.uuid);
    assert_eq!(resolved.1, "initialpass1");

    let new_creds = db
        .change_user_password(&creds.uuid, "initialpass1", "newpass456")
        .await
        .expect("change password");
    assert!(db
        .resolve_config_session(&sess.token, 3600)
        .await
        .expect("query after pw change")
        .is_none());
    let reloaded = db
        .get_user(&new_creds.uuid, "newpass456")
        .await
        .expect("get user with new password");
    assert_eq!(reloaded.addon_name.as_deref(), Some("Session Test"));
}

#[tokio::test]
async fn test_dashboard_store_analytics_profiles_reports_settings_and_blocklist() {
    let db = Database::open(":memory:").expect("open in-memory db");
    let creds = db
        .create_user(
            UserData {
                addon_name: Some("Dash Test".to_string()),
                ..Default::default()
            },
            "dashpass99",
        )
        .await
        .expect("create user");

    // Profiles
    let prof = db
        .save_profile(&"admin", &creds.uuid, &creds.encrypted_password, "Main Profile")
        .await
        .expect("save profile");
    assert_eq!(db.list_profiles("admin").await.unwrap().len(), 1);
    db.update_profile("admin", &prof.id, Some("Renamed".into()), Some(Some("main-alias".into())))
        .await
        .expect("update profile");
    let opened = db.open_profile_secret("admin", &prof.id).await.unwrap().unwrap();
    assert_eq!(opened.0, creds.uuid);
    assert!(db.delete_profile("admin", &prof.id).await.unwrap());

    // Analytics & client agents
    db.record_request_analytics(
        Some(&creds.uuid),
        "stream",
        "192.168.1.44",
        Some("Stremio/4.4"),
        vec!["torrentio".into()],
        vec!["realdebrid".into()],
        "gdrive".into(),
        vec![],
        None,
    )
    .await;
    let overview = db.analytics_overview().await.unwrap();
    assert_eq!(overview["totalUsers"], 1);
    assert_eq!(overview["requests24h"], 1);
    let agents = db.list_client_agents(&creds.uuid).await.unwrap();
    assert_eq!(agents.len(), 1);
    assert_eq!(agents[0].user_agent, "Stremio/4.4");

    // App reports
    let code = db
        .create_app_report("desktop", Some("2.39.3".into()), "Crash on launch", serde_json::json!({}), None)
        .await
        .unwrap();
    let (items, total) = db.list_app_reports(1, 25).await.unwrap();
    assert_eq!(total, 1);
    assert_eq!(items.len(), 1);
    assert!(db.get_app_report(&code).await.unwrap().is_some());

    // Blocklist
    db.blocklist_mark("btih:deadbeef", "torrent", "fake", Some("corrupt".into()))
        .await
        .unwrap();
    let entries = db.blocklist_list_entries(None, None, None, None, 1, 20).await.unwrap();
    assert_eq!(entries["total"], 1);
}
