use futures::future::join_all;
use once_cell::sync::Lazy;
use std::collections::{HashMap, HashSet};
use std::time::Instant;

use crate::cache::BoundedCache;
use crate::config::GLOBAL_CONFIG;
use crate::crypto::{get_simple_text_hash, IdParser};
use crate::debrid::resolve_service_wrapped_streams;
use crate::error::ApiError;
use crate::formatter::FormatterContext;
use crate::metadata::MetadataService;
use crate::models::{
    Addon, AddonCatalog, AddonCatalogDefinition, AioStreamsError, AioStreamsResponse, Manifest,
    ManifestCatalog, ManifestResource, Meta, MetaPreview, ParsedStream, PipelineTimings, StatEntry,
    StreamContext, StrictManifestResource, Subtitle, UserData,
};
use crate::play_chain::build_play_chain;
use crate::poster::{apply_poster_to_catalog, apply_poster_to_meta};
use crate::presets::PresetManager;
use crate::proxy::create_proxy;
use crate::seadex::SeaDexDataset;
use crate::streams::{
    Proxifier, StreamDeduplicator, StreamFetcher, StreamFilterer, StreamLimiter, StreamPrecomputer,
    StreamSorter,
};
use crate::sync::{resolve_synced_regex, resolve_synced_sel};
use crate::transformers::StreamsDataPayload;
use crate::wrapper::AddonWrapper;

static AYS_CACHE: Lazy<BoundedCache<String, (u32, i64)>> = Lazy::new(|| BoundedCache::new(10_000));

#[derive(Debug, Clone, Default)]
pub struct AioStreamsOptions {
    pub skip_failed_addons: bool,
    pub bypass_manifest_cache: bool,
}

pub struct AioStreams {
    pub user_data: UserData,
    pub options: AioStreamsOptions,
    pub http: reqwest::Client,
    pub addons: Vec<Addon>,
    pub manifests: HashMap<String, Manifest>,
    pub supported_resources: HashMap<String, Vec<StrictManifestResource>>,
    pub final_resources: Vec<ManifestResource>,
    pub final_catalogs: Vec<ManifestCatalog>,
    pub final_addon_catalogs: Vec<AddonCatalogDefinition>,
    pub initialisation_errors: Vec<String>,
    pub stream_context: Option<StreamContext>,
    initialised: bool,
}

impl AioStreams {
    pub fn new(user_data: UserData, options: AioStreamsOptions) -> Self {
        let http = reqwest::Client::builder()
            .user_agent(format!("AIOStreams-RS/{}", crate::constants::AIOSTREAMS_VERSION))
            .build()
            .unwrap_or_else(|_| reqwest::Client::new());

        Self {
            user_data,
            options,
            http,
            addons: Vec::new(),
            manifests: HashMap::new(),
            supported_resources: HashMap::new(),
            final_resources: Vec::new(),
            final_catalogs: Vec::new(),
            final_addon_catalogs: Vec::new(),
            initialisation_errors: Vec::new(),
            stream_context: None,
            initialised: false,
        }
    }

    pub async fn initialise(&mut self) -> Result<(), ApiError> {
        if self.initialised {
            return Ok(());
        }

        if let Some(ref presets) = self.user_data.presets {
            for preset in presets.iter().filter(|p| p.enabled) {
                match PresetManager::generate_addons(&self.user_data, preset) {
                    Ok(generated) => {
                        for mut addon in generated {
                            if self.is_self_scraping(&addon) {
                                self.initialisation_errors.push(format!(
                                    "Skipped {} (self-scraping disabled)",
                                    addon.display_name()
                                ));
                                continue;
                            }
                            if addon.instance_id.is_none() {
                                addon.instance_id = Some(format!(
                                    "{}{}",
                                    preset.instance_id,
                                    &get_simple_text_hash(&addon.manifest_url)[..4]
                                ));
                            }
                            self.addons.push(addon);
                        }
                    }
                    Err(e) => {
                        if self.options.skip_failed_addons {
                            self.initialisation_errors.push(e.message);
                        } else {
                            return Err(e);
                        }
                    }
                }
            }
        }

        if self.addons.len() > GLOBAL_CONFIG.max_addons {
            self.addons.truncate(GLOBAL_CONFIG.max_addons);
        }

        // Apply proxy public IP to addons if enabled.
        if let Some(ref proxy_cfg) = self.user_data.proxy {
            if proxy_cfg.enabled == Some(true) {
                if let Ok(proxy) = create_proxy(proxy_cfg.clone()) {
                    if let Ok(Some(ip)) = proxy.get_public_ip(&self.http).await {
                        for addon in &mut self.addons {
                            addon.ip = Some(ip.clone());
                        }
                    }
                }
            }
        }

        // Fetch manifests concurrently.
        let manifest_futs = self.addons.iter().map(|addon| {
            let wrapper = AddonWrapper::new(addon.clone(), self.http.clone());
            let bypass = self.options.bypass_manifest_cache;
            let inst = addon.instance_id.clone().unwrap_or_default();
            async move { (inst, wrapper.get_manifest(bypass).await) }
        });
        let results = join_all(manifest_futs).await;

        for (inst, res) in results {
            match res {
                Ok(manifest) => {
                    self.manifests.insert(inst, manifest);
                }
                Err(e) => {
                    if self.options.skip_failed_addons {
                        self.initialisation_errors.push(format!("{inst}: {}", e.message));
                    } else {
                        return Err(e);
                    }
                }
            }
        }

        self.build_resources();
        self.resolve_synced_rules().await;
        self.initialised = true;
        Ok(())
    }

    async fn resolve_synced_rules(&mut self) {
        if let Some(ref urls) = self.user_data.synced_excluded_regex_urls.clone() {
            let (pats, _) = resolve_synced_regex(&self.http, urls).await;
            let dst = self.user_data.excluded_regex_patterns.get_or_insert_with(Vec::new);
            dst.extend(pats.into_iter().map(|p| p.pattern));
        }
        if let Some(ref urls) = self.user_data.synced_required_regex_urls.clone() {
            let (pats, _) = resolve_synced_regex(&self.http, urls).await;
            let dst = self.user_data.required_regex_patterns.get_or_insert_with(Vec::new);
            dst.extend(pats.into_iter().map(|p| p.pattern));
        }
        if let Some(ref urls) = self.user_data.synced_included_regex_urls.clone() {
            let (pats, _) = resolve_synced_regex(&self.http, urls).await;
            let dst = self.user_data.included_regex_patterns.get_or_insert_with(Vec::new);
            dst.extend(pats.into_iter().map(|p| p.pattern));
        }
        if let Some(ref urls) = self.user_data.synced_preferred_regex_urls.clone() {
            let (pats, _) = resolve_synced_regex(&self.http, urls).await;
            let dst = self.user_data.preferred_regex_patterns.get_or_insert_with(Vec::new);
            dst.extend(pats);
        }
        if let Some(ref urls) = self.user_data.synced_ranked_regex_urls.clone() {
            let (pats, _) = resolve_synced_regex(&self.http, urls).await;
            let dst = self.user_data.ranked_regex_patterns.get_or_insert_with(Vec::new);
            dst.extend(pats.into_iter().map(|p| crate::models::RankedRegexPattern {
                pattern: p.pattern,
                name: p.name,
                score: 0.0,
            }));
        }
        if let Some(ref urls) = self.user_data.synced_excluded_stream_expression_urls.clone() {
            let (exprs, _) = resolve_synced_sel(&self.http, urls).await;
            let dst = self.user_data.excluded_stream_expressions.get_or_insert_with(Vec::new);
            dst.extend(exprs);
        }
        if let Some(ref urls) = self.user_data.synced_required_stream_expression_urls.clone() {
            let (exprs, _) = resolve_synced_sel(&self.http, urls).await;
            let dst = self.user_data.required_stream_expressions.get_or_insert_with(Vec::new);
            dst.extend(exprs);
        }
        if let Some(ref urls) = self.user_data.synced_preferred_stream_expression_urls.clone() {
            let (exprs, _) = resolve_synced_sel(&self.http, urls).await;
            let dst = self.user_data.preferred_stream_expressions.get_or_insert_with(Vec::new);
            dst.extend(exprs);
        }
        if let Some(ref urls) = self.user_data.synced_included_stream_expression_urls.clone() {
            let (exprs, _) = resolve_synced_sel(&self.http, urls).await;
            let dst = self.user_data.included_stream_expressions.get_or_insert_with(Vec::new);
            dst.extend(exprs);
        }
    }

    fn is_self_scraping(&self, addon: &Addon) -> bool {
        if let Some(ref uuid) = self.user_data.uuid {
            if addon.manifest_url.contains(uuid) {
                return true;
            }
        }
        GLOBAL_CONFIG.disable_self_scraping
            && (addon.manifest_url.starts_with(&GLOBAL_CONFIG.base_url)
                || addon.manifest_url.starts_with(&GLOBAL_CONFIG.internal_url))
            && !addon.manifest_url.contains("/builtins/")
    }

    fn build_resources(&mut self) {
        let mut resource_map: HashMap<String, (HashSet<String>, HashSet<String>)> = HashMap::new();
        let mut catalogs = Vec::new();
        let mut addon_catalogs = Vec::new();

        for addon in &self.addons {
            let Some(ref inst) = addon.instance_id else {
                continue;
            };
            let Some(manifest) = self.manifests.get(inst) else {
                continue;
            };

            let mut supported_for_addon = Vec::new();
            for res in &manifest.resources {
                let strict = match res {
                    ManifestResource::Simple(name) => StrictManifestResource {
                        name: name.clone(),
                        types: manifest.types.clone(),
                        id_prefixes: manifest.id_prefixes.clone(),
                    },
                    ManifestResource::Detailed(s) => s.clone(),
                };
                if let Some(ref allowed) = addon.resources {
                    if !allowed.contains(&strict.name) {
                        continue;
                    }
                }
                let entry = resource_map
                    .entry(strict.name.clone())
                    .or_insert_with(|| (HashSet::new(), HashSet::new()));
                for t in &strict.types {
                    entry.0.insert(t.clone());
                }
                if let Some(ref prefixes) = strict.id_prefixes {
                    for p in prefixes {
                        entry.1.insert(p.clone());
                    }
                }
                supported_for_addon.push(strict);
            }
            self.supported_resources
                .insert(inst.clone(), supported_for_addon);

            for cat in &manifest.catalogs {
                let mut c = cat.clone();
                c.id = format!("{inst}.{}", cat.id);
                catalogs.push(c);
            }

            if let Some(ref acs) = manifest.addon_catalogs {
                for ac in acs {
                    let mut c = ac.clone();
                    c.id = format!("{inst}.{}", ac.id);
                    addon_catalogs.push(c);
                }
            }
        }

        let mut resources: Vec<ManifestResource> = resource_map
            .into_iter()
            .map(|(name, (types, prefixes))| {
                ManifestResource::Detailed(StrictManifestResource {
                    name,
                    types: types.into_iter().collect(),
                    id_prefixes: if prefixes.is_empty() {
                        None
                    } else {
                        Some(prefixes.into_iter().collect())
                    },
                })
            })
            .collect();
        resources.sort_by_key(|r| match r {
            ManifestResource::Simple(s) => s.clone(),
            ManifestResource::Detailed(d) => d.name.clone(),
        });

        self.final_resources = resources;
        self.final_catalogs = catalogs;
        self.final_addon_catalogs = addon_catalogs;
    }

    pub fn is_epg_provider(&self) -> bool {
        self.manifests.values().any(|m| {
            m.behavior_hints
                .as_ref()
                .and_then(|b| b.epg_provider)
                .unwrap_or(false)
        })
    }

    pub fn catchup_days(&self) -> u32 {
        self.manifests
            .values()
            .filter_map(|m| m.behavior_hints.as_ref().and_then(|b| b.catchup_days))
            .max()
            .unwrap_or(0)
    }

    fn addons_for_resource(&self, resource: &str, media_type: &str, id: &str) -> Vec<Addon> {
        let mut out = Vec::new();
        for addon in &self.addons {
            let Some(ref inst) = addon.instance_id else {
                continue;
            };
            let Some(res_list) = self.supported_resources.get(inst) else {
                continue;
            };
            let matches = res_list.iter().any(|r| {
                r.name == resource
                    && r.types.iter().any(|t| t == media_type)
                    && r.id_prefixes
                        .as_ref()
                        .map(|prefixes| prefixes.iter().any(|p| id.starts_with(p)))
                        .unwrap_or(true)
            });
            if matches {
                out.push(addon.clone());
            }
        }
        out
    }

    pub async fn get_streams(
        &mut self,
        id: &str,
        media_type: &str,
    ) -> Result<AioStreamsResponse<StreamsDataPayload>, ApiError> {
        let mut ctx = StreamContext::new(id, media_type, &self.user_data);

        let need_metadata = self
            .user_data
            .digital_release_filter
            .as_ref()
            .and_then(|d| d.enabled)
            .unwrap_or(false)
            || self
                .user_data
                .bitrate
                .as_ref()
                .and_then(|b| b.use_metadata_runtime)
                .unwrap_or(true)
            || self.user_data.enable_seadex.unwrap_or(true)
            || self
                .user_data
                .title_matching
                .as_ref()
                .and_then(|t| t.enabled)
                .unwrap_or(false)
            || self
                .user_data
                .year_matching
                .as_ref()
                .and_then(|y| y.enabled)
                .unwrap_or(false);

        if need_metadata {
            let meta_svc = MetadataService::new(
                self.http.clone(),
                self.user_data.tmdb_api_key.clone(),
                self.user_data.tmdb_access_token.clone(),
            );
            ctx.metadata = Some(meta_svc.get_metadata(id, media_type).await);
        }

        let filterer = StreamFilterer::new(self.user_data.clone());
        let precomputer = StreamPrecomputer::new(self.user_data.clone());
        let deduplicator = StreamDeduplicator::new(self.user_data.clone());
        let sorter = StreamSorter::new(self.user_data.clone());
        let limiter = StreamLimiter::new(self.user_data.clone());
        let proxifier = Proxifier::new(self.user_data.clone());
        let fetcher = StreamFetcher::new(self.user_data.clone(), self.http.clone());

        let addons = self.addons_for_resource("stream", media_type, id);
        let mut fetch_res = fetcher.fetch(&addons, &ctx, &filterer).await;
        let mut errors = fetch_res.errors;
        let mut stats = fetch_res.statistics;

        // Enrich bitrate from metadata runtime and SeaDex tags before downstream stages.
        let use_meta_runtime = self
            .user_data
            .bitrate
            .as_ref()
            .and_then(|b| b.use_metadata_runtime)
            .unwrap_or(true);
        let runtime_mins = ctx
            .metadata
            .as_ref()
            .and_then(|m| m.episode_runtime.or(m.runtime));
        if use_meta_runtime {
            if let Some(mins) = runtime_mins {
                if mins > 0 {
                    let secs = (mins as u64) * 60;
                    for s in &mut fetch_res.streams {
                        if s.bitrate.is_none() {
                            if let Some(sz) = s.size {
                                if sz > 0 {
                                    s.bitrate = Some((sz * 8) / secs);
                                }
                            }
                        }
                    }
                }
            }
        }

        if self.user_data.enable_seadex.unwrap_or(true) {
            if let Some(aid) = ctx.metadata.as_ref().and_then(|m| m.anilist_id) {
                let releases = SeaDexDataset::get_by_anilist_id(&self.http, aid).await;
                if !releases.is_empty() {
                    SeaDexDataset::tag_streams(&mut fetch_res.streams, &releases);
                    if let Some(ref mut meta) = ctx.metadata {
                        meta.has_seadex = Some(true);
                    }
                }
            }
        }

        let mut timings = PipelineTimings::default();

        let sw_start = Instant::now();
        let (mut streams, has_new_wrapped) = resolve_service_wrapped_streams(
            fetch_res.streams,
            &ctx,
            &self.user_data,
            &self.addons,
            &self.http,
            GLOBAL_CONFIG.stremthru_url.clone(),
        )
        .await;
        timings.service_wrap_ms = sw_start.elapsed().as_millis() as u64;

        crate::media_info::MEDIA_INFO_PROBER
            .apply_to_streams_with_community(&self.http, &mut streams)
            .await;
        crate::remuxdb::enrich_streams(&self.http, &ctx, &mut streams).await;

        if has_new_wrapped {
            let f_start = Instant::now();
            streams = filterer.filter(streams, &ctx);
            timings.filter_ms = f_start.elapsed().as_millis() as u64;
        }

        let d_start = Instant::now();
        streams = deduplicator.deduplicate(streams);
        timings.deduplication_ms = d_start.elapsed().as_millis() as u64;

        let p_start = Instant::now();
        precomputer.precompute_preferred(&mut streams, &mut ctx);
        timings.precompute_ms = p_start.elapsed().as_millis() as u64;

        let s_start = Instant::now();
        streams = sorter.sort(streams, &ctx);
        timings.sort_ms = s_start.elapsed().as_millis() as u64;

        let sel_start = Instant::now();
        streams = filterer.apply_stream_expression_filters(streams, &ctx);
        timings.sel_ms = sel_start.elapsed().as_millis() as u64;

        let l_start = Instant::now();
        streams = limiter.limit(streams);
        timings.limit_ms = l_start.elapsed().as_millis() as u64;

        let (proxied_streams, proxy_err) = proxifier.proxify(streams).await;
        streams = proxied_streams;
        if let Some(err) = proxy_err {
            errors.push(AioStreamsError {
                title: Some("Proxifier Error".to_string()),
                description: Some(err),
            });
        }

        // Strip fake visual tags & 'Original' placeholder language prior to formatting.
        for s in &mut streams {
            if let Some(ref mut pf) = s.parsed_file {
                pf.visual_tags
                    .retain(|t| !crate::constants::FAKE_VISUAL_TAGS.contains(&t.as_str()));
                pf.languages.retain(|l| l != "Original");
            }
        }

        build_play_chain(&mut streams, &self.user_data);

        if self.user_data.external_downloads == Some(true) {
            let mut expanded = Vec::with_capacity(streams.len() * 2);
            for s in streams {
                let dl = create_downloadable_stream(&s);
                expanded.push(s);
                if let Some(d) = dl {
                    expanded.push(d);
                }
            }
            streams = expanded;
        }

        let filter_stats = filterer.statistics();
        let show_filter_on_empty = self
            .user_data
            .statistics
            .as_ref()
            .and_then(|s| s.show_filter_stats_on_no_streams)
            .unwrap_or(false)
            && streams.is_empty();

        let stats_to_show = self
            .user_data
            .statistics
            .as_ref()
            .and_then(|s| s.stats_to_show.as_deref())
            .unwrap_or(&[]);

        if show_filter_on_empty || stats_to_show.iter().any(|x| x == "filter") {
            let summary: Vec<String> = filter_stats
                .removed
                .iter()
                .filter(|(_, v)| v.total > 0)
                .map(|(k, v)| format!("• {k}: {} removed", v.total))
                .collect();
            if !summary.is_empty() {
                stats.push(StatEntry {
                    title: "📊 Filter Statistics".to_string(),
                    description: summary.join("\n"),
                    forced: Some(show_filter_on_empty),
                });
            }
        }

        if stats_to_show.iter().any(|x| x == "timing") {
            stats.push(StatEntry {
                title: "⏱️ Pipeline Timings".to_string(),
                description: format!(
                    "Filter: {}ms | Dedup: {}ms | Precompute: {}ms | Sort: {}ms | SEL: {}ms | Limit: {}ms",
                    timings.filter_ms,
                    timings.deduplication_ms,
                    timings.precompute_ms,
                    timings.sort_ms,
                    timings.sel_ms,
                    timings.limit_ms
                ),
                forced: None,
            });
        }

        self.stream_context = Some(ctx);
        Ok(AioStreamsResponse {
            success: true,
            data: StreamsDataPayload {
                streams,
                statistics: stats,
            },
            errors,
        })
    }

    pub fn formatter_context(&self) -> FormatterContext {
        let addon_name = self
            .user_data
            .addon_name
            .clone()
            .unwrap_or_else(|| GLOBAL_CONFIG.addon_name.clone());
        match &self.stream_context {
            Some(ctx) => {
                FormatterContext::from_stream_context(self.user_data.clone(), addon_name, ctx)
            }
            None => FormatterContext {
                user_data: self.user_data.clone(),
                addon_name,
                media_type: "movie".to_string(),
                is_anime: false,
                query_type: "movie".to_string(),
                season: None,
                episode: None,
                metadata: None,
                max_se_score: 0.0,
                max_regex_score: 0.0,
            },
        }
    }

    pub async fn get_catalog(
        &self,
        media_type: &str,
        id: &str,
        extras: Option<&str>,
    ) -> Result<Vec<MetaPreview>, ApiError> {
        let (inst, raw_id) = id.split_once('.').ok_or_else(|| {
            ApiError::with_message(crate::error::ErrorCode::BadRequest, "Invalid catalog ID")
        })?;
        let addon = self
            .addons
            .iter()
            .find(|a| a.instance_id.as_deref() == Some(inst))
            .ok_or_else(|| {
                ApiError::with_message(crate::error::ErrorCode::BadRequest, "Addon not found")
            })?;
        let mut metas = AddonWrapper::new(addon.clone(), self.http.clone())
            .get_catalog(media_type, raw_id, extras)
            .await?;
        apply_poster_to_catalog(&mut metas, &self.user_data);
        Ok(metas)
    }

    pub async fn get_meta(&self, media_type: &str, id: &str) -> Result<Meta, ApiError> {
        let candidates = self.addons_for_resource("meta", media_type, id);
        for addon in candidates {
            if let Ok(mut meta) = AddonWrapper::new(addon, self.http.clone())
                .get_meta(media_type, id)
                .await
            {
                apply_poster_to_meta(&mut meta, &self.user_data);
                return Ok(meta);
            }
        }
        Err(ApiError::with_message(
            crate::error::ErrorCode::UpstreamError,
            "No meta provider succeeded",
        ))
    }

    pub async fn get_subtitles(
        &self,
        media_type: &str,
        id: &str,
        extras: Option<&str>,
    ) -> Result<Vec<Subtitle>, ApiError> {
        let addons = self.addons_for_resource("subtitles", media_type, id);
        let futs = addons.into_iter().map(|addon| {
            let wrapper = AddonWrapper::new(addon, self.http.clone());
            async move { wrapper.get_subtitles(media_type, id, extras).await }
        });
        let results = join_all(futs).await;
        let mut subs = Vec::new();
        for res in results.into_iter().flatten() {
            subs.extend(res);
        }
        Ok(subs)
    }

    pub async fn get_addon_catalog(
        &self,
        media_type: &str,
        id: &str,
    ) -> Result<Vec<AddonCatalog>, ApiError> {
        let (inst, raw_id) = id.split_once('.').ok_or_else(|| {
            ApiError::with_message(
                crate::error::ErrorCode::BadRequest,
                "Invalid addon catalog ID",
            )
        })?;
        let addon = self
            .addons
            .iter()
            .find(|a| a.instance_id.as_deref() == Some(inst))
            .ok_or_else(|| {
                ApiError::with_message(crate::error::ErrorCode::BadRequest, "Addon not found")
            })?;
        AddonWrapper::new(addon.clone(), self.http.clone())
            .get_addon_catalog(media_type, raw_id)
            .await
    }

    pub fn should_stop_auto_play(&self, media_type: &str, id: &str) -> bool {
        let Some(ref cfg) = self.user_data.are_you_still_there else {
            return false;
        };
        if cfg.enabled != Some(true) || self.user_data.uuid.is_none() || media_type != "series" {
            return false;
        }
        let threshold = cfg.episodes_before_check.unwrap_or(3);
        let cooldown_secs = cfg.cooldown_minutes.unwrap_or(60) * 60;
        let base_key = IdParser::parse(id, media_type)
            .map(|p| p.value)
            .unwrap_or_else(|| id.split(':').next().unwrap_or(id).to_string());
        let key = format!("{}:{base_key}", self.user_data.scope_key());
        let now = chrono::Utc::now().timestamp();
        let next_count = match AYS_CACHE.get(&key) {
            Some((cnt, last)) if (now - last) <= cooldown_secs as i64 => cnt + 1,
            _ => 1,
        };
        if next_count >= threshold {
            AYS_CACHE.set(key, (0, now), cooldown_secs);
            true
        } else {
            AYS_CACHE.set(key, (next_count, now), cooldown_secs);
            false
        }
    }
}

fn create_downloadable_stream(stream: &ParsedStream) -> Option<ParsedStream> {
    let url = stream.url.clone()?;
    let mut copy = stream.clone();
    copy.url = None;
    copy.external_url = Some(url);
    copy.message = Some("Download the stream above via your browser".to_string());
    copy.id = format!("{}-external-download", stream.id);
    copy.stream_type = "external".to_string();
    copy.parsed_file = None;
    copy.size = None;
    copy.folder_size = None;
    copy.torrent = None;
    copy.indexer = None;
    copy.age = None;
    copy.duration = None;
    copy.folder_name = None;
    copy.filename = None;
    copy.regex_matched = None;
    copy.addon.name = String::new();
    Some(copy)
}
