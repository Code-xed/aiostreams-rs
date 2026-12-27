use fancy_regex::Regex as FancyRegex;
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};

use crate::models::{ParsedStream, StreamContext, UserData};
use crate::parser::file::title_similarity;
use crate::parser::stream_expression::select_streams;
use crate::streams::precomputer::stream_haystack;

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FilterReasonCount {
    pub total: usize,
    pub details: HashMap<String, usize>,
}

impl FilterReasonCount {
    pub fn record(&mut self, detail: impl Into<String>) {
        self.total += 1;
        *self.details.entry(detail.into()).or_insert(0) += 1;
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FilterStatistics {
    pub removed: HashMap<String, FilterReasonCount>,
    pub included: HashMap<String, FilterReasonCount>,
}

impl FilterStatistics {
    fn add_removed(&mut self, category: &str, detail: impl Into<String>) {
        self.removed
            .entry(category.to_string())
            .or_default()
            .record(detail);
    }
}

pub struct StreamFilterer {
    user_data: UserData,
    stats: Arc<Mutex<FilterStatistics>>,
}

impl StreamFilterer {
    pub fn new(user_data: UserData) -> Self {
        Self {
            user_data,
            stats: Arc::new(Mutex::new(FilterStatistics::default())),
        }
    }

    pub fn statistics(&self) -> FilterStatistics {
        self.stats
            .lock()
            .map(|g| g.clone())
            .unwrap_or_default()
    }

    pub fn filter(&self, streams: Vec<ParsedStream>, ctx: &StreamContext) -> Vec<ParsedStream> {
        let mut kept = Vec::with_capacity(streams.len());
        let mut stats = self.stats.lock().expect("stats lock");

        let excluded_regexes = compile_patterns(self.user_data.excluded_regex_patterns.as_deref());
        let required_regexes = compile_patterns(self.user_data.required_regex_patterns.as_deref());
        let included_regexes = compile_patterns(self.user_data.included_regex_patterns.as_deref());

        for stream in streams {
            if stream.should_passthrough_stage("filter") {
                kept.push(stream);
                continue;
            }

            if self.is_force_included(&stream, &included_regexes) {
                kept.push(stream);
                continue;
            }

            if let Some((cat, reason)) = self.check_exclude(
                &stream,
                ctx,
                &excluded_regexes,
                &required_regexes,
            ) {
                stats.add_removed(cat, reason);
                continue;
            }

            kept.push(stream);
        }

        kept
    }

    pub fn apply_stream_expression_filters(
        &self,
        mut streams: Vec<ParsedStream>,
        ctx: &StreamContext,
    ) -> Vec<ParsedStream> {
        if let Some(ref excluded_exprs) = self.user_data.excluded_stream_expressions {
            let mut to_exclude: HashSet<String> = HashSet::new();
            for entry in excluded_exprs {
                if !entry.enabled {
                    continue;
                }
                if let Ok((selected, _)) = select_streams(&streams, &entry.expression, ctx) {
                    for s in selected {
                        if !s.should_passthrough_stage("excluded") {
                            to_exclude.insert(s.id);
                        }
                    }
                }
            }
            if !to_exclude.is_empty() {
                let mut stats = self.stats.lock().expect("stats lock");
                let before = streams.len();
                streams.retain(|s| !to_exclude.contains(&s.id));
                let diff = before.saturating_sub(streams.len());
                for _ in 0..diff {
                    stats.add_removed("excludedFilterCondition", "SEL");
                }
            }
        }

        if let Some(ref required_exprs) = self.user_data.required_stream_expressions {
            let enabled: Vec<&str> = required_exprs
                .iter()
                .filter(|e| e.enabled)
                .map(|e| e.expression.as_str())
                .collect();
            if !enabled.is_empty() {
                let mut allowed: HashSet<String> = HashSet::new();
                for expr in enabled {
                    if let Ok((selected, _)) = select_streams(&streams, expr, ctx) {
                        for s in selected {
                            allowed.insert(s.id);
                        }
                    }
                }
                let mut stats = self.stats.lock().expect("stats lock");
                let before = streams.len();
                streams.retain(|s| {
                    s.should_passthrough_stage("required") || allowed.contains(&s.id)
                });
                let diff = before.saturating_sub(streams.len());
                for _ in 0..diff {
                    stats.add_removed("requiredFilterCondition", "SEL");
                }
            }
        }

        streams
    }

    fn is_force_included(
        &self,
        stream: &ParsedStream,
        included_regexes: &[FancyRegex],
    ) -> bool {
        let pf = stream.parsed_file.as_ref();
        if let (Some(inc), Some(res)) = (
            self.user_data.included_resolutions.as_deref(),
            pf.and_then(|p| p.resolution.as_deref()),
        ) {
            if inc.iter().any(|x| x == res) {
                return true;
            }
        }
        if let (Some(inc), Some(qual)) = (
            self.user_data.included_qualities.as_deref(),
            pf.and_then(|p| p.quality.as_deref()),
        ) {
            if inc.iter().any(|x| x == qual) {
                return true;
            }
        }
        if let Some(inc) = self.user_data.included_stream_types.as_deref() {
            if inc.iter().any(|x| x == &stream.stream_type) {
                return true;
            }
        }
        if !included_regexes.is_empty() {
            let hay = stream_haystack(stream);
            if included_regexes.iter().any(|re| re.is_match(&hay).unwrap_or(false)) {
                return true;
            }
        }
        false
    }

    fn check_exclude(
        &self,
        stream: &ParsedStream,
        ctx: &StreamContext,
        excluded_regexes: &[FancyRegex],
        required_regexes: &[FancyRegex],
    ) -> Option<(&'static str, String)> {
        let pf = stream.parsed_file.as_ref();
        let hay = stream_haystack(stream);

        // Title matching
        if !stream.should_passthrough_stage("title") {
            if let Some(ref tm) = self.user_data.title_matching {
                if tm.enabled == Some(true) {
                    if let (Some(meta_title), Some(stream_title)) = (
                        ctx.metadata.as_ref().and_then(|m| m.title.as_deref()),
                        pf.and_then(|p| p.title.as_deref()),
                    ) {
                        let threshold = tm.similarity_threshold.unwrap_or(0.65);
                        if title_similarity(meta_title, stream_title) < threshold {
                            return Some(("titleMatching", stream_title.to_string()));
                        }
                    }
                }
            }
        }

        // Year matching
        if !stream.should_passthrough_stage("year") {
            if let Some(ref ym) = self.user_data.year_matching {
                if ym.enabled == Some(true) {
                    if let (Some(meta_year), Some(stream_year)) = (
                        ctx.metadata.as_ref().and_then(|m| m.year),
                        pf.and_then(|p| p.year.as_deref())
                            .and_then(|y| y.parse::<i32>().ok()),
                    ) {
                        let tol = ym.tolerance.unwrap_or(1);
                        if (meta_year - stream_year).abs() > tol {
                            return Some(("yearMatching", stream_year.to_string()));
                        }
                    }
                }
            }
        }

        // Season / episode matching
        if !stream.should_passthrough_stage("episode") && ctx.media_type == "series" {
            if let Some(ref sem) = self.user_data.season_episode_matching {
                if sem.enabled == Some(true) {
                    if let (Some(req_s), Some(seasons)) =
                        (ctx.season(), pf.and_then(|p| p.seasons.as_ref()))
                    {
                        if !seasons.is_empty() && !seasons.contains(&req_s) {
                            return Some(("seasonEpisodeMatching", format!("S{req_s:02}")));
                        }
                    }
                    if let (Some(req_e), Some(episodes)) =
                        (ctx.episode(), pf.and_then(|p| p.episodes.as_ref()))
                    {
                        if !episodes.is_empty() && !episodes.contains(&req_e) {
                            return Some(("seasonEpisodeMatching", format!("E{req_e:02}")));
                        }
                    }
                }
            }
        }

        if self.user_data.exclude_season_packs == Some(true)
            && pf.and_then(|p| p.season_pack) == Some(true)
        {
            return Some(("excludeSeasonPacks", "Season Pack".to_string()));
        }

        // Cached / uncached filters
        if let Some(ref svc) = stream.service {
            if svc.cached && self.user_data.exclude_cached == Some(true) {
                return Some(("excludedCached", svc.id.clone()));
            }
            if !svc.cached && self.user_data.exclude_uncached == Some(true) {
                return Some(("excludedUncached", svc.id.clone()));
            }
        }

        // Stream types
        if let Some(ref ex) = self.user_data.excluded_stream_types {
            if ex.iter().any(|x| x == &stream.stream_type) {
                return Some(("excludedStreamType", stream.stream_type.clone()));
            }
        }
        if let Some(ref req) = self.user_data.required_stream_types {
            if !req.is_empty() && !req.iter().any(|x| x == &stream.stream_type) {
                return Some(("requiredStreamType", stream.stream_type.clone()));
            }
        }

        // Resolution
        let res = pf.and_then(|p| p.resolution.as_deref()).unwrap_or("Unknown");
        if let Some(ref ex) = self.user_data.excluded_resolutions {
            if ex.iter().any(|x| x == res) {
                return Some(("excludedResolution", res.to_string()));
            }
        }
        if let Some(ref req) = self.user_data.required_resolutions {
            if !req.is_empty() && !req.iter().any(|x| x == res) {
                return Some(("requiredResolution", res.to_string()));
            }
        }

        // Quality
        let qual = pf.and_then(|p| p.quality.as_deref()).unwrap_or("Unknown");
        if let Some(ref ex) = self.user_data.excluded_qualities {
            if ex.iter().any(|x| x == qual) {
                return Some(("excludedQuality", qual.to_string()));
            }
        }
        if let Some(ref req) = self.user_data.required_qualities {
            if !req.is_empty() && !req.iter().any(|x| x == qual) {
                return Some(("requiredQuality", qual.to_string()));
            }
        }

        // Encode
        let enc = pf.and_then(|p| p.encode.as_deref()).unwrap_or("Unknown");
        if let Some(ref ex) = self.user_data.excluded_encodes {
            if ex.iter().any(|x| x == enc) {
                return Some(("excludedEncode", enc.to_string()));
            }
        }
        if let Some(ref req) = self.user_data.required_encodes {
            if !req.is_empty() && !req.iter().any(|x| x == enc) {
                return Some(("requiredEncode", enc.to_string()));
            }
        }

        // Visual tags
        let vtags = pf.map(|p| p.visual_tags.as_slice()).unwrap_or(&[]);
        if let Some(ref ex) = self.user_data.excluded_visual_tags {
            if let Some(hit) = vtags.iter().find(|t| ex.contains(t)) {
                return Some(("excludedVisualTag", hit.clone()));
            }
        }
        if let Some(ref req) = self.user_data.required_visual_tags {
            if !req.is_empty() && !vtags.iter().any(|t| req.contains(t)) {
                return Some(("requiredVisualTag", "missing".to_string()));
            }
        }

        // Audio tags
        let atags = pf.map(|p| p.audio_tags.as_slice()).unwrap_or(&[]);
        if let Some(ref ex) = self.user_data.excluded_audio_tags {
            if let Some(hit) = atags.iter().find(|t| ex.contains(t)) {
                return Some(("excludedAudioTag", hit.clone()));
            }
        }
        if let Some(ref req) = self.user_data.required_audio_tags {
            if !req.is_empty() && !atags.iter().any(|t| req.contains(t)) {
                return Some(("requiredAudioTag", "missing".to_string()));
            }
        }

        // Languages
        if !stream.should_passthrough_stage("language") {
            let langs = pf.map(|p| p.languages.as_slice()).unwrap_or(&[]);
            if let Some(ref ex) = self.user_data.excluded_languages {
                if !langs.is_empty() && langs.iter().all(|l| ex.contains(l)) {
                    return Some(("excludedLanguage", langs.join(",")));
                }
            }
            if let Some(ref req) = self.user_data.required_languages {
                if !req.is_empty() && !langs.iter().any(|l| req.contains(l)) {
                    return Some(("requiredLanguage", "missing".to_string()));
                }
            }
        }

        // Release groups
        let rg = pf.and_then(|p| p.release_group.as_deref()).unwrap_or("Unknown");
        if let Some(ref ex) = self.user_data.excluded_release_groups {
            if ex.iter().any(|g| g.eq_ignore_ascii_case(rg)) {
                return Some(("excludedReleaseGroup", rg.to_string()));
            }
        }
        if let Some(ref req) = self.user_data.required_release_groups {
            if !req.is_empty() && !req.iter().any(|g| g.eq_ignore_ascii_case(rg)) {
                return Some(("requiredReleaseGroup", rg.to_string()));
            }
        }

        // Keywords
        let lower_hay = hay.to_lowercase();
        if let Some(ref ex_kws) = self.user_data.excluded_keywords {
            if let Some(kw) = ex_kws.iter().find(|k| lower_hay.contains(&k.to_lowercase())) {
                return Some(("excludedKeywords", kw.clone()));
            }
        }
        if let Some(ref req_kws) = self.user_data.required_keywords {
            if !req_kws.is_empty()
                && !req_kws
                    .iter()
                    .any(|k| lower_hay.contains(&k.to_lowercase()))
            {
                return Some(("requiredKeywords", "missing".to_string()));
            }
        }

        // Regexes
        if let Some(idx) = excluded_regexes
            .iter()
            .position(|re| re.is_match(&hay).unwrap_or(false))
        {
            return Some(("excludedRegex", format!("pattern#{idx}")));
        }
        if !required_regexes.is_empty()
            && !required_regexes
                .iter()
                .any(|re| re.is_match(&hay).unwrap_or(false))
        {
            return Some(("requiredRegex", "missing".to_string()));
        }

        // Size filter
        if let (Some(sz), Some(ref size_opts)) = (stream.size, &self.user_data.size) {
            let bounds = size_opts
                .resolution
                .as_ref()
                .and_then(|m| m.get(res))
                .or(size_opts.global.as_ref())
                .and_then(|sf| {
                    if ctx.is_anime {
                        sf.anime.or(sf.series).or(sf.movies)
                    } else if ctx.media_type == "series" {
                        sf.series
                    } else {
                        sf.movies
                    }
                });
            if let Some((min_b, max_b)) = bounds {
                let sz_f = sz as f64;
                if (min_b > 0.0 && sz_f < min_b) || (max_b > 0.0 && sz_f > max_b) {
                    return Some(("size", format!("{sz}")));
                }
            }
        }

        // Seeder range
        if let Some(seeders) = stream.torrent.as_ref().and_then(|t| t.seeders) {
            if let Some((min_s, max_s)) = self.user_data.exclude_seeder_range {
                if seeders >= min_s && seeders <= max_s {
                    return Some(("excludedSeederRange", seeders.to_string()));
                }
            }
            if let Some((min_s, max_s)) = self.user_data.required_seeder_range {
                if seeders < min_s || (max_s > 0 && seeders > max_s) {
                    return Some(("requiredSeederRange", seeders.to_string()));
                }
            }
        }

        // Age range
        if let Some(age) = stream.age {
            if let Some((min_a, max_a)) = self.user_data.exclude_age_range {
                if age >= min_a && age <= max_a {
                    return Some(("excludedAgeRange", format!("{age:.1}h")));
                }
            }
            if let Some((min_a, max_a)) = self.user_data.required_age_range {
                if age < min_a || (max_a > 0.0 && age > max_a) {
                    return Some(("requiredAgeRange", format!("{age:.1}h")));
                }
            }
        }

        // Digital release filter
        if let Some(ref drf) = self.user_data.digital_release_filter {
            if drf.enabled == Some(true) {
                let req_match = drf
                    .request_types
                    .as_ref()
                    .map(|rts| rts.is_empty() || rts.iter().any(|t| t == &ctx.query_type || t == &ctx.media_type))
                    .unwrap_or(true);
                let addon_match = drf
                    .addons
                    .as_ref()
                    .map(|ads| {
                        ads.is_empty()
                            || ads.iter().any(|a| {
                                a == &stream.addon.preset.preset_type
                                    || a == &stream.addon.preset.id
                                    || a == &stream.addon.name
                            })
                    })
                    .unwrap_or(true);

                if req_match && addon_match {
                    if let Some(days) = ctx.metadata.as_ref().and_then(|m| m.days_since_release) {
                        let tolerance = drf.tolerance.unwrap_or(0);
                        if days + tolerance < 0 {
                            return Some((
                                "digitalReleaseFilter",
                                format!("Unreleased ({}d until digital release)", -days),
                            ));
                        }
                        if drf.check_result_age == Some(true) && days >= 0 {
                            if let Some(age_hours) = stream.age {
                                let max_age_hours = ((days + tolerance) as f64) * 24.0;
                                if max_age_hours >= 0.0 && age_hours > max_age_hours {
                                    return Some((
                                        "digitalReleaseFilter",
                                        format!("Result older than digital release ({age_hours:.0}h > {max_age_hours:.0}h)"),
                                    ));
                                }
                            }
                        }
                    }
                }
            }
        }

        None
    }
}

fn compile_patterns(patterns: Option<&[String]>) -> Vec<FancyRegex> {
    patterns
        .unwrap_or(&[])
        .iter()
        .filter_map(|p| FancyRegex::new(&format!("(?i){p}")).ok())
        .collect()
}
