use std::cmp::Ordering;
use std::collections::{HashMap, HashSet};

use crate::cache::Dsu;
use crate::constants::DEFAULT_SMART_DETECT_ATTRIBUTES;
use crate::crypto::get_simple_text_hash;
use crate::models::{ParsedStream, UserData};
use crate::parser::file::strip_repost_suffixes;

pub struct StreamDeduplicator {
    user_data: UserData,
}

impl StreamDeduplicator {
    pub fn new(user_data: UserData) -> Self {
        Self { user_data }
    }

    pub fn deduplicate(&self, streams: Vec<ParsedStream>) -> Vec<ParsedStream> {
        let Some(ref cfg) = self.user_data.deduplicator else {
            return streams;
        };
        if cfg.enabled != Some(true) {
            return streams;
        }

        let keys = cfg
            .keys
            .clone()
            .unwrap_or_else(|| vec!["filename".to_string(), "infoHash".to_string()]);
        let excluded_addons: HashSet<String> = cfg
            .exclude_addons
            .clone()
            .unwrap_or_default()
            .into_iter()
            .collect();

        let mut passthrough = Vec::new();
        let mut candidates = Vec::new();
        for s in streams {
            if s.should_passthrough_stage("dedup")
                || excluded_addons.contains(&s.addon.preset.id)
                || matches!(s.stream_type.as_str(), "info" | "error" | "statistic")
            {
                passthrough.push(s);
            } else {
                candidates.push(s);
            }
        }

        let round_pct = cfg.smart_detect_rounding.unwrap_or(10.0);
        let smart_attrs = cfg
            .smart_detect_attributes
            .clone()
            .unwrap_or_else(|| {
                DEFAULT_SMART_DETECT_ATTRIBUTES
                    .iter()
                    .map(|s| (*s).to_string())
                    .collect()
            });

        let mut dsu = Dsu::new();
        let mut first_by_key: HashMap<String, String> = HashMap::new();
        for s in &candidates {
            dsu.make_set(&s.id);
            for key in compute_dedup_keys(s, &keys, &smart_attrs, round_pct) {
                if let Some(first_id) = first_by_key.get(&key) {
                    dsu.union(first_id, &s.id);
                } else {
                    first_by_key.insert(key, s.id.clone());
                }
            }
        }

        let mut groups_map: HashMap<String, Vec<ParsedStream>> = HashMap::new();
        let mut group_order: Vec<String> = Vec::new();
        for s in candidates {
            let root = dsu.find(&s.id);
            if !groups_map.contains_key(&root) {
                group_order.push(root.clone());
            }
            groups_map.entry(root).or_default().push(s);
        }

        let mut out = passthrough;
        let merge_enabled = cfg
            .merge
            .as_ref()
            .and_then(|m| m.enabled)
            .unwrap_or(true);

        for root in group_order {
            let mut group = groups_map.remove(&root).unwrap_or_default();
            if group.len() <= 1 {
                out.extend(group);
                continue;
            }
            group.sort_by(|a, b| self.compare_duplicates(a, b));
            let mut winner = group.remove(0);
            if merge_enabled {
                let merge_fields = cfg.merge.as_ref().and_then(|m| m.fields.as_deref());
                merge_into_winner(&mut winner, &group, merge_fields);
            }
            out.push(winner);
        }

        out
    }

    fn compare_duplicates(&self, a: &ParsedStream, b: &ParsedStream) -> Ordering {
        let lib_beh = self
            .user_data
            .deduplicator
            .as_ref()
            .and_then(|d| d.library_behaviour.as_deref())
            .unwrap_or("prefer");
        if lib_beh == "prefer" || lib_beh == "exclusive" {
            let la = a.library.unwrap_or(false);
            let lb = b.library.unwrap_or(false);
            if la != lb {
                return lb.cmp(&la);
            }
        }

        let ca = a.service.as_ref().map(|s| s.cached).unwrap_or(false);
        let cb = b.service.as_ref().map(|s| s.cached).unwrap_or(false);
        if ca != cb {
            return cb.cmp(&ca);
        }

        if let Some(ref svcs) = self.user_data.services {
            let ia = a
                .service
                .as_ref()
                .and_then(|sv| svcs.iter().position(|s| s.id == sv.id))
                .unwrap_or(usize::MAX);
            let ib = b
                .service
                .as_ref()
                .and_then(|sv| svcs.iter().position(|s| s.id == sv.id))
                .unwrap_or(usize::MAX);
            if ia != ib {
                return ia.cmp(&ib);
            }
        }

        if let Some(ref presets) = self.user_data.presets {
            let ia = presets
                .iter()
                .position(|p| p.instance_id == a.addon.preset.id)
                .unwrap_or(usize::MAX);
            let ib = presets
                .iter()
                .position(|p| p.instance_id == b.addon.preset.id)
                .unwrap_or(usize::MAX);
            if ia != ib {
                return ia.cmp(&ib);
            }
        }

        let sa = a.torrent.as_ref().and_then(|t| t.seeders).unwrap_or(0);
        let sb = b.torrent.as_ref().and_then(|t| t.seeders).unwrap_or(0);
        sb.cmp(&sa)
    }
}

fn compute_dedup_keys(
    stream: &ParsedStream,
    keys: &[String],
    smart_attrs: &[String],
    round_pct: f64,
) -> Vec<String> {
    let mut out = Vec::new();
    let is_usenet = matches!(stream.stream_type.as_str(), "usenet" | "stremio-usenet");

    if keys.iter().any(|k| k == "filename") {
        if let Some(ref fname) = stream.filename {
            let norm = normalise_filename(fname);
            if !norm.is_empty() {
                out.push(format!("filename:{norm}"));
            }
        }
    }

    if keys.iter().any(|k| k == "infoHash") {
        if !is_usenet {
            if let Some(hash) = stream.torrent.as_ref().and_then(|t| t.info_hash.as_deref()) {
                let idx = stream.torrent.as_ref().and_then(|t| t.file_idx).unwrap_or(0);
                out.push(format!("infoHash:{}:{idx}", hash.to_lowercase()));
            }
        } else if let Some(ref nzb) = stream.nzb_url {
            out.push(format!("infoHash:{nzb}"));
        }
    }

    if keys.iter().any(|k| k == "smartDetect") {
        let mut parts = Vec::new();
        for attr in smart_attrs {
            let val = match attr.as_str() {
                "size" => stream.size.map(|v| geometric_round(v as f64, round_pct)),
                "bitrate" => stream.bitrate.map(|v| geometric_round(v as f64, round_pct)),
                "resolution" => stream.parsed_file.as_ref().and_then(|p| p.resolution.clone()),
                "quality" => stream.parsed_file.as_ref().and_then(|p| p.quality.clone()),
                "encode" => stream.parsed_file.as_ref().and_then(|p| p.encode.clone()),
                "releaseGroup" => stream
                    .parsed_file
                    .as_ref()
                    .and_then(|p| p.release_group.clone()),
                "network" => stream.parsed_file.as_ref().and_then(|p| p.network.clone()),
                "visualTags" => stream
                    .parsed_file
                    .as_ref()
                    .filter(|p| !p.visual_tags.is_empty())
                    .map(|p| {
                        let mut v = p.visual_tags.clone();
                        v.sort();
                        v.join(",")
                    }),
                "audioTags" => stream
                    .parsed_file
                    .as_ref()
                    .filter(|p| !p.audio_tags.is_empty())
                    .map(|p| {
                        let mut v = p.audio_tags.clone();
                        v.sort();
                        v.join(",")
                    }),
                "audioChannels" => stream
                    .parsed_file
                    .as_ref()
                    .filter(|p| !p.audio_channels.is_empty())
                    .map(|p| {
                        let mut v = p.audio_channels.clone();
                        v.sort();
                        v.join(",")
                    }),
                "languages" => stream
                    .parsed_file
                    .as_ref()
                    .filter(|p| !p.languages.is_empty())
                    .map(|p| {
                        let mut v = p.languages.clone();
                        v.sort();
                        v.join(",")
                    }),
                _ => None,
            };
            if let Some(v) = val {
                parts.push(v);
            }
        }
        if !parts.is_empty() {
            let hash = get_simple_text_hash(&parts.join("|"));
            out.push(format!("smartDetect:{hash}"));
        }
    }

    out
}

fn normalise_filename(fname: &str) -> String {
    let stripped = strip_repost_suffixes(fname);
    let lower = stripped.to_lowercase();
    let without_ext = [
        ".mkv", ".mp4", ".avi", ".mov", ".wmv", ".flv", ".webm", ".m4v", ".mpg", ".mpeg",
        ".m2ts", ".ts", ".vob", ".iso",
    ]
    .iter()
    .find_map(|ext| lower.strip_suffix(ext))
    .unwrap_or(&lower);

    without_ext
        .chars()
        .filter(|c| c.is_alphanumeric() || *c == '+')
        .collect()
}

fn geometric_round(value: f64, round_pct: f64) -> String {
    if value <= 0.0 {
        return "0".to_string();
    }
    let log_step = (1.0 + round_pct / 100.0).ln();
    if log_step <= 0.0 {
        return format!("{}", value.round() as u64);
    }
    let bucket = (value.ln() / log_step).round();
    format!("{}", (bucket * log_step).exp().round() as u64)
}

fn merge_into_winner(
    winner: &mut ParsedStream,
    losers: &[ParsedStream],
    fields: Option<&[String]>,
) {
    let wants = |f: &str| fields.map(|list| list.iter().any(|x| x == f)).unwrap_or(true);
    for loser in losers {
        if wants("languages") {
            if let (Some(ref mut wpf), Some(ref lpf)) = (&mut winner.parsed_file, &loser.parsed_file)
            {
                for lang in &lpf.languages {
                    if !wpf.languages.contains(lang) {
                        wpf.languages.push(lang.clone());
                    }
                }
            }
        }
        if wants("subtitles") {
            if let Some(ref lsubs) = loser.subtitles {
                let wsubs = winner.subtitles.get_or_insert_with(Vec::new);
                for sub in lsubs {
                    if !wsubs.iter().any(|s| s.id == sub.id) {
                        wsubs.push(sub.clone());
                    }
                }
            }
        }
        if wants("library") && loser.library == Some(true) {
            winner.library = Some(true);
        }
        if wants("idMatched") && loser.id_matched == Some(true) {
            winner.id_matched = Some(true);
        }
        if wants("seadex") {
            if let Some(ref lsd) = loser.seadex {
                let replace = match &winner.seadex {
                    None => true,
                    Some(wsd) => lsd.is_best && !wsd.is_best,
                };
                if replace {
                    winner.seadex = Some(lsd.clone());
                }
            }
        }
        if wants("sizes") && winner.size.is_none() {
            winner.size = loser.size;
        }
    }
}
