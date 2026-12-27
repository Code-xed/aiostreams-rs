use std::collections::{HashMap, HashSet};

use crate::models::{ParsedStream, UserData};

pub struct StreamLimiter {
    user_data: UserData,
}

impl StreamLimiter {
    pub fn new(user_data: UserData) -> Self {
        Self { user_data }
    }

    pub fn limit(&self, streams: Vec<ParsedStream>) -> Vec<ParsedStream> {
        let Some(ref limits) = self.user_data.result_limits else {
            return streams;
        };

        let is_conjunctive = limits.mode.as_deref() == Some("conjunctive");
        let mut to_remove: HashSet<usize> = HashSet::new();

        if is_conjunctive {
            let mut enabled_limits = Vec::new();
            for opt in [
                limits.resolution,
                limits.addon,
                limits.service,
                limits.quality,
                limits.indexer,
                limits.release_group,
                limits.stream_type,
            ]
            .into_iter()
            .flatten()
            {
                enabled_limits.push(opt);
            }
            let composite_limit = enabled_limits.into_iter().min();
            let mut composite_counts: HashMap<String, usize> = HashMap::new();
            let mut global_count = 0usize;

            for (idx, stream) in streams.iter().enumerate() {
                if let Some(g) = limits.global {
                    if global_count >= g {
                        to_remove.insert(idx);
                        continue;
                    }
                }
                if stream.should_passthrough_stage("limit") || stream.stream_type == "info" {
                    continue;
                }
                if let Some(comp_cap) = composite_limit {
                    let mut parts = Vec::new();
                    if limits.resolution.is_some() {
                        parts.push(
                            stream
                                .parsed_file
                                .as_ref()
                                .and_then(|p| p.resolution.as_deref())
                                .unwrap_or("Unknown")
                                .to_string(),
                        );
                    }
                    if limits.addon.is_some() {
                        parts.push(stream.addon.preset.id.clone());
                    }
                    if limits.service.is_some() {
                        parts.push(
                            stream
                                .service
                                .as_ref()
                                .map(|s| s.id.as_str())
                                .unwrap_or("none")
                                .to_string(),
                        );
                    }
                    if limits.quality.is_some() {
                        parts.push(
                            stream
                                .parsed_file
                                .as_ref()
                                .and_then(|p| p.quality.as_deref())
                                .unwrap_or("Unknown")
                                .to_string(),
                        );
                    }
                    if limits.indexer.is_some() {
                        parts.push(stream.indexer.as_deref().unwrap_or("none").to_string());
                    }
                    if limits.release_group.is_some() {
                        parts.push(
                            stream
                                .parsed_file
                                .as_ref()
                                .and_then(|p| p.release_group.as_deref())
                                .unwrap_or("Unknown")
                                .to_string(),
                        );
                    }
                    if limits.stream_type.is_some() {
                        parts.push(stream.stream_type.clone());
                    }
                    let key = parts.join("|");
                    let count = composite_counts.get(&key).copied().unwrap_or(0);
                    if count >= comp_cap {
                        to_remove.insert(idx);
                        continue;
                    }
                    composite_counts.insert(key, count + 1);
                }
                global_count += 1;
            }
        } else {
            let mut c_indexer: HashMap<String, usize> = HashMap::new();
            let mut c_rg: HashMap<String, usize> = HashMap::new();
            let mut c_res: HashMap<String, usize> = HashMap::new();
            let mut c_qual: HashMap<String, usize> = HashMap::new();
            let mut c_addon: HashMap<String, usize> = HashMap::new();
            let mut c_type: HashMap<String, usize> = HashMap::new();
            let mut c_svc: HashMap<String, usize> = HashMap::new();
            let mut c_global = 0usize;

            for (idx, stream) in streams.iter().enumerate() {
                if let Some(g) = limits.global {
                    if c_global >= g {
                        to_remove.insert(idx);
                        continue;
                    }
                }
                if stream.should_passthrough_stage("limit") || stream.stream_type == "info" {
                    continue;
                }
                if let (Some(cap), Some(ref indexer)) = (limits.indexer, &stream.indexer) {
                    let count = c_indexer.get(indexer).copied().unwrap_or(0);
                    if count >= cap {
                        to_remove.insert(idx);
                        continue;
                    }
                    c_indexer.insert(indexer.clone(), count + 1);
                }
                if let (Some(cap), Some(rg)) = (
                    limits.release_group,
                    stream.parsed_file.as_ref().and_then(|p| p.release_group.as_ref()),
                ) {
                    let count = c_rg.get(rg).copied().unwrap_or(0);
                    if count >= cap {
                        to_remove.insert(idx);
                        continue;
                    }
                    c_rg.insert(rg.clone(), count + 1);
                }
                if let Some(cap) = limits.resolution {
                    let key = stream
                        .parsed_file
                        .as_ref()
                        .and_then(|p| p.resolution.as_deref())
                        .unwrap_or("Unknown");
                    let count = c_res.get(key).copied().unwrap_or(0);
                    if count >= cap {
                        to_remove.insert(idx);
                        continue;
                    }
                    c_res.insert(key.to_string(), count + 1);
                }
                if let Some(cap) = limits.quality {
                    let key = stream
                        .parsed_file
                        .as_ref()
                        .and_then(|p| p.quality.as_deref())
                        .unwrap_or("Unknown");
                    let count = c_qual.get(key).copied().unwrap_or(0);
                    if count >= cap {
                        to_remove.insert(idx);
                        continue;
                    }
                    c_qual.insert(key.to_string(), count + 1);
                }
                if let Some(cap) = limits.addon {
                    let key = &stream.addon.preset.id;
                    let count = c_addon.get(key).copied().unwrap_or(0);
                    if count >= cap {
                        to_remove.insert(idx);
                        continue;
                    }
                    c_addon.insert(key.clone(), count + 1);
                }
                if let Some(cap) = limits.stream_type {
                    let key = &stream.stream_type;
                    let count = c_type.get(key).copied().unwrap_or(0);
                    if count >= cap {
                        to_remove.insert(idx);
                        continue;
                    }
                    c_type.insert(key.clone(), count + 1);
                }
                if let (Some(cap), Some(ref svc)) = (limits.service, &stream.service) {
                    let count = c_svc.get(&svc.id).copied().unwrap_or(0);
                    if count >= cap {
                        to_remove.insert(idx);
                        continue;
                    }
                    c_svc.insert(svc.id.clone(), count + 1);
                }
                c_global += 1;
            }
        }

        streams
            .into_iter()
            .enumerate()
            .filter(|(idx, _)| !to_remove.contains(idx))
            .map(|(_, s)| s)
            .collect()
    }
}
