use futures::future::join_all;
use std::collections::HashSet;
use std::time::Instant;

use crate::models::{Addon, AioStreamsError, ParsedStream, StatEntry, StreamContext, UserData};
use crate::parser::stream_expression::evaluate_expression_bool;
use crate::streams::filterer::StreamFilterer;
use crate::wrapper::AddonWrapper;

pub struct FetchResult {
    pub streams: Vec<ParsedStream>,
    pub errors: Vec<AioStreamsError>,
    pub statistics: Vec<StatEntry>,
}

pub struct StreamFetcher {
    user_data: UserData,
    http: reqwest::Client,
}

impl StreamFetcher {
    pub fn new(user_data: UserData, http: reqwest::Client) -> Self {
        Self { user_data, http }
    }

    pub async fn fetch(
        &self,
        addons: &[Addon],
        ctx: &StreamContext,
        filterer: &StreamFilterer,
    ) -> FetchResult {
        let eligible: Vec<Addon> = addons
            .iter()
            .filter(|addon| {
                if let Some(ref mtypes) = addon.media_types {
                    if !mtypes.is_empty() {
                        let mapped = if ctx.is_anime {
                            "anime"
                        } else {
                            ctx.media_type.as_str()
                        };
                        return mtypes.iter().any(|m| m == mapped);
                    }
                }
                true
            })
            .cloned()
            .collect();

        // Grouped / sequential fetching when configured.
        if let Some(ref groups_cfg) = self.user_data.groups {
            if groups_cfg.enabled == Some(true) {
                if let Some(ref groupings) = groups_cfg.groupings {
                    if !groupings.is_empty() {
                        return self
                            .fetch_grouped(&eligible, groupings, ctx, filterer)
                            .await;
                    }
                }
            }
        }

        self.fetch_parallel(&eligible, ctx, filterer).await
    }

    async fn fetch_parallel(
        &self,
        addons: &[Addon],
        ctx: &StreamContext,
        filterer: &StreamFilterer,
    ) -> FetchResult {
        let futures = addons
            .iter()
            .map(|addon| fetch_one(addon.clone(), self.http.clone(), ctx));
        let outcomes = join_all(futures).await;

        let mut all_streams = Vec::new();
        let mut all_errors = Vec::new();
        let mut all_stats = Vec::new();

        for outcome in outcomes {
            all_errors.extend(outcome.errors);
            all_stats.push(outcome.stat);
            all_streams.extend(outcome.streams);
        }

        let filtered = filterer.filter(all_streams, ctx);
        FetchResult {
            streams: filtered,
            errors: all_errors,
            statistics: all_stats,
        }
    }

    async fn fetch_grouped(
        &self,
        addons: &[Addon],
        groupings: &[crate::models::AddonGroupEntry],
        ctx: &StreamContext,
        filterer: &StreamFilterer,
    ) -> FetchResult {
        let mut all_streams = Vec::new();
        let mut all_errors = Vec::new();
        let mut all_stats = Vec::new();
        let mut fetched_ids: HashSet<String> = HashSet::new();

        for (idx, group) in groupings.iter().enumerate() {
            let group_addons: Vec<Addon> = addons
                .iter()
                .filter(|a| group.addons.contains(&a.preset.id))
                .cloned()
                .collect();

            if idx > 0 && !group.condition.trim().is_empty() {
                let should_continue =
                    evaluate_expression_bool(&all_streams, &group.condition, ctx).unwrap_or(true);
                if !should_continue {
                    break;
                }
            }

            for a in &group_addons {
                fetched_ids.insert(a.preset.id.clone());
            }

            let res = self.fetch_parallel(&group_addons, ctx, filterer).await;
            all_streams.extend(res.streams);
            all_errors.extend(res.errors);
            all_stats.extend(res.statistics);
        }

        // Fetch any addons not assigned to a group if dynamic condition still wants more.
        let ungrouped: Vec<Addon> = addons
            .iter()
            .filter(|a| !fetched_ids.contains(&a.preset.id))
            .cloned()
            .collect();
        if !ungrouped.is_empty() {
            let exit_met = self
                .user_data
                .dynamic_addon_fetching
                .as_ref()
                .filter(|d| d.enabled == Some(true))
                .and_then(|d| d.condition.as_deref())
                .and_then(|cond| evaluate_expression_bool(&all_streams, cond, ctx).ok())
                .unwrap_or(false);
            if !exit_met {
                let res = self.fetch_parallel(&ungrouped, ctx, filterer).await;
                all_streams.extend(res.streams);
                all_errors.extend(res.errors);
                all_stats.extend(res.statistics);
            }
        }

        FetchResult {
            streams: all_streams,
            errors: all_errors,
            statistics: all_stats,
        }
    }
}

struct OneAddonOutcome {
    streams: Vec<ParsedStream>,
    errors: Vec<AioStreamsError>,
    stat: StatEntry,
}

async fn fetch_one(
    addon: Addon,
    http: reqwest::Client,
    ctx: &StreamContext,
) -> OneAddonOutcome {
    let start = Instant::now();
    let display_name = addon.display_name();
    let wrapper = AddonWrapper::new(addon.clone(), http);

    match wrapper.get_streams(&ctx.media_type, &ctx.id).await {
        Ok(streams) => {
            let mut errors = Vec::new();
            let mut usable = Vec::new();
            for s in streams {
                if s.stream_type == "error" {
                    let err = s.error.as_ref();
                    errors.push(AioStreamsError {
                        title: Some(format!(
                            "[❌] {}",
                            err.map(|e| e.title.as_str()).unwrap_or(&display_name)
                        )),
                        description: Some(
                            err.map(|e| e.description.clone())
                                .unwrap_or_else(|| "Unknown error".to_string()),
                        ),
                    });
                } else {
                    usable.push(s);
                }
            }
            let elapsed = start.elapsed().as_millis();
            let icon = if errors.is_empty() { "🟢" } else { "🟠" };
            let status = if errors.is_empty() {
                "SUCCESS"
            } else {
                "PARTIAL SUCCESS"
            };
            let stat = StatEntry {
                title: format!("{icon} [{display_name}] Scrape Summary"),
                description: format!(
                    "✔ Status      : {status}\n📦 Streams    : {}\n⏱️ Time       : {elapsed}ms",
                    usable.len()
                ),
                forced: None,
            };
            OneAddonOutcome {
                streams: usable,
                errors,
                stat,
            }
        }
        Err(e) => {
            let elapsed = start.elapsed().as_millis();
            let err_msg = e.message;
            let stat = StatEntry {
                title: format!("🔴 [{display_name}] Scrape Summary"),
                description: format!(
                    "✖ Status      : FAILED\n📋 Details    : {err_msg}\n⏱️ Time       : {elapsed}ms"
                ),
                forced: None,
            };
            OneAddonOutcome {
                streams: Vec::new(),
                errors: vec![AioStreamsError {
                    title: Some(format!("[❌] {display_name}")),
                    description: Some(err_msg),
                }],
                stat,
            }
        }
    }
}
