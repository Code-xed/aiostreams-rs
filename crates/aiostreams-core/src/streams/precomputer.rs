use fancy_regex::Regex as FancyRegex;

use crate::models::{ParsedStream, RegexMatchedInfo, StreamContext, StreamExpressionMatchedInfo, UserData};
use crate::parser::stream_expression::select_streams;

pub struct StreamPrecomputer {
    user_data: UserData,
}

impl StreamPrecomputer {
    pub fn new(user_data: UserData) -> Self {
        Self { user_data }
    }

    pub fn precompute_preferred(
        &self,
        streams: &mut [ParsedStream],
        ctx: &mut StreamContext,
    ) {
        self.compute_regex_matches(streams, ctx);
        self.compute_expression_matches(streams, ctx);
        self.compute_keywords(streams);
    }

    fn compute_regex_matches(&self, streams: &mut [ParsedStream], ctx: &mut StreamContext) {
        if let Some(ref patterns) = self.user_data.preferred_regex_patterns {
            let compiled: Vec<(usize, Option<String>, String, FancyRegex)> = patterns
                .iter()
                .enumerate()
                .filter_map(|(idx, p)| {
                    FancyRegex::new(&format!("(?i){}", p.pattern))
                        .ok()
                        .map(|re| (idx, p.name.clone(), p.pattern.clone(), re))
                })
                .collect();

            for stream in streams.iter_mut() {
                let hay = stream_haystack(stream);
                for (idx, name, pat, re) in &compiled {
                    if re.is_match(&hay).unwrap_or(false) {
                        stream.regex_matched = Some(RegexMatchedInfo {
                            name: name.clone(),
                            pattern: Some(pat.clone()),
                            index: *idx,
                        });
                        break;
                    }
                }
            }
        }

        if let Some(ref ranked) = self.user_data.ranked_regex_patterns {
            let compiled: Vec<(Option<String>, f64, FancyRegex)> = ranked
                .iter()
                .filter_map(|r| {
                    FancyRegex::new(&format!("(?i){}", r.pattern))
                        .ok()
                        .map(|re| (r.name.clone(), r.score, re))
                })
                .collect();

            let mut max_score = 0.0f64;
            for stream in streams.iter_mut() {
                let hay = stream_haystack(stream);
                let mut total = 0.0f64;
                let mut matched_names = Vec::new();
                for (name, score, re) in &compiled {
                    if re.is_match(&hay).unwrap_or(false) {
                        total += *score;
                        if let Some(n) = name {
                            matched_names.push(n.clone());
                        }
                    }
                }
                if !matched_names.is_empty() || total != 0.0 {
                    stream.regex_score = Some(total);
                    stream.ranked_regexes_matched = Some(matched_names);
                    if total > max_score {
                        max_score = total;
                    }
                }
            }
            ctx.max_regex_score = max_score;
        }
    }

    fn compute_expression_matches(&self, streams: &mut [ParsedStream], ctx: &mut StreamContext) {
        if let Some(ref preferred) = self.user_data.preferred_stream_expressions {
            let snapshot = streams.to_vec();
            for (idx, entry) in preferred.iter().enumerate() {
                if !entry.enabled {
                    continue;
                }
                if let Ok((selected, _)) = select_streams(&snapshot, &entry.expression, ctx) {
                    for s in selected {
                        if let Some(target) = streams.iter_mut().find(|x| x.id == s.id) {
                            if target.stream_expression_matched.is_none() {
                                target.stream_expression_matched = Some(StreamExpressionMatchedInfo {
                                    name: None,
                                    index: idx,
                                });
                            }
                        }
                    }
                }
            }
        }

        if let Some(ref ranked) = self.user_data.ranked_stream_expressions {
            let snapshot = streams.to_vec();
            let mut max_score = 0.0f64;
            for entry in ranked {
                if !entry.enabled {
                    continue;
                }
                if let Ok((selected, _)) = select_streams(&snapshot, &entry.expression, ctx) {
                    for s in selected {
                        if let Some(target) = streams.iter_mut().find(|x| x.id == s.id) {
                            let next = target.stream_expression_score.unwrap_or(0.0) + entry.score;
                            target.stream_expression_score = Some(next);
                            if next > max_score {
                                max_score = next;
                            }
                        }
                    }
                }
            }
            ctx.max_se_score = max_score;
        }
    }

    fn compute_keywords(&self, streams: &mut [ParsedStream]) {
        let Some(ref kws) = self.user_data.preferred_keywords else {
            return;
        };
        if kws.is_empty() {
            return;
        }
        let lower_kws: Vec<String> = kws.iter().map(|k| k.to_lowercase()).collect();
        for s in streams.iter_mut() {
            let hay = stream_haystack(s).to_lowercase();
            if lower_kws.iter().any(|k| hay.contains(k)) {
                s.keyword_matched = Some(true);
            }
        }
    }
}

pub fn stream_haystack(stream: &ParsedStream) -> String {
    format!(
        "{} {} {} {} {}",
        stream.filename.as_deref().unwrap_or(""),
        stream.folder_name.as_deref().unwrap_or(""),
        stream.original_name.as_deref().unwrap_or(""),
        stream.original_description.as_deref().unwrap_or(""),
        stream.indexer.as_deref().unwrap_or(""),
    )
}
