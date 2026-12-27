use std::cmp::Ordering;

use crate::models::{ParsedStream, SortCriterion, StreamContext, UserData};

pub struct StreamSorter {
    user_data: UserData,
}

impl StreamSorter {
    pub fn new(user_data: UserData) -> Self {
        Self { user_data }
    }

    pub fn sort(&self, all_streams: Vec<ParsedStream>, context: &StreamContext) -> Vec<ParsedStream> {
        let media_key = if context.is_anime {
            "anime"
        } else {
            context.media_type.as_str()
        };

        let mut pinned_top = Vec::new();
        let mut pinned_bottom = Vec::new();
        let mut normal = Vec::new();

        for s in all_streams {
            match s.addon.pin_position.as_deref() {
                Some("top") => pinned_top.push(s),
                Some("bottom") => pinned_bottom.push(s),
                _ => normal.push(s),
            }
        }

        let sc = &self.user_data.sort_criteria;
        let mut primary = &sc.global;
        let mut cached_criteria = sc.cached.as_ref();
        let mut uncached_criteria = sc.uncached.as_ref();

        match media_key {
            "movie" => {
                if let Some(ref c) = sc.movies {
                    if !c.is_empty() {
                        primary = c;
                    }
                }
                if let Some(ref c) = sc.cached_movies {
                    if !c.is_empty() {
                        cached_criteria = Some(c);
                    }
                }
                if let Some(ref c) = sc.uncached_movies {
                    if !c.is_empty() {
                        uncached_criteria = Some(c);
                    }
                }
            }
            "series" => {
                if let Some(ref c) = sc.series {
                    if !c.is_empty() {
                        primary = c;
                    }
                }
                if let Some(ref c) = sc.cached_series {
                    if !c.is_empty() {
                        cached_criteria = Some(c);
                    }
                }
                if let Some(ref c) = sc.uncached_series {
                    if !c.is_empty() {
                        uncached_criteria = Some(c);
                    }
                }
            }
            "anime" => {
                if let Some(ref c) = sc.anime {
                    if !c.is_empty() {
                        primary = c;
                    }
                }
                if let Some(ref c) = sc.cached_anime {
                    if !c.is_empty() {
                        cached_criteria = Some(c);
                    }
                }
                if let Some(ref c) = sc.uncached_anime {
                    if !c.is_empty() {
                        uncached_criteria = Some(c);
                    }
                }
            }
            _ => {}
        }

        let sorted_normal = if let (Some(cc), Some(uc)) = (cached_criteria, uncached_criteria) {
            if !cc.is_empty()
                && !uc.is_empty()
                && primary.first().map(|p| p.key.as_str()) == Some("cached")
            {
                let (mut cached, mut uncached): (Vec<_>, Vec<_>) = normal
                    .into_iter()
                    .partition(|s| s.service.as_ref().map(|sv| sv.cached).unwrap_or(true));
                cached.sort_by(|a, b| compare_streams(a, b, cc, &self.user_data));
                uncached.sort_by(|a, b| compare_streams(a, b, uc, &self.user_data));
                if primary[0].direction == "desc" {
                    cached.extend(uncached);
                    cached
                } else {
                    uncached.extend(cached);
                    uncached
                }
            } else {
                normal.sort_by(|a, b| compare_streams(a, b, primary, &self.user_data));
                normal
            }
        } else {
            normal.sort_by(|a, b| compare_streams(a, b, primary, &self.user_data));
            normal
        };

        let mut out = Vec::with_capacity(
            pinned_top.len() + sorted_normal.len() + pinned_bottom.len(),
        );
        out.extend(pinned_top);
        out.extend(sorted_normal);
        out.extend(pinned_bottom);
        out
    }
}

fn compare_streams(
    a: &ParsedStream,
    b: &ParsedStream,
    criteria: &[SortCriterion],
    user_data: &UserData,
) -> Ordering {
    for c in criteria {
        let ord = compare_single_criterion(a, b, c, user_data);
        if ord != Ordering::Equal {
            return ord;
        }
    }
    Ordering::Equal
}

fn compare_single_criterion(
    a: &ParsedStream,
    b: &ParsedStream,
    c: &SortCriterion,
    user_data: &UserData,
) -> Ordering {
    let asc = c.direction == "asc";
    let dir_num = |ord: Ordering| if asc { ord } else { ord.reverse() };
    let dir_pref = |ia: usize, ib: usize| {
        if asc {
            ib.cmp(&ia)
        } else {
            ia.cmp(&ib)
        }
    };

    match c.key.as_str() {
        "cached" => {
            let ca = a.service.as_ref().map(|s| s.cached).unwrap_or(true) as u8;
            let cb = b.service.as_ref().map(|s| s.cached).unwrap_or(true) as u8;
            dir_num(ca.cmp(&cb))
        }
        "library" => {
            let la = a.library.unwrap_or(false) as u8;
            let lb = b.library.unwrap_or(false) as u8;
            dir_num(la.cmp(&lb))
        }
        "size" => dir_num(a.size.unwrap_or(0).cmp(&b.size.unwrap_or(0))),
        "bitrate" => dir_num(a.bitrate.unwrap_or(0).cmp(&b.bitrate.unwrap_or(0))),
        "seeders" => {
            let sa = a.torrent.as_ref().and_then(|t| t.seeders).unwrap_or(0);
            let sb = b.torrent.as_ref().and_then(|t| t.seeders).unwrap_or(0);
            dir_num(sa.cmp(&sb))
        }
        "private" => {
            let pa = a.torrent.as_ref().and_then(|t| t.private).unwrap_or(false) as u8;
            let pb = b.torrent.as_ref().and_then(|t| t.private).unwrap_or(false) as u8;
            dir_num(pa.cmp(&pb))
        }
        "age" => dir_num(
            a.age
                .unwrap_or(0.0)
                .total_cmp(&b.age.unwrap_or(0.0)),
        ),
        "seadex" => {
            let rank = |s: &ParsedStream| -> u8 {
                match &s.seadex {
                    Some(sd) if sd.is_best => 2,
                    Some(sd) if sd.is_seadex => 1,
                    _ => 0,
                }
            };
            dir_num(rank(a).cmp(&rank(b)))
        }
        "regexScore" => dir_num(
            a.regex_score
                .unwrap_or(0.0)
                .total_cmp(&b.regex_score.unwrap_or(0.0)),
        ),
        "streamExpressionScore" => dir_num(
            a.stream_expression_score
                .unwrap_or(0.0)
                .total_cmp(&b.stream_expression_score.unwrap_or(0.0)),
        ),
        "keyword" => {
            let ka = a.keyword_matched.unwrap_or(false) as u8;
            let kb = b.keyword_matched.unwrap_or(false) as u8;
            dir_num(ka.cmp(&kb))
        }
        "resolution" => pref_idx(
            user_data.preferred_resolutions.as_deref(),
            a.parsed_file
                .as_ref()
                .and_then(|p| p.resolution.as_deref())
                .unwrap_or("Unknown"),
            b.parsed_file
                .as_ref()
                .and_then(|p| p.resolution.as_deref())
                .unwrap_or("Unknown"),
            dir_pref,
        ),
        "quality" => pref_idx(
            user_data.preferred_qualities.as_deref(),
            a.parsed_file
                .as_ref()
                .and_then(|p| p.quality.as_deref())
                .unwrap_or("Unknown"),
            b.parsed_file
                .as_ref()
                .and_then(|p| p.quality.as_deref())
                .unwrap_or("Unknown"),
            dir_pref,
        ),
        "encode" => pref_idx(
            user_data.preferred_encodes.as_deref(),
            a.parsed_file
                .as_ref()
                .and_then(|p| p.encode.as_deref())
                .unwrap_or("Unknown"),
            b.parsed_file
                .as_ref()
                .and_then(|p| p.encode.as_deref())
                .unwrap_or("Unknown"),
            dir_pref,
        ),
        "releaseGroup" => pref_idx(
            user_data.preferred_release_groups.as_deref(),
            a.parsed_file
                .as_ref()
                .and_then(|p| p.release_group.as_deref())
                .unwrap_or("Unknown"),
            b.parsed_file
                .as_ref()
                .and_then(|p| p.release_group.as_deref())
                .unwrap_or("Unknown"),
            dir_pref,
        ),
        "streamType" => pref_idx(
            user_data.preferred_stream_types.as_deref(),
            &a.stream_type,
            &b.stream_type,
            dir_pref,
        ),
        "visualTag" => pref_list_idx(
            user_data.preferred_visual_tags.as_deref(),
            a.parsed_file.as_ref().map(|p| p.visual_tags.as_slice()),
            b.parsed_file.as_ref().map(|p| p.visual_tags.as_slice()),
            dir_pref,
        ),
        "audioTag" => pref_list_idx(
            user_data.preferred_audio_tags.as_deref(),
            a.parsed_file.as_ref().map(|p| p.audio_tags.as_slice()),
            b.parsed_file.as_ref().map(|p| p.audio_tags.as_slice()),
            dir_pref,
        ),
        "audioChannel" => pref_list_idx(
            user_data.preferred_audio_channels.as_deref(),
            a.parsed_file.as_ref().map(|p| p.audio_channels.as_slice()),
            b.parsed_file.as_ref().map(|p| p.audio_channels.as_slice()),
            dir_pref,
        ),
        "language" => pref_list_idx(
            user_data.preferred_languages.as_deref(),
            a.parsed_file.as_ref().map(|p| p.languages.as_slice()),
            b.parsed_file.as_ref().map(|p| p.languages.as_slice()),
            dir_pref,
        ),
        "subtitle" => pref_list_idx(
            user_data.preferred_subtitles.as_deref(),
            a.parsed_file.as_ref().and_then(|p| p.subtitles.as_deref()),
            b.parsed_file.as_ref().and_then(|p| p.subtitles.as_deref()),
            dir_pref,
        ),
        "addon" => {
            let Some(ref presets) = user_data.presets else {
                return Ordering::Equal;
            };
            let ia = presets
                .iter()
                .position(|p| p.instance_id == a.addon.preset.id)
                .unwrap_or(usize::MAX);
            let ib = presets
                .iter()
                .position(|p| p.instance_id == b.addon.preset.id)
                .unwrap_or(usize::MAX);
            dir_pref(ia, ib)
        }
        "service" => {
            let Some(ref services) = user_data.services else {
                return Ordering::Equal;
            };
            let ia = a
                .service
                .as_ref()
                .and_then(|sv| services.iter().position(|s| s.id == sv.id))
                .unwrap_or(usize::MAX);
            let ib = b
                .service
                .as_ref()
                .and_then(|sv| services.iter().position(|s| s.id == sv.id))
                .unwrap_or(usize::MAX);
            dir_pref(ia, ib)
        }
        "regexPatterns" => {
            let ia = a
                .regex_matched
                .as_ref()
                .map(|r| r.index)
                .unwrap_or(usize::MAX);
            let ib = b
                .regex_matched
                .as_ref()
                .map(|r| r.index)
                .unwrap_or(usize::MAX);
            dir_pref(ia, ib)
        }
        "streamExpressionMatched" => {
            let ia = a
                .stream_expression_matched
                .as_ref()
                .map(|r| r.index)
                .unwrap_or(usize::MAX);
            let ib = b
                .stream_expression_matched
                .as_ref()
                .map(|r| r.index)
                .unwrap_or(usize::MAX);
            dir_pref(ia, ib)
        }
        _ => Ordering::Equal,
    }
}

fn pref_idx<F>(prefs: Option<&[String]>, va: &str, vb: &str, dir_pref: F) -> Ordering
where
    F: Fn(usize, usize) -> Ordering,
{
    let Some(list) = prefs else {
        return Ordering::Equal;
    };
    let ia = list.iter().position(|x| x == va).unwrap_or(usize::MAX);
    let ib = list.iter().position(|x| x == vb).unwrap_or(usize::MAX);
    dir_pref(ia, ib)
}

fn pref_list_idx<F>(
    prefs: Option<&[String]>,
    va: Option<&[String]>,
    vb: Option<&[String]>,
    dir_pref: F,
) -> Ordering
where
    F: Fn(usize, usize) -> Ordering,
{
    let Some(list) = prefs else {
        return Ordering::Equal;
    };
    let best_idx = |vals: Option<&[String]>| -> usize {
        let items = vals.filter(|v| !v.is_empty());
        match items {
            Some(slice) => slice
                .iter()
                .filter_map(|t| list.iter().position(|p| p == t))
                .min()
                .unwrap_or(usize::MAX),
            None => list.iter().position(|p| p == "Unknown").unwrap_or(usize::MAX),
        }
    };
    dir_pref(best_idx(va), best_idx(vb))
}
