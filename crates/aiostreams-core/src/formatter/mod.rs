use std::collections::HashSet;

use crate::constants::{
    builtin_formatter_definition, language_to_code, language_to_emoji, service_display_name,
    service_short_name,
};
use crate::models::{ExtendedMetadata, ParsedStream, StreamContext, UserData};

const REMOVE_LINE_SENTINEL: &str = "\u{E001}REMOVE_LINE\u{E002}";

#[derive(Debug, Clone)]
pub struct FormatterContext {
    pub user_data: UserData,
    pub addon_name: String,
    pub media_type: String,
    pub is_anime: bool,
    pub query_type: String,
    pub season: Option<u32>,
    pub episode: Option<u32>,
    pub metadata: Option<ExtendedMetadata>,
    pub max_se_score: f64,
    pub max_regex_score: f64,
}

impl FormatterContext {
    pub fn from_stream_context(
        user_data: UserData,
        addon_name: String,
        ctx: &StreamContext,
    ) -> Self {
        Self {
            user_data,
            addon_name,
            media_type: ctx.media_type.clone(),
            is_anime: ctx.is_anime,
            query_type: ctx.query_type.clone(),
            season: ctx.season(),
            episode: ctx.episode(),
            metadata: ctx.metadata.clone(),
            max_se_score: ctx.max_se_score,
            max_regex_score: ctx.max_regex_score,
        }
    }
}

#[derive(Debug, Clone)]
pub struct FormattedOutput {
    pub name: String,
    pub description: String,
}

#[derive(Debug, Clone)]
enum FieldValue {
    Absent,
    Bool(bool),
    Num(f64),
    Str(String),
    List(Vec<String>),
}

impl FieldValue {
    fn is_present(&self) -> bool {
        match self {
            Self::Absent => false,
            Self::Bool(_) => true,
            Self::Num(_) => true,
            Self::Str(s) => !s.is_empty(),
            Self::List(v) => !v.is_empty(),
        }
    }

    fn is_truthy(&self) -> bool {
        match self {
            Self::Absent => false,
            Self::Bool(b) => *b,
            Self::Num(n) => *n != 0.0,
            Self::Str(s) => !s.is_empty() && s != "false",
            Self::List(v) => !v.is_empty(),
        }
    }

    fn as_f64(&self) -> Option<f64> {
        match self {
            Self::Num(n) => Some(*n),
            Self::Str(s) => s.parse().ok(),
            Self::Bool(b) => Some(if *b { 1.0 } else { 0.0 }),
            _ => None,
        }
    }

    fn as_display(&self) -> String {
        match self {
            Self::Absent => String::new(),
            Self::Bool(b) => b.to_string(),
            Self::Num(n) => {
                if n.fract() == 0.0 {
                    format!("{}", *n as i64)
                } else {
                    format!("{n:.2}")
                }
            }
            Self::Str(s) => s.clone(),
            Self::List(v) => v.join(", "),
        }
    }
}

#[derive(Debug, Clone)]
enum Node {
    Raw(String),
    NewLine,
    RemoveLine,
    Group(Vec<Node>),
    Expr {
        operands: Vec<Operand>,
        comparators: Vec<String>,
        check: Option<Check>,
    },
}

#[derive(Debug, Clone)]
struct Operand {
    section: String,
    property: String,
    modifiers: Vec<String>,
}

#[derive(Debug, Clone)]
struct Check {
    true_tpl: String,
    false_tpl: String,
}

pub struct Formatter {
    name_template: String,
    desc_template: String,
    ctx: FormatterContext,
}

impl Formatter {
    pub fn from_context(ctx: FormatterContext) -> Self {
        let (name_template, desc_template) = resolve_templates(&ctx.user_data);
        Self {
            name_template,
            desc_template,
            ctx,
        }
    }

    pub fn format(&self, stream: &ParsedStream) -> FormattedOutput {
        let name = self.render(&self.name_template, stream, 0);
        let description = self.render(&self.desc_template, stream, 0);
        FormattedOutput {
            name: clean_rendered(&name),
            description: clean_rendered(&description),
        }
    }

    fn render(&self, template: &str, stream: &ParsedStream, depth: usize) -> String {
        if depth > 8 {
            return String::new();
        }
        let nodes = parse_template(template);
        self.eval_nodes(&nodes, stream, depth).unwrap_or_default()
    }

    fn eval_nodes(&self, nodes: &[Node], stream: &ParsedStream, depth: usize) -> Option<String> {
        let mut out = String::new();
        for node in nodes {
            match node {
                Node::Raw(t) => out.push_str(t),
                Node::NewLine => out.push('\n'),
                Node::RemoveLine => out.push_str(REMOVE_LINE_SENTINEL),
                Node::Group(children) => {
                    if let Some(rendered) = self.eval_group(children, stream, depth) {
                        out.push_str(&rendered);
                    }
                }
                Node::Expr {
                    operands,
                    comparators,
                    check,
                } => {
                    if let Some(s) =
                        self.eval_expr(operands, comparators, check.as_ref(), stream, depth)
                    {
                        out.push_str(&s);
                    }
                }
            }
        }
        Some(out)
    }

    fn eval_group(&self, children: &[Node], stream: &ParsedStream, depth: usize) -> Option<String> {
        let mut out = String::new();
        let mut any_expr = false;
        let mut any_present = false;
        for node in children {
            match node {
                Node::Raw(t) => out.push_str(t),
                Node::NewLine => out.push('\n'),
                Node::RemoveLine => out.push_str(REMOVE_LINE_SENTINEL),
                Node::Group(nested) => {
                    if let Some(sub) = self.eval_group(nested, stream, depth) {
                        out.push_str(&sub);
                        any_present = true;
                    }
                }
                Node::Expr {
                    operands,
                    comparators,
                    check,
                } => {
                    any_expr = true;
                    let val = self.eval_expr(operands, comparators, check.as_ref(), stream, depth)?;
                    if !val.is_empty() {
                        any_present = true;
                    }
                    out.push_str(&val);
                }
            }
        }
        if any_expr && !any_present {
            None
        } else {
            Some(out)
        }
    }

    fn eval_expr(
        &self,
        operands: &[Operand],
        comparators: &[String],
        check: Option<&Check>,
        stream: &ParsedStream,
        depth: usize,
    ) -> Option<String> {
        if operands.is_empty() {
            return Some(String::new());
        }
        if comparators.is_empty() && check.is_none() {
            let val = self.eval_operand(&operands[0], stream);
            if !val.is_present() {
                return None;
            }
            return Some(val.as_display());
        }

        let result_bool = self.eval_chain(operands, comparators, stream);
        if let Some(chk) = check {
            let branch = if result_bool {
                &chk.true_tpl
            } else {
                &chk.false_tpl
            };
            Some(self.render(branch, stream, depth + 1))
        } else {
            Some(result_bool.to_string())
        }
    }

    fn eval_chain(
        &self,
        operands: &[Operand],
        comparators: &[String],
        stream: &ParsedStream,
    ) -> bool {
        if operands.is_empty() {
            return false;
        }
        let mut idx = 0;
        let mut current = self.eval_operand(&operands[0], stream);
        let mut acc = current.is_truthy();

        while idx < comparators.len() {
            let cmp = comparators[idx].to_lowercase();
            match cmp.as_str() {
                "and" => {
                    if !acc {
                        return false;
                    }
                    idx += 1;
                    if idx < operands.len() {
                        current = self.eval_operand(&operands[idx], stream);
                        acc = current.is_truthy();
                    }
                }
                "or" => {
                    if acc {
                        return true;
                    }
                    idx += 1;
                    if idx < operands.len() {
                        current = self.eval_operand(&operands[idx], stream);
                        acc = current.is_truthy();
                    }
                }
                _ => {
                    let target = cmp;
                    acc = match target.as_str() {
                        "exists" => current.is_present(),
                        "istrue" => current.is_truthy(),
                        "isfalse" => !current.is_truthy(),
                        _ if target.starts_with('=') => {
                            let rhs = target.trim_start_matches('=').trim();
                            current.as_display().eq_ignore_ascii_case(rhs)
                        }
                        _ if target.starts_with("!=") => {
                            let rhs = target.trim_start_matches("!=").trim();
                            !current.as_display().eq_ignore_ascii_case(rhs)
                        }
                        _ if target.starts_with(">=") => {
                            let rhs: f64 = target.trim_start_matches(">=").trim().parse().unwrap_or(0.0);
                            current.as_f64().map(|n| n >= rhs).unwrap_or(false)
                        }
                        _ if target.starts_with("<=") => {
                            let rhs: f64 = target.trim_start_matches("<=").trim().parse().unwrap_or(0.0);
                            current.as_f64().map(|n| n <= rhs).unwrap_or(false)
                        }
                        _ if target.starts_with('>') => {
                            let rhs: f64 = target.trim_start_matches('>').trim().parse().unwrap_or(0.0);
                            current.as_f64().map(|n| n > rhs).unwrap_or(false)
                        }
                        _ if target.starts_with('<') => {
                            let rhs: f64 = target.trim_start_matches('<').trim().parse().unwrap_or(0.0);
                            current.as_f64().map(|n| n < rhs).unwrap_or(false)
                        }
                        _ if target.starts_with('~') => {
                            let rhs = target.trim_start_matches('~').trim().to_lowercase();
                            current.as_display().to_lowercase().contains(&rhs)
                        }
                        _ => current.is_truthy(),
                    };
                    idx += 1;
                    if idx < operands.len() {
                        current = self.eval_operand(&operands[idx], stream);
                    }
                }
            }
        }
        acc
    }

    fn eval_operand(&self, op: &Operand, stream: &ParsedStream) -> FieldValue {
        let mut val = resolve_field(&op.section, &op.property, stream, &self.ctx);
        for m in &op.modifiers {
            val = apply_modifier(val, m);
        }
        val
    }
}

fn resolve_templates(user_data: &UserData) -> (String, String) {
    let id = user_data.formatter.id.as_str();
    if id == "custom" {
        if let Some(custom) = user_data
            .formatter
            .definitions
            .as_ref()
            .and_then(|d| d.custom.as_ref())
        {
            return (custom.name.clone(), custom.description.clone());
        }
    }
    if let Some(ov) = user_data
        .formatter
        .definitions
        .as_ref()
        .and_then(|d| d.overrides.as_ref())
        .and_then(|m| m.get(id))
    {
        return (ov.name.clone(), ov.description.clone());
    }
    if let Some(def) = builtin_formatter_definition(id).or_else(|| builtin_formatter_definition("gdrive")) {
        return (def.name.to_string(), def.description.to_string());
    }
    ("{addon.name}".to_string(), "{stream.filename}".to_string())
}

fn resolve_field(
    section: &str,
    property: &str,
    stream: &ParsedStream,
    ctx: &FormatterContext,
) -> FieldValue {
    let pf = stream.parsed_file.as_ref();
    match (section.to_lowercase().as_str(), property.to_lowercase().as_str()) {
        ("config", "addonname") => FieldValue::Str(ctx.addon_name.clone()),
        ("addon", "name") => FieldValue::Str(stream.addon.display_name()),
        ("addon", "presetid") => FieldValue::Str(stream.addon.preset.id.clone()),
        ("addon", "manifesturl") => FieldValue::Str(stream.addon.manifest_url.clone()),
        ("service", "id") => stream
            .service
            .as_ref()
            .map(|s| FieldValue::Str(s.id.clone()))
            .unwrap_or(FieldValue::Absent),
        ("service", "shortname") => stream
            .service
            .as_ref()
            .map(|s| FieldValue::Str(service_short_name(&s.id).to_string()))
            .unwrap_or(FieldValue::Absent),
        ("service", "name") => stream
            .service
            .as_ref()
            .map(|s| FieldValue::Str(service_display_name(&s.id).to_string()))
            .unwrap_or(FieldValue::Absent),
        ("service", "cached") => stream
            .service
            .as_ref()
            .map(|s| FieldValue::Bool(s.cached))
            .unwrap_or(FieldValue::Absent),
        ("stream", "filename") => stream
            .filename
            .clone()
            .map(FieldValue::Str)
            .unwrap_or(FieldValue::Absent),
        ("stream", "foldername") => stream
            .folder_name
            .clone()
            .map(FieldValue::Str)
            .unwrap_or(FieldValue::Absent),
        ("stream", "size") => stream
            .size
            .map(|s| FieldValue::Num(s as f64))
            .unwrap_or(FieldValue::Absent),
        ("stream", "foldersize") => stream
            .folder_size
            .map(|s| FieldValue::Num(s as f64))
            .unwrap_or(FieldValue::Absent),
        ("stream", "bitrate") => stream
            .bitrate
            .map(|b| FieldValue::Num(b as f64))
            .unwrap_or(FieldValue::Absent),
        ("stream", "duration") => stream
            .duration
            .map(|d| FieldValue::Num(d as f64))
            .unwrap_or(FieldValue::Absent),
        ("stream", "seeders") => stream
            .torrent
            .as_ref()
            .and_then(|t| t.seeders)
            .map(|s| FieldValue::Num(s as f64))
            .unwrap_or(FieldValue::Absent),
        ("stream", "private") => stream
            .torrent
            .as_ref()
            .and_then(|t| t.private)
            .map(FieldValue::Bool)
            .unwrap_or(FieldValue::Absent),
        ("stream", "infohash") => stream
            .torrent
            .as_ref()
            .and_then(|t| t.info_hash.clone())
            .map(FieldValue::Str)
            .unwrap_or(FieldValue::Absent),
        ("stream", "age") => stream
            .age
            .map(format_age_hours)
            .map(FieldValue::Str)
            .unwrap_or(FieldValue::Absent),
        ("stream", "agehours") => stream
            .age
            .map(FieldValue::Num)
            .unwrap_or(FieldValue::Absent),
        ("stream", "indexer") => stream
            .indexer
            .clone()
            .map(FieldValue::Str)
            .unwrap_or(FieldValue::Absent),
        ("stream", "type") => FieldValue::Str(stream.stream_type.clone()),
        ("stream", "message") => stream
            .message
            .clone()
            .map(FieldValue::Str)
            .unwrap_or(FieldValue::Absent),
        ("stream", "proxied") => FieldValue::Bool(stream.proxied.unwrap_or(false)),
        ("stream", "library") => FieldValue::Bool(stream.library.unwrap_or(false)),
        ("stream", "preloading") => FieldValue::Bool(stream.preloading.unwrap_or(false)),
        ("stream", "idmatched") => FieldValue::Bool(stream.id_matched.unwrap_or(false)),
        ("stream", "seadex") => FieldValue::Bool(stream.seadex.as_ref().map(|s| s.is_seadex).unwrap_or(false)),
        ("stream", "seadexbest") => FieldValue::Bool(stream.seadex.as_ref().map(|s| s.is_best).unwrap_or(false)),
        ("stream", "sescore") => stream
            .stream_expression_score
            .map(FieldValue::Num)
            .unwrap_or(FieldValue::Absent),
        ("stream", "nsescore") => stream
            .stream_expression_score
            .map(|s| {
                let norm = if ctx.max_se_score > 0.0 {
                    (s / ctx.max_se_score).clamp(0.0, 1.0)
                } else {
                    0.0
                };
                FieldValue::Num(norm)
            })
            .unwrap_or(FieldValue::Absent),
        ("stream", "regexmatched") => stream
            .regex_matched
            .as_ref()
            .and_then(|r| r.name.clone().or_else(|| r.pattern.clone()))
            .map(FieldValue::Str)
            .unwrap_or(FieldValue::Absent),
        ("stream", "rsematched") => stream
            .ranked_stream_expressions_matched
            .clone()
            .map(FieldValue::List)
            .unwrap_or(FieldValue::Absent),
        ("stream", "resolution") => pf
            .and_then(|p| p.resolution.clone())
            .map(FieldValue::Str)
            .unwrap_or(FieldValue::Absent),
        ("stream", "quality") => pf
            .and_then(|p| p.quality.clone())
            .map(FieldValue::Str)
            .unwrap_or(FieldValue::Absent),
        ("stream", "encode") => pf
            .and_then(|p| p.encode.clone())
            .map(FieldValue::Str)
            .unwrap_or(FieldValue::Absent),
        ("stream", "releasegroup") => pf
            .and_then(|p| p.release_group.clone())
            .map(FieldValue::Str)
            .unwrap_or(FieldValue::Absent),
        ("stream", "network") => pf
            .and_then(|p| p.network.clone())
            .map(FieldValue::Str)
            .unwrap_or(FieldValue::Absent),
        ("stream", "title") => pf
            .and_then(|p| p.title.clone())
            .map(FieldValue::Str)
            .unwrap_or(FieldValue::Absent),
        ("stream", "year") => pf
            .and_then(|p| p.year.clone())
            .map(FieldValue::Str)
            .unwrap_or(FieldValue::Absent),
        ("stream", "country") => pf
            .and_then(|p| p.country.clone())
            .map(FieldValue::Str)
            .unwrap_or(FieldValue::Absent),
        ("stream", "date") => pf
            .and_then(|p| p.date.clone())
            .map(FieldValue::Str)
            .unwrap_or(FieldValue::Absent),
        ("stream", "visualtags") => pf
            .map(|p| FieldValue::List(p.visual_tags.clone()))
            .unwrap_or(FieldValue::Absent),
        ("stream", "audiotags") => pf
            .map(|p| FieldValue::List(p.audio_tags.clone()))
            .unwrap_or(FieldValue::Absent),
        ("stream", "audiochannels") => pf
            .map(|p| FieldValue::List(p.audio_channels.clone()))
            .unwrap_or(FieldValue::Absent),
        ("stream", "editions") => pf
            .and_then(|p| p.editions.clone())
            .map(FieldValue::List)
            .unwrap_or(FieldValue::Absent),
        ("stream", "languages") => pf
            .map(|p| FieldValue::List(p.languages.clone()))
            .unwrap_or(FieldValue::Absent),
        ("stream", "languageemojis") => pf
            .map(|p| {
                FieldValue::List(p.languages.iter().map(|l| language_to_emoji(l)).collect())
            })
            .unwrap_or(FieldValue::Absent),
        ("stream", "languagecodes") => pf
            .map(|p| FieldValue::List(p.languages.iter().map(|l| language_to_code(l)).collect()))
            .unwrap_or(FieldValue::Absent),
        ("stream", "smalllanguagecodes") => pf
            .map(|p| {
                FieldValue::List(
                    p.languages
                        .iter()
                        .map(|l| to_smallcaps(&language_to_code(l)))
                        .collect(),
                )
            })
            .unwrap_or(FieldValue::Absent),
        ("stream", "subtitles") => pf
            .and_then(|p| p.subtitles.clone())
            .map(FieldValue::List)
            .unwrap_or(FieldValue::Absent),
        ("stream", "subtitleemojis") => pf
            .and_then(|p| p.subtitles.as_ref())
            .map(|subs| FieldValue::List(subs.iter().map(|l| language_to_emoji(l)).collect()))
            .unwrap_or(FieldValue::Absent),
        ("stream", "seasonpack") => pf
            .and_then(|p| p.season_pack)
            .map(FieldValue::Bool)
            .unwrap_or(FieldValue::Absent),
        ("stream", "subbed") => pf
            .and_then(|p| p.subbed)
            .map(FieldValue::Bool)
            .unwrap_or(FieldValue::Absent),
        ("stream", "dubbed") => pf
            .and_then(|p| p.dubbed)
            .map(FieldValue::Bool)
            .unwrap_or(FieldValue::Absent),
        ("stream", "formattedseasons") => pf
            .and_then(|p| p.seasons.as_ref())
            .filter(|s| !s.is_empty())
            .map(|s| FieldValue::Str(format!("S{:02}", s[0])))
            .unwrap_or(FieldValue::Absent),
        ("stream", "formattedepisodes") => pf
            .and_then(|p| p.episodes.as_ref())
            .filter(|e| !e.is_empty())
            .map(|e| FieldValue::Str(format!("E{:02}", e[0])))
            .unwrap_or(FieldValue::Absent),
        ("stream", "seasonepisode") => {
            let mut parts = Vec::new();
            if let Some(seasons) = pf.and_then(|p| p.seasons.as_ref()) {
                if let Some(s) = seasons.first() {
                    parts.push(format!("S{s:02}"));
                }
            }
            if let Some(episodes) = pf.and_then(|p| p.episodes.as_ref()) {
                if let Some(e) = episodes.first() {
                    parts.push(format!("E{e:02}"));
                }
            }
            if parts.is_empty() {
                FieldValue::Absent
            } else {
                FieldValue::List(parts)
            }
        }
        ("metadata", "querytype") => FieldValue::Str(ctx.query_type.clone()),
        ("metadata", "type") => FieldValue::Str(ctx.media_type.clone()),
        ("metadata", "isanime") => FieldValue::Bool(ctx.is_anime),
        ("metadata", "title") => ctx
            .metadata
            .as_ref()
            .and_then(|m| m.title.clone())
            .map(FieldValue::Str)
            .unwrap_or(FieldValue::Absent),
        _ => FieldValue::Absent,
    }
}

fn apply_modifier(val: FieldValue, modifier: &str) -> FieldValue {
    let lower = modifier.trim().to_lowercase();
    if lower == "bytes" || lower == "bytes2" || lower == "sbytes" {
        if let Some(n) = val.as_f64() {
            return FieldValue::Str(format_bytes(n));
        }
        return val;
    }
    if lower == "sbitrate" {
        if let Some(n) = val.as_f64() {
            return FieldValue::Str(format_bitrate(n));
        }
        return val;
    }
    if lower == "time" {
        if let Some(ms) = val.as_f64() {
            let total_secs = (ms / 1000.0) as u64;
            let h = total_secs / 3600;
            let m = (total_secs % 3600) / 60;
            let s = total_secs % 60;
            let text = if h > 0 {
                format!("{h}h {m}m")
            } else {
                format!("{m}m {s}s")
            };
            return FieldValue::Str(text);
        }
        return val;
    }
    if lower == "upper" {
        return FieldValue::Str(val.as_display().to_uppercase());
    }
    if lower == "lower" {
        return FieldValue::Str(val.as_display().to_lowercase());
    }
    if lower == "title" {
        return FieldValue::Str(to_title_case(&val.as_display()));
    }
    if lower == "smallcaps" {
        return FieldValue::Str(to_smallcaps(&val.as_display()));
    }
    if lower == "string" {
        return FieldValue::Str(val.as_display());
    }
    if lower == "first" {
        return match val {
            FieldValue::List(v) => v.into_iter().next().map(FieldValue::Str).unwrap_or(FieldValue::Absent),
            other => other,
        };
    }
    if lower == "last" {
        return match val {
            FieldValue::List(v) => v.into_iter().last().map(FieldValue::Str).unwrap_or(FieldValue::Absent),
            other => other,
        };
    }
    if lower == "unique" {
        return match val {
            FieldValue::List(v) => {
                let mut seen = HashSet::new();
                let uniq = v.into_iter().filter(|x| seen.insert(x.clone())).collect();
                FieldValue::List(uniq)
            }
            other => other,
        };
    }
    if lower == "sort" || lower == "lsort" {
        return match val {
            FieldValue::List(mut v) => {
                v.sort();
                FieldValue::List(v)
            }
            other => other,
        };
    }
    if lower == "rsort" {
        return match val {
            FieldValue::List(mut v) => {
                v.sort();
                v.reverse();
                FieldValue::List(v)
            }
            other => other,
        };
    }
    if lower == "reverse" {
        return match val {
            FieldValue::List(mut v) => {
                v.reverse();
                FieldValue::List(v)
            }
            other => other,
        };
    }
    if lower == "length" {
        return match val {
            FieldValue::List(v) => FieldValue::Num(v.len() as f64),
            FieldValue::Str(s) => FieldValue::Num(s.chars().count() as f64),
            FieldValue::Absent => FieldValue::Num(0.0),
            _ => FieldValue::Num(1.0),
        };
    }
    if lower == "languagecode" {
        return FieldValue::Str(language_to_code(&val.as_display()));
    }
    if lower == "star" {
        let score = val.as_f64().unwrap_or(0.0).clamp(0.0, 1.0);
        let filled = (score * 5.0).round() as usize;
        let stars = format!("{}{}", "★".repeat(filled), "☆".repeat(5 - filled));
        return FieldValue::Str(stars);
    }
    if lower.starts_with("join(") && lower.ends_with(')') {
        let sep = extract_single_arg(modifier).unwrap_or_else(|| ", ".to_string());
        return match val {
            FieldValue::List(v) => FieldValue::Str(v.join(&sep)),
            other => other,
        };
    }
    if lower.starts_with("truncate(") && lower.ends_with(')') {
        let n: usize = extract_single_arg(modifier)
            .and_then(|s| s.parse().ok())
            .unwrap_or(30);
        let text = val.as_display();
        let truncated: String = text.chars().take(n).collect();
        return FieldValue::Str(if text.chars().count() > n {
            format!("{truncated}…")
        } else {
            truncated
        });
    }
    if lower.starts_with("replace(") && lower.ends_with(')') {
        let args = extract_csv_args(modifier);
        if args.len() >= 2 {
            return FieldValue::Str(val.as_display().replace(&args[0], &args[1]));
        }
        return val;
    }
    if lower.starts_with("translate(") && lower.ends_with(')') {
        let args = extract_csv_args(modifier);
        if args.len() >= 2 {
            let from_chars: Vec<char> = args[0].chars().collect();
            let to_chars: Vec<char> = args[1].chars().collect();
            let mapped: String = val
                .as_display()
                .chars()
                .map(|c| {
                    from_chars
                        .iter()
                        .position(|&fc| fc == c)
                        .and_then(|idx| to_chars.get(idx).copied())
                        .unwrap_or(c)
                })
                .collect();
            return FieldValue::Str(mapped);
        }
        return val;
    }
    if lower.starts_with("remove(") && lower.ends_with(')') {
        let targets = extract_csv_args(modifier);
        return match val {
            FieldValue::List(v) => FieldValue::List(
                v.into_iter()
                    .filter(|item| !targets.iter().any(|t| t == item))
                    .collect(),
            ),
            FieldValue::Str(mut s) => {
                for t in targets {
                    s = s.replace(&t, "");
                }
                FieldValue::Str(s)
            }
            other => other,
        };
    }
    val
}

fn extract_single_arg(modifier: &str) -> Option<String> {
    let start = modifier.find('(')?;
    let end = modifier.rfind(')')?;
    let inner = modifier[start + 1..end].trim();
    Some(inner.trim_matches(|c| c == '\'' || c == '"').to_string())
}

fn extract_csv_args(modifier: &str) -> Vec<String> {
    let Some(start) = modifier.find('(') else {
        return Vec::new();
    };
    let Some(end) = modifier.rfind(')') else {
        return Vec::new();
    };
    modifier[start + 1..end]
        .split(',')
        .map(|s| s.trim().trim_matches(|c| c == '\'' || c == '"').to_string())
        .collect()
}

pub fn format_bytes(bytes: f64) -> String {
    if bytes <= 0.0 {
        return "0 B".to_string();
    }
    let units = ["B", "KB", "MB", "GB", "TB"];
    let mut val = bytes;
    let mut idx = 0;
    while val >= 1024.0 && idx < units.len() - 1 {
        val /= 1024.0;
        idx += 1;
    }
    if idx <= 1 {
        format!("{val:.0} {}", units[idx])
    } else {
        format!("{val:.2} {}", units[idx])
    }
}

pub fn format_bitrate(bps: f64) -> String {
    if bps <= 0.0 {
        return "0 bps".to_string();
    }
    if bps >= 1_000_000.0 {
        format!("{:.1} Mbps", bps / 1_000_000.0)
    } else if bps >= 1_000.0 {
        format!("{:.0} Kbps", bps / 1_000.0)
    } else {
        format!("{bps:.0} bps")
    }
}

fn format_age_hours(hours: f64) -> String {
    if hours < 24.0 {
        format!("{:.0}h", hours.max(1.0))
    } else if hours < 24.0 * 30.0 {
        format!("{:.0}d", (hours / 24.0).round())
    } else if hours < 24.0 * 365.0 {
        format!("{:.0}mo", (hours / (24.0 * 30.0)).round())
    } else {
        format!("{:.1}y", hours / (24.0 * 365.0))
    }
}

fn to_title_case(s: &str) -> String {
    s.split_whitespace()
        .map(|w| {
            let mut chars = w.chars();
            match chars.next() {
                Some(first) => format!("{}{}", first.to_uppercase(), chars.as_str().to_lowercase()),
                None => String::new(),
            }
        })
        .collect::<Vec<_>>()
        .join(" ")
}

fn to_smallcaps(s: &str) -> String {
    s.chars()
        .map(|c| match c.to_ascii_lowercase() {
            'a' => 'ᴀ',
            'b' => 'ʙ',
            'c' => 'ᴄ',
            'd' => 'ᴅ',
            'e' => 'ᴇ',
            'f' => 'ғ',
            'g' => 'ɢ',
            'h' => 'ʜ',
            'i' => 'ɪ',
            'j' => 'ᴊ',
            'k' => 'ᴋ',
            'l' => 'ʟ',
            'm' => 'ᴍ',
            'n' => 'ɴ',
            'o' => 'ᴏ',
            'p' => 'ᴘ',
            'q' => 'ǫ',
            'r' => 'ʀ',
            's' => 's',
            't' => 'ᴛ',
            'u' => 'ᴜ',
            'v' => 'ᴠ',
            'w' => 'ᴡ',
            'x' => 'x',
            'y' => 'ʏ',
            'z' => 'ᴢ',
            _ => c,
        })
        .collect()
}

fn clean_rendered(text: &str) -> String {
    text.lines()
        .filter(|line| !line.contains(REMOVE_LINE_SENTINEL))
        .map(|line| line.trim_end())
        .filter(|line| !line.trim().is_empty())
        .collect::<Vec<_>>()
        .join("\n")
}

fn parse_template(input: &str) -> Vec<Node> {
    let chars: Vec<char> = input.chars().collect();
    let mut nodes = Vec::new();
    let mut raw = String::new();
    let mut i = 0;

    while i < chars.len() {
        if chars[i] == '{' {
            if i + 1 < chars.len() && chars[i + 1] == '?' {
                if let Some(end_idx) = find_matching_group_end(&chars, i + 2) {
                    if !raw.is_empty() {
                        nodes.push(Node::Raw(std::mem::take(&mut raw)));
                    }
                    let inner: String = chars[i + 2..end_idx].iter().collect();
                    nodes.push(Node::Group(parse_template(&inner)));
                    i = end_idx + 2;
                    continue;
                }
            }
            if let Some(end_idx) = find_matching_brace(&chars, i) {
                if !raw.is_empty() {
                    nodes.push(Node::Raw(std::mem::take(&mut raw)));
                }
                let inner: String = chars[i + 1..end_idx].iter().collect();
                nodes.push(parse_brace_node(&inner));
                i = end_idx + 1;
                continue;
            }
        }
        raw.push(chars[i]);
        i += 1;
    }
    if !raw.is_empty() {
        nodes.push(Node::Raw(raw));
    }
    nodes
}

fn find_matching_group_end(chars: &[char], start: usize) -> Option<usize> {
    let mut i = start;
    let mut in_quote: Option<char> = None;
    let mut brace_depth = 0usize;
    while i + 1 < chars.len() {
        let c = chars[i];
        if let Some(q) = in_quote {
            if c == q {
                in_quote = None;
            }
        } else if c == '"' || c == '\'' {
            in_quote = Some(c);
        } else if c == '{' {
            brace_depth += 1;
        } else if c == '}' && brace_depth > 0 {
            brace_depth -= 1;
        } else if c == '?' && chars[i + 1] == '}' && brace_depth == 0 {
            return Some(i);
        }
        i += 1;
    }
    None
}

fn find_matching_brace(chars: &[char], open_idx: usize) -> Option<usize> {
    let mut depth = 0usize;
    let mut i = open_idx;
    let mut in_quote: Option<char> = None;
    while i < chars.len() {
        let c = chars[i];
        if let Some(q) = in_quote {
            if c == q {
                in_quote = None;
            }
        } else if c == '"' || c == '\'' {
            in_quote = Some(c);
        } else if c == '{' {
            depth += 1;
        } else if c == '}' {
            depth -= 1;
            if depth == 0 {
                return Some(i);
            }
        }
        i += 1;
    }
    None
}

fn parse_brace_node(inner: &str) -> Node {
    let trimmed = inner.trim();
    if trimmed.eq_ignore_ascii_case("tools.newLine") {
        return Node::NewLine;
    }
    if trimmed.eq_ignore_ascii_case("tools.removeLine") {
        return Node::RemoveLine;
    }

    let (expr_part, check) = split_check_block(trimmed);
    let parts = split_double_colon(expr_part);
    if parts.is_empty() {
        return Node::Raw(format!("{{{inner}}}"));
    }

    let mut operands = Vec::new();
    let mut comparators = Vec::new();

    // First segment is always an operand (section.property).
    let Some(first_op) = parse_operand(parts[0]) else {
        return Node::Raw(format!("{{{inner}}}"));
    };
    operands.push(first_op);

    let mut idx = 1;
    while idx < parts.len() {
        let seg = parts[idx].trim();
        let lower = seg.to_lowercase();
        if matches!(lower.as_str(), "and" | "or") {
            comparators.push(lower);
            if idx + 1 < parts.len() {
                if let Some(op) = parse_operand(parts[idx + 1]) {
                    operands.push(op);
                    idx += 2;
                    continue;
                }
            }
            idx += 1;
        } else if is_comparator_segment(&lower) {
            comparators.push(seg.to_string());
            idx += 1;
        } else if let Some(last_op) = operands.last_mut() {
            last_op.modifiers.push(seg.to_string());
            idx += 1;
        } else {
            idx += 1;
        }
    }

    Node::Expr {
        operands,
        comparators,
        check,
    }
}

fn is_comparator_segment(seg: &str) -> bool {
    matches!(seg, "exists" | "istrue" | "isfalse")
        || seg.starts_with('=')
        || seg.starts_with("!=")
        || seg.starts_with('>')
        || seg.starts_with('<')
        || seg.starts_with('~')
}

fn parse_operand(seg: &str) -> Option<Operand> {
    let (sec, prop) = seg.trim().split_once('.')?;
    Some(Operand {
        section: sec.trim().to_string(),
        property: prop.trim().to_string(),
        modifiers: Vec::new(),
    })
}

fn split_double_colon(s: &str) -> Vec<&str> {
    let bytes = s.as_bytes();
    let mut parts = Vec::new();
    let mut last = 0;
    let mut i = 0;
    let mut paren = 0usize;
    let mut quote: Option<u8> = None;
    while i < bytes.len() {
        let b = bytes[i];
        if let Some(q) = quote {
            if b == q {
                quote = None;
            }
        } else if b == b'\'' || b == b'"' {
            quote = Some(b);
        } else if b == b'(' {
            paren += 1;
        } else if b == b')' && paren > 0 {
            paren -= 1;
        } else if paren == 0 && b == b':' && i + 1 < bytes.len() && bytes[i + 1] == b':' {
            parts.push(&s[last..i]);
            i += 2;
            last = i;
            continue;
        }
        i += 1;
    }
    parts.push(&s[last..]);
    parts
}

fn split_check_block(s: &str) -> (&str, Option<Check>) {
    let bytes = s.as_bytes();
    let mut quote: Option<u8> = None;
    let mut paren = 0usize;
    let mut bracket_start: Option<usize> = None;

    for (i, &b) in bytes.iter().enumerate() {
        if let Some(q) = quote {
            if b == q {
                quote = None;
            }
        } else if b == b'\'' || b == b'"' {
            quote = Some(b);
        } else if b == b'(' {
            paren += 1;
        } else if b == b')' && paren > 0 {
            paren -= 1;
        } else if paren == 0 && b == b'[' {
            bracket_start = Some(i);
            break;
        }
    }

    let Some(start) = bracket_start else {
        return (s, None);
    };
    if !s.ends_with(']') {
        return (s, None);
    }
    let inner = &s[start + 1..s.len() - 1];
    let expr_part = s[..start].trim();

    if let Some((t_raw, f_raw)) = split_top_level_pipes(inner) {
        let true_tpl = unquote_branch(t_raw);
        let false_tpl = unquote_branch(f_raw);
        return (
            expr_part,
            Some(Check {
                true_tpl,
                false_tpl,
            }),
        );
    }
    (expr_part, None)
}

fn split_top_level_pipes(s: &str) -> Option<(&str, &str)> {
    let bytes = s.as_bytes();
    let mut quote: Option<u8> = None;
    let mut brace = 0usize;
    let mut i = 0;
    while i + 1 < bytes.len() {
        let b = bytes[i];
        if let Some(q) = quote {
            if b == q && (i == 0 || bytes[i - 1] != b'\\') {
                quote = None;
            }
        } else if b == b'"' || b == b'\'' {
            quote = Some(b);
        } else if b == b'{' {
            brace += 1;
        } else if b == b'}' && brace > 0 {
            brace -= 1;
        } else if brace == 0 && b == b'|' && bytes[i + 1] == b'|' {
            return Some((&s[..i], &s[i + 2..]));
        }
        i += 1;
    }
    None
}

fn unquote_branch(s: &str) -> String {
    let t = s.trim();
    if (t.starts_with('"') && t.ends_with('"') && t.len() >= 2)
        || (t.starts_with('\'') && t.ends_with('\'') && t.len() >= 2)
    {
        t[1..t.len() - 1].to_string()
    } else {
        t.to_string()
    }
}
