use fancy_regex::Regex as FancyRegex;
use once_cell::sync::Lazy;
use regex::Regex;
use std::collections::HashSet;

use crate::constants::{DEFAULT_REPOST_SUFFIXES, RESOLUTIONS};
use crate::models::ParsedFile;

fn make_fancy(pattern: &str) -> FancyRegex {
    let full = format!(r"(?i)(?<![^\s\[(_\-.,])({pattern})(?=[\s\[()\]_.\-,]|$)");
    FancyRegex::new(&full).expect("valid parse regex")
}

fn make_lang(pattern: &str) -> FancyRegex {
    make_fancy(&format!(r"{pattern}(?![ .\-_]?sub(title)?s?)"))
}

struct ParseTables {
    resolutions: Vec<(&'static str, FancyRegex)>,
    qualities: Vec<(&'static str, FancyRegex)>,
    visual_tags: Vec<(&'static str, FancyRegex)>,
    audio_tags: Vec<(&'static str, FancyRegex)>,
    audio_channels: Vec<(&'static str, FancyRegex)>,
    encodes: Vec<(&'static str, FancyRegex)>,
    languages: Vec<(&'static str, FancyRegex)>,
}

static PARSE_TABLES: Lazy<ParseTables> = Lazy::new(|| ParseTables {
    resolutions: vec![
        (
            "2160p",
            make_fancy(r"(bd|hd|m)?(4k|2160(p|i)?)|u(ltra)?[ .\-_]?hd|3840\s?x\s?(\d{4})"),
        ),
        (
            "1440p",
            make_fancy(r"(bd|hd|m)?(1440(p|i)?)|2k|w?q(uad)?[ .\-_]?hd|2560\s?x(\d{4})"),
        ),
        (
            "1080p",
            make_fancy(r"(bd|hd|m)?(1080(p|i)?)|f(ull)?[ .\-_]?hd|1920\s?x\s?(\d{3,4})"),
        ),
        (
            "720p",
            make_fancy(r"(bd|hd|m)?((720|800)(p|i)?)|hd|1280\s?x\s?(\d{3,4})"),
        ),
        ("576p", make_fancy(r"(bd|hd|m)?((576|534)(p|i)?)")),
        ("480p", make_fancy(r"(bd|hd|m)?(480(p|i)?)|sd")),
        ("360p", make_fancy(r"(bd|hd|m)?(360(p|i)?)")),
        ("240p", make_fancy(r"(bd|hd|m)?(240(p|i)?)")),
        ("144p", make_fancy(r"(bd|hd|m)?(144(p|i)?)")),
    ],
    qualities: vec![
        (
            "BluRay REMUX",
            make_fancy(r"(?<!dvd.*)(bd|br|b|uhd)?remux(?!.*dvd)"),
        ),
        (
            "BluRay",
            make_fancy(r"(?<!remux.*)((bd|blu[ .\-_]?ray)([ .\-_]?rip)?|br[ .\-_]?rip)(?!.*remux)"),
        ),
        (
            "WEB-DL",
            make_fancy(r"web[ .\-_]?(dl)?(?![ .\-_]?(rip|DLRip|cam))"),
        ),
        ("WEBRip", make_fancy(r"web[ .\-_]?rip")),
        ("HDRip", make_fancy(r"hd[ .\-_]?rip|web[ .\-_]?dl[ .\-_]?rip")),
        ("HC HD-Rip", make_fancy(r"hc|hd[ .\-_]?rip")),
        (
            "DVD REMUX",
            make_fancy(r"(hd[ .\-_]?)?dvd.*remux|remux.*(hd[ .\-_]?)?dvd"),
        ),
        ("DVDRip", make_fancy(r"dvd[ .\-_]?(rip|mux|r|full|5|9)?")),
        (
            "HDTV",
            make_fancy(r"(hd|pd)tv|tv[ .\-_]?rip|hdtv[ .\-_]?rip|dsr(ip)?|sat[ .\-_]?rip"),
        ),
        ("CAM", make_fancy(r"cam|hdcam|cam[ .\-_]?rip")),
        ("TS", make_fancy(r"telesync|ts|hd[ .\-_]?ts|pdvd|predvd(rip)?")),
        ("TC", make_fancy(r"telecine|tc|hd[ .\-_]?tc")),
        ("SCR", make_fancy(r"((dvd|bd|web|hd)?[ .\-_]?)?(scr(eener)?)")),
    ],
    visual_tags: vec![
        ("10bit", make_fancy(r"10[ .\-_]?bit|hi10p?")),
        ("HDR10+", make_fancy(r"hdr[ .\-_]?10[ .\-_]?(p(lus)?|[+])")),
        (
            "HDR10",
            make_fancy(r"hdr[ .\-_]?10(?![ .\-_]?(?:\+|p(?:lus)?|bit|hi))"),
        ),
        (
            "HDR",
            make_fancy(r"hdr(?![ .\-_]?(?:10(?![ .\-_]?(?:bit|hi))|\+|p(?:lus)?))"),
        ),
        ("HLG", make_fancy(r"hlg")),
        (
            "DV",
            make_fancy(r"do?(lby)?[ .\-_]?vi?(sion)?(?:[ .\-_]?atmos)?|dv"),
        ),
        ("3D", make_fancy(r"(bd)?(3|three)[ .\-_]?(d(imension)?(al)?)")),
        ("IMAX", make_fancy(r"imax")),
        ("AI", make_fancy(r"ai|ai(enhanced?|re[ .\-_]?graded?)")),
        (
            "Upscaled",
            make_fancy(r"(ai)?(uprez|ups(uhd|cal(ed?|ing)(uhd)?))(ai)?"),
        ),
        ("SDR", make_fancy(r"sdr")),
        ("H-OU", make_fancy(r"h?(alf)?[ .\-_]?(ou|over[ .\-_]?under)")),
        (
            "H-SBS",
            make_fancy(r"h?(alf)?[ .\-_]?(sbs|side[ .\-_]?by[ .\-_]?side)"),
        ),
    ],
    audio_tags: vec![
        ("Atmos", make_fancy(r"atmos|ddpa\d?")),
        (
            "DD+",
            make_fancy(
                r"(d(olby)?[ .\-_]?d(igital)?[ .\-_]?((p(lus)?|\+)a?)(?:[ .\-_]?(2[ .\-_]?0|5[ .\-_]?1|7[ .\-_]?1))?)|e[ .\-_]?ac[ .\-_]?3",
            ),
        ),
        (
            "DD",
            make_fancy(
                r"(d(olby)?[ .\-_]?d(igital)?(?:[ .\-_]?(5[ .\-_]?1|7[ .\-_]?1|2[ .\-_]?0?))?)|(?<!e[ .\-_]?)ac[ .\-_]?3",
            ),
        ),
        ("DTS:X", make_fancy(r"dts[ .\-:_]?x")),
        ("DTS-HD MA", make_fancy(r"dts[ .\-_]?hd[ .\-_]?ma")),
        ("DTS-HD", make_fancy(r"dts[ .\-_]?hd(?![ .\-_]?ma)")),
        ("DTS-ES", make_fancy(r"dts[ .\-_]?es")),
        (
            "DTS",
            make_fancy(r"dts(?![ .\-:_]?(x(?=[\s\[()\]_.\-,]|$)|hd[ .\-_]?(ma)?|es))"),
        ),
        ("TrueHD", make_fancy(r"true[ .\-_]?hd")),
        ("PCM", make_fancy(r"l?pcm")),
        ("OPUS", make_fancy(r"opus")),
        ("AAC", make_fancy(r"q?aac(?:[ .\-_]?2)?")),
        ("FLAC", make_fancy(r"flac(?:[ .\-_]?(lossless|2\.0|x[2-4]))?")),
    ],
    audio_channels: vec![
        ("2.0", make_fancy(r"(d(olby)?[ .\-_]?d(igital)?)?2[ .\-_]?0(ch)?")),
        (
            "5.1",
            make_fancy(r"(d(olby)?[ .\-_]?d(igital)?[ .\-_]?((p(lus)?|\+)a?)?)?5[ .\-_]?1(ch)?"),
        ),
        (
            "6.1",
            make_fancy(r"(d(olby)?[ .\-_]?d(igital)?[ .\-_]?((p(lus)?|\+)a?)?)?6[ .\-_]?1(ch)?"),
        ),
        (
            "7.1",
            make_fancy(r"(d(olby)?[ .\-_]?d(igital)?[ .\-_]?((p(lus)?|\+)a?)?)?7[ .\-_]?1(ch)?"),
        ),
    ],
    encodes: vec![
        ("HEVC", make_fancy(r"hevc[ .\-_]?(10)?|[xh][ .\-_]?265")),
        ("AVC", make_fancy(r"avc|[xh][ .\-_]?264")),
        ("AV1", make_fancy(r"av1")),
        ("VC-1", make_fancy(r"vc[ .\-_]?1")),
        ("XviD", make_fancy(r"xvid")),
        ("DivX", make_fancy(r"divx|dvix")),
        ("MPEG-4", make_fancy(r"mpeg[ .\-_]?4")),
    ],
    languages: vec![
        ("Multi", make_lang(r"multi")),
        (
            "Dual Audio",
            make_lang(r"dual[ .\-_]?(audio|lang(uage)?|flac|ac3|aac2?)"),
        ),
        ("Dubbed", make_lang(r"dub(s|bed|bing)?")),
        ("English", make_lang(r"english|eng")),
        ("Japanese", make_lang(r"japanese|jap|jpn")),
        ("Chinese", make_lang(r"chinese|chi")),
        ("Russian", make_lang(r"russian|rus")),
        ("Arabic", make_lang(r"arabic|ara")),
        ("Portuguese", make_lang(r"portuguese")),
        (
            "Portuguese (Brazil)",
            make_lang(r"portuguese[ .\-_]?brazil|pt[ .\-_]?br"),
        ),
        ("Spanish", make_lang(r"spanish|spa|esp")),
        (
            "French",
            make_lang(r"french|fra|fr|vf|vff|vfi|vf2|vfq|truefrench"),
        ),
        ("German", make_lang(r"deu(tsch)?(land)?|ger(man)?")),
        ("Italian", make_lang(r"italian|ita")),
        ("Korean", make_lang(r"korean|kor")),
        ("Hindi", make_lang(r"hindi|hin")),
        ("Bengali", make_lang(r"bengali|ben(?![ .\-_]?the[ .\-_]?men)")),
        ("Punjabi", make_lang(r"punjabi|pan")),
        ("Marathi", make_lang(r"marathi|mar")),
        ("Gujarati", make_lang(r"gujarati|guj")),
        ("Tamil", make_lang(r"tamil|tam")),
        ("Telugu", make_lang(r"telugu|tel")),
        ("Kannada", make_lang(r"kannada|kan")),
        ("Malayalam", make_lang(r"malayalam|mal")),
        ("Thai", make_lang(r"thai|tha")),
        ("Vietnamese", make_lang(r"vietnamese|vie")),
        ("Indonesian", make_lang(r"indonesian|ind")),
        ("Turkish", make_lang(r"turkish|tur")),
        ("Hebrew", make_lang(r"hebrew|heb")),
        ("Persian", make_lang(r"persian|per")),
        ("Ukrainian", make_lang(r"ukrainian|ukr")),
        ("Greek", make_lang(r"greek|ell")),
        ("Lithuanian", make_lang(r"lithuanian|lit")),
        ("Latvian", make_lang(r"latvian|lav")),
        ("Estonian", make_lang(r"estonian|est")),
        ("Polish", make_lang(r"polish|pol")),
        ("Czech", make_lang(r"czech|cze")),
        ("Slovak", make_lang(r"slovak|slo")),
        ("Hungarian", make_lang(r"hungarian|hun")),
        ("Romanian", make_lang(r"romanian|rum")),
        ("Bulgarian", make_lang(r"bulgarian|bul")),
        ("Serbian", make_lang(r"serbian|srp")),
        ("Croatian", make_lang(r"croatian|hrv")),
        ("Slovenian", make_lang(r"slovenian|slv")),
        ("Dutch", make_lang(r"dutch|dut")),
        ("Danish", make_lang(r"danish|dan")),
        ("Finnish", make_lang(r"finnish|fin")),
        ("Swedish", make_lang(r"swedish|swe")),
        ("Norwegian", make_lang(r"norwegian|nor")),
        ("Malay", make_lang(r"malay")),
        ("Latino", make_lang(r"latino|lat")),
    ],
});

static YEAR_RE: Lazy<Regex> = Lazy::new(|| Regex::new(r"(?i)(?:^|[\s.\-_(\[])(19\d{2}|20[0-3]\d)(?:$|[\s.\-_)\]])").unwrap());
static SE_RE: Lazy<Regex> = Lazy::new(|| Regex::new(r"(?i)\bS(?:eason)?[ .\-_]?(\d{1,2})(?:[ .\-_]?E(?:pisode)?[ .\-_]?(\d{1,4})(?:[-~]E?(\d{1,4}))?)?\b").unwrap());
static X_SE_RE: Lazy<Regex> = Lazy::new(|| Regex::new(r"(?i)\b(\d{1,2})x(\d{1,4})\b").unwrap());
static EP_ONLY_RE: Lazy<Regex> = Lazy::new(|| Regex::new(r"(?i)(?:^|[\s.\-_\[])(?:E|Ep\.?|Episode)[ .\-_]?(\d{1,4})(?:[-~](\d{1,4}))?(?:$|[\s.\-_\]])").unwrap());
static EXT_RE: Lazy<Regex> = Lazy::new(|| Regex::new(r"(?i)\.(mkv|mp4|avi|mov|wmv|flv|webm|m4v|mpg|mpeg|m2ts|ts|iso|vob)$").unwrap());
static GROUP_RE: Lazy<Regex> = Lazy::new(|| Regex::new(r"-([A-Za-z0-9]{2,20})(?:\.[A-Za-z0-9]{2,4})?$").unwrap());
static DATE_RE: Lazy<Regex> = Lazy::new(|| Regex::new(r"\b(20\d{2}[.\-/]\d{2}[.\-/]\d{2})\b").unwrap());
static NETWORK_RE: Lazy<Regex> = Lazy::new(|| Regex::new(r"(?i)\b(AMZN|NF|Netflix|DSNP|HULU|ATVP|HMAX|MAX|PMTP|PCOK|STAN|CRAV|IT|BBC|iP)\b").unwrap());

pub fn strip_repost_suffixes(filename: &str) -> String {
    let mut out = filename.trim().to_string();
    let mut changed = true;
    while changed {
        changed = false;
        for suffix in DEFAULT_REPOST_SUFFIXES {
            if let Some(stem) = suffix.strip_suffix('*') {
                if let Some(pos) = out.rfind('-') {
                    let tail = &out[pos + 1..];
                    if tail.to_lowercase().starts_with(&stem.to_lowercase()) {
                        out.truncate(pos);
                        changed = true;
                        break;
                    }
                }
            } else {
                let needle = format!("-{suffix}");
                if out.to_lowercase().ends_with(&needle.to_lowercase()) {
                    let new_len = out.len() - needle.len();
                    out.truncate(new_len);
                    changed = true;
                    break;
                }
            }
        }
    }
    out
}

pub fn normalise_resolution(raw: &str) -> Option<String> {
    let lower = raw.to_lowercase();
    if lower == "4k" || lower == "uhd" {
        return Some("2160p".to_string());
    }
    if RESOLUTIONS.contains(&lower.as_str()) {
        return Some(lower);
    }
    if let Some(num_str) = lower.strip_suffix('p') {
        if let Ok(num) = num_str.parse::<i32>() {
            let candidates = [2160, 1440, 1080, 720, 576, 480, 360, 240, 144];
            let best = candidates
                .iter()
                .min_by_key(|&&c| (c - num).abs())
                .copied()
                .unwrap_or(1080);
            return Some(format!("{best}p"));
        }
    }
    None
}

fn match_first(text: &str, table: &[(&'static str, FancyRegex)]) -> Option<String> {
    for (tag, re) in table {
        if re.is_match(text).unwrap_or(false) {
            return Some((*tag).to_string());
        }
    }
    None
}

fn match_all(text: &str, table: &[(&'static str, FancyRegex)]) -> Vec<String> {
    let mut results = Vec::new();
    for (tag, re) in table {
        if re.is_match(text).unwrap_or(false) {
            results.push((*tag).to_string());
        }
    }
    results
}

pub struct FileParser;

impl FileParser {
    pub fn parse(raw_filename: &str) -> ParsedFile {
        let cleaned = strip_repost_suffixes(raw_filename);
        let extension = EXT_RE
            .captures(&cleaned)
            .and_then(|c| c.get(1))
            .map(|m| m.as_str().to_lowercase());
        let without_ext = EXT_RE.replace(&cleaned, "").to_string();

        let year = YEAR_RE
            .captures(&without_ext)
            .and_then(|c| c.get(1))
            .map(|m| m.as_str().to_string());

        let mut seasons: Vec<u32> = Vec::new();
        let mut episodes: Vec<u32> = Vec::new();
        for caps in SE_RE.captures_iter(&without_ext) {
            if let Some(s) = caps.get(1).and_then(|m| m.as_str().parse::<u32>().ok()) {
                if !seasons.contains(&s) {
                    seasons.push(s);
                }
            }
            if let Some(e1) = caps.get(2).and_then(|m| m.as_str().parse::<u32>().ok()) {
                if let Some(e2) = caps.get(3).and_then(|m| m.as_str().parse::<u32>().ok()) {
                    for ep in e1..=e2.min(e1 + 100) {
                        if !episodes.contains(&ep) {
                            episodes.push(ep);
                        }
                    }
                } else if !episodes.contains(&e1) {
                    episodes.push(e1);
                }
            }
        }
        if seasons.is_empty() {
            for caps in X_SE_RE.captures_iter(&without_ext) {
                if let (Some(s), Some(e)) = (
                    caps.get(1).and_then(|m| m.as_str().parse::<u32>().ok()),
                    caps.get(2).and_then(|m| m.as_str().parse::<u32>().ok()),
                ) {
                    if !seasons.contains(&s) {
                        seasons.push(s);
                    }
                    if !episodes.contains(&e) {
                        episodes.push(e);
                    }
                }
            }
        }
        if episodes.is_empty() {
            for caps in EP_ONLY_RE.captures_iter(&without_ext) {
                if let Some(e1) = caps.get(1).and_then(|m| m.as_str().parse::<u32>().ok()) {
                    if !episodes.contains(&e1) {
                        episodes.push(e1);
                    }
                }
            }
        }

        let title = extract_title(&without_ext);
        let check_str = if let Some(ref t) = title {
            if t.len() > 4 {
                without_ext.replacen(t, "", 1)
            } else {
                without_ext.clone()
            }
        } else {
            without_ext.clone()
        };

        let resolution = match_first(&check_str, &PARSE_TABLES.resolutions);
        let quality = match_first(&check_str, &PARSE_TABLES.qualities);
        let encode = match_first(&check_str, &PARSE_TABLES.encodes);
        let audio_channels = match_all(&check_str, &PARSE_TABLES.audio_channels);
        let visual_tags = match_all(&check_str, &PARSE_TABLES.visual_tags);
        let audio_tags = match_all(&check_str, &PARSE_TABLES.audio_tags);
        let languages = match_all(&check_str, &PARSE_TABLES.languages);

        let release_group = GROUP_RE
            .captures(&cleaned)
            .and_then(|c| c.get(1))
            .map(|m| m.as_str().to_string())
            .filter(|g| !matches!(g.to_lowercase().as_str(), "dl" | "rip" | "x264" | "x265"));

        let network = NETWORK_RE
            .captures(&check_str)
            .and_then(|c| c.get(1))
            .map(|m| m.as_str().to_uppercase());

        let date = DATE_RE
            .captures(&without_ext)
            .and_then(|c| c.get(1))
            .map(|m| m.as_str().replace('.', "-"));

        let lower = without_ext.to_lowercase();
        let proper = lower.contains("proper");
        let repack = lower.contains("repack") || lower.contains("rerip");
        let remastered = lower.contains("remaster");
        let regraded = lower.contains("regrad");
        let uncensored = lower.contains("uncensored");
        let unrated = lower.contains("unrated");
        let upscaled = lower.contains("upscal");
        let subbed = lower.contains("subbed") || lower.contains("hardsub");
        let dubbed = lower.contains("dubbed") || languages.iter().any(|l| l == "Dubbed");

        let mut editions = Vec::new();
        for (needle, label) in [
            ("extended", "Extended"),
            ("director", "Director's Cut"),
            ("theatrical", "Theatrical"),
            ("criterion", "Criterion"),
            ("imax", "IMAX"),
            ("unrated", "Unrated"),
            ("remaster", "Remastered"),
        ] {
            if lower.contains(needle) {
                editions.push(label.to_string());
            }
        }

        let season_pack = !seasons.is_empty() && episodes.is_empty();

        ParsedFile {
            release_group,
            resolution,
            quality,
            encode,
            audio_channels,
            visual_tags,
            audio_tags,
            media_info_quality: None,
            media_info_source: None,
            languages,
            subtitles: Some(Vec::new()),
            audio_tracks: None,
            subtitle_tracks: None,
            dv_profile: None,
            subbed: Some(subbed),
            dubbed: Some(dubbed),
            title,
            year,
            country: None,
            episode_title: None,
            seasons: if seasons.is_empty() { None } else { Some(seasons) },
            volumes: None,
            folder_seasons: None,
            folder_episodes: None,
            date,
            episodes: if episodes.is_empty() { None } else { Some(episodes) },
            editions: if editions.is_empty() { None } else { Some(editions) },
            remastered: Some(remastered),
            regraded: Some(regraded),
            proper: Some(proper),
            repack: Some(repack),
            uncensored: Some(uncensored),
            unrated: Some(unrated),
            upscaled: Some(upscaled),
            network,
            site: None,
            container: extension.clone(),
            extension,
            season_pack: Some(season_pack),
            has_chapters: None,
        }
    }
}

fn extract_title(filename: &str) -> Option<String> {
    let mut best_end = filename.len();
    for re in [&*YEAR_RE, &*SE_RE, &*X_SE_RE, &*DATE_RE] {
        if let Some(m) = re.find(filename) {
            if m.start() > 0 && m.start() < best_end {
                best_end = m.start();
            }
        }
    }
    let slice = filename[..best_end]
        .trim_start_matches(|c: char| c == '[' || c == '(')
        .replace(['.', '_'], " ");
    let cleaned = slice.split_whitespace().collect::<Vec<_>>().join(" ");
    if cleaned.is_empty() {
        None
    } else {
        Some(cleaned)
    }
}

pub fn normalise_title(title: &str) -> String {
    title
        .to_lowercase()
        .replace('&', "and")
        .chars()
        .map(|c| if c.is_alphanumeric() || c.is_whitespace() { c } else { ' ' })
        .collect::<String>()
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
}

/// Dice-coefficient bigram similarity in `[0.0, 1.0]` used for title matching.
pub fn title_similarity(a: &str, b: &str) -> f64 {
    let na = normalise_title(a);
    let nb = normalise_title(b);
    if na.is_empty() || nb.is_empty() {
        return 0.0;
    }
    if na == nb {
        return 1.0;
    }
    let bigrams = |s: &str| -> HashSet<(char, char)> {
        let chars: Vec<char> = s.chars().collect();
        if chars.len() < 2 {
            return HashSet::new();
        }
        chars.windows(2).map(|w| (w[0], w[1])).collect()
    };
    let ba = bigrams(&na);
    let bb = bigrams(&nb);
    if ba.is_empty() || bb.is_empty() {
        return if na.contains(&nb) || nb.contains(&na) { 0.85 } else { 0.0 };
    }
    let overlap = ba.intersection(&bb).count() as f64;
    (2.0 * overlap) / ((ba.len() + bb.len()) as f64)
}
