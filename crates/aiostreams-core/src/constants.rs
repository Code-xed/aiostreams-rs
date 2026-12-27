use serde::Serialize;

pub const AIOSTREAMS_VERSION: &str = env!("CARGO_PKG_VERSION");
pub const API_VERSION: u32 = 1;
pub const INTERNAL_SECRET_HEADER: &str = "X-AIOStreams-Internal-Secret";
pub const BUILTIN_PROXY_PATH_PREFIX: &str = "/api/v1/proxy/";
pub const INTERNAL_PROXY_MARKER: &str = "from_proxy";
pub const PLAY_PATH_MARKER: &str = "via";

pub const DEFAULT_PRECACHE_SELECTOR: &str =
    "count(cached(streams)) == 0 ? uncached(streams) : []";
pub const DEFAULT_PRELOAD_SELECTOR: &str = "slice(streams, 0, 2)";

pub const RESOLUTIONS: &[&str] = &[
    "2160p", "1440p", "1080p", "720p", "576p", "480p", "360p", "240p", "144p", "Unknown",
];

pub const QUALITIES: &[&str] = &[
    "BluRay REMUX",
    "BluRay",
    "WEB-DL",
    "WEBRip",
    "HDRip",
    "HC HD-Rip",
    "DVD REMUX",
    "DVDRip",
    "HDTV",
    "CAM",
    "TS",
    "TC",
    "SCR",
    "Unknown",
];

pub const FAKE_VISUAL_TAGS: &[&str] = &["HDR+DV", "DV Only", "HDR Only"];

pub const VISUAL_TAGS: &[&str] = &[
    "HDR+DV",
    "DV Only",
    "HDR Only",
    "HDR10+",
    "HDR10",
    "DV",
    "HDR",
    "HLG",
    "10bit",
    "3D",
    "IMAX",
    "AI",
    "Upscaled",
    "SDR",
    "H-OU",
    "H-SBS",
    "Unknown",
];

pub const AUDIO_TAGS: &[&str] = &[
    "Atmos",
    "DD+",
    "DD",
    "DTS:X",
    "DTS-HD MA",
    "DTS-HD",
    "DTS-ES",
    "DTS",
    "TrueHD",
    "PCM",
    "OPUS",
    "FLAC",
    "AAC",
    "Unknown",
];

pub const AUDIO_CHANNELS: &[&str] = &["2.0", "5.1", "6.1", "7.1", "Unknown"];

pub const ENCODES: &[&str] = &[
    "AV1", "HEVC", "AVC", "VC-1", "XviD", "DivX", "MPEG-4", "Unknown",
];

pub const STREAM_TYPES: &[&str] = &[
    "p2p",
    "live",
    "stremio-usenet",
    "archive",
    "usenet",
    "debrid",
    "http",
    "external",
    "youtube",
    "error",
    "statistic",
    "info",
];

pub const RESOURCES: &[&str] = &[
    "stream",
    "subtitles",
    "catalog",
    "meta",
    "addon_catalog",
];

pub const SERVICES: &[&str] = &[
    "realdebrid",
    "debridlink",
    "premiumize",
    "alldebrid",
    "torbox",
    "easydebrid",
    "debrider",
    "putio",
    "pikpak",
    "offcloud",
    "seedr",
    "easynews",
    "nzbdav",
    "altmount",
    "nntp",
    "stremthru_newz",
    "aiostreams",
    "torrin",
    "qbittorrent",
];

pub const BUILTIN_SUPPORTED_SERVICES: &[&str] = &[
    "realdebrid",
    "debridlink",
    "premiumize",
    "alldebrid",
    "torbox",
    "easydebrid",
    "debrider",
    "pikpak",
    "offcloud",
    "nzbdav",
    "altmount",
    "nntp",
    "easynews",
    "stremthru_newz",
    "aiostreams",
    "torrin",
    "qbittorrent",
];

pub const PROXY_SERVICES: &[&str] = &["builtin", "stremthru", "mediaflow"];

pub const DEFAULT_SMART_DETECT_ATTRIBUTES: &[&str] = &[
    "size",
    "resolution",
    "quality",
    "visualTags",
    "audioTags",
    "audioChannels",
    "languages",
    "encode",
    "edition",
    "network",
    "remastered",
    "releaseGroup",
];

pub const DEFAULT_AUTO_PLAY_ATTRIBUTES: &[&str] = &["resolution", "quality", "releaseGroup"];

pub const DEFAULT_REPOST_SUFFIXES: &[&str] = &[
    "RP",
    "1",
    "NZBGeek",
    "[N-Z-B]",
    "Obfuscated",
    "Obfuscation",
    "Scrambled",
    "sample",
    "Pre",
    "postbot",
    "xpost",
    "Rakuv*",
    "WhiteRev",
    "BUYMORE",
    "AsRequested",
    "AlternativeToRequested",
    "GEROV",
    "Z0iDS3N",
    "Chamele0n",
    "4P",
    "4Planet",
    "AlteZachen",
    "RePACKPOST",
    "FTP",
    "xpo",
];

pub const FORMATTERS: &[&str] = &[
    "gdrive",
    "prism",
    "tamtaro",
    "lightgdrive",
    "minimalisticgdrive",
    "torrentio",
    "torbox",
    "custom",
];

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ServiceMetadata {
    pub id: &'static str,
    pub name: &'static str,
    pub short_name: &'static str,
    pub capabilities: &'static [&'static str],
    pub known_names: &'static [&'static str],
    pub sign_up_text: &'static str,
}

pub fn service_metadata(id: &str) -> Option<ServiceMetadata> {
    let canonical = match id {
        "stremio_nntp" => "nntp",
        other => other,
    };
    Some(match canonical {
        "realdebrid" => ServiceMetadata {
            id: "realdebrid",
            name: "Real-Debrid",
            short_name: "RD",
            capabilities: &["torrents"],
            known_names: &["RD", "Real Debrid", "RealDebrid", "Real-Debrid"],
            sign_up_text: "https://real-debrid.com/",
        },
        "alldebrid" => ServiceMetadata {
            id: "alldebrid",
            name: "AllDebrid",
            short_name: "AD",
            capabilities: &["torrents"],
            known_names: &["AD", "All Debrid", "AllDebrid", "All-Debrid"],
            sign_up_text: "https://alldebrid.com/",
        },
        "premiumize" => ServiceMetadata {
            id: "premiumize",
            name: "Premiumize",
            short_name: "PM",
            capabilities: &["torrents"],
            known_names: &["PM", "Premiumize"],
            sign_up_text: "https://www.premiumize.me/",
        },
        "debridlink" => ServiceMetadata {
            id: "debridlink",
            name: "Debrid-Link",
            short_name: "DL",
            capabilities: &["torrents"],
            known_names: &["DL", "Debrid Link", "DebridLink", "Debrid-Link"],
            sign_up_text: "https://debrid-link.com/",
        },
        "torbox" => ServiceMetadata {
            id: "torbox",
            name: "TorBox",
            short_name: "TB",
            capabilities: &["torrents", "usenet"],
            known_names: &["TB", "TorBox", "Torbox", "TRB"],
            sign_up_text: "https://torbox.app/",
        },
        "easydebrid" => ServiceMetadata {
            id: "easydebrid",
            name: "EasyDebrid",
            short_name: "ED",
            capabilities: &["torrents"],
            known_names: &["ED", "EasyDebrid"],
            sign_up_text: "https://paradise-cloud.com/",
        },
        "debrider" => ServiceMetadata {
            id: "debrider",
            name: "Debrider",
            short_name: "DR",
            capabilities: &["torrents"],
            known_names: &["DBD", "DR", "DER", "DB", "Debrider"],
            sign_up_text: "https://debrider.app/",
        },
        "putio" => ServiceMetadata {
            id: "putio",
            name: "Put.io",
            short_name: "PIO",
            capabilities: &["torrents"],
            known_names: &["PIO", "Put.io", "Putio"],
            sign_up_text: "https://put.io/",
        },
        "pikpak" => ServiceMetadata {
            id: "pikpak",
            name: "PikPak",
            short_name: "PKP",
            capabilities: &["torrents"],
            known_names: &["PP", "PikPak", "PKP"],
            sign_up_text: "https://mypikpak.com/",
        },
        "offcloud" => ServiceMetadata {
            id: "offcloud",
            name: "Offcloud",
            short_name: "OC",
            capabilities: &["torrents", "usenet"],
            known_names: &["OC", "Offcloud"],
            sign_up_text: "https://offcloud.com/",
        },
        "seedr" => ServiceMetadata {
            id: "seedr",
            name: "Seedr",
            short_name: "SDR",
            capabilities: &["torrents"],
            known_names: &["SR", "Seedr", "SDR"],
            sign_up_text: "https://www.seedr.cc/",
        },
        "easynews" => ServiceMetadata {
            id: "easynews",
            name: "Easynews",
            short_name: "EN",
            capabilities: &["usenet"],
            known_names: &["EN", "Easynews"],
            sign_up_text: "https://www.easynews.com/",
        },
        "nzbdav" => ServiceMetadata {
            id: "nzbdav",
            name: "NzbDAV",
            short_name: "ND",
            capabilities: &["usenet"],
            known_names: &["ND", "NzbDAV"],
            sign_up_text: "https://github.com/nzbdav-dev/nzbdav",
        },
        "altmount" => ServiceMetadata {
            id: "altmount",
            name: "Altmount",
            short_name: "AM",
            capabilities: &["usenet"],
            known_names: &["AM", "Altmount"],
            sign_up_text: "https://github.com/javi11/altmount",
        },
        "nntp" => ServiceMetadata {
            id: "nntp",
            name: "NNTP",
            short_name: "UN",
            capabilities: &["usenet"],
            known_names: &["UN", "NNTP", "SN", "Stremio NNTP", "StremioNntp", "Stremio-NNTP"],
            sign_up_text: "Client-side NNTP Usenet streaming",
        },
        "stremthru_newz" => ServiceMetadata {
            id: "stremthru_newz",
            name: "StremThru Newz",
            short_name: "ST",
            capabilities: &["usenet"],
            known_names: &["ST", "StremThru Newz", "StremThruNewz"],
            sign_up_text: "https://github.com/MunifTanjim/stremthru",
        },
        "aiostreams" => ServiceMetadata {
            id: "aiostreams",
            name: "AIOStreams",
            short_name: "AIO",
            capabilities: &["usenet"],
            known_names: &["AIO", "AIOStreams"],
            sign_up_text: "Server-side Usenet streaming",
        },
        "torrin" => ServiceMetadata {
            id: "torrin",
            name: "Torrin",
            short_name: "TR",
            capabilities: &["torrents"],
            known_names: &["TR", "TI", "TRN", "Torrin"],
            sign_up_text: "https://torrin.app/",
        },
        "qbittorrent" => ServiceMetadata {
            id: "qbittorrent",
            name: "qBittorrent",
            short_name: "QB",
            capabilities: &["torrents"],
            known_names: &["QB", "qBittorrent"],
            sign_up_text: "Self-hosted qBittorrent integration",
        },
        _ => return None,
    })
}

pub fn service_short_name(id: &str) -> &str {
    service_metadata(id).map(|m| m.short_name).unwrap_or(id)
}

pub fn service_display_name(id: &str) -> &str {
    service_metadata(id).map(|m| m.name).unwrap_or(id)
}

/// Maps language name to (ISO-639-1 code, flag emoji).
pub fn language_info(lang: &str) -> Option<(&'static str, &'static str)> {
    match lang {
        "Multi" => Some(("multi", "🌐")),
        "Dual Audio" => Some(("dual", "🔊")),
        "Dubbed" => Some(("dub", "🎙️")),
        "Original" => Some(("orig", "🎬")),
        "English" => Some(("en", "🇬🇧")),
        "Japanese" => Some(("ja", "🇯🇵")),
        "Chinese" => Some(("zh", "🇨🇳")),
        "Russian" => Some(("ru", "🇷🇺")),
        "Arabic" => Some(("ar", "🇸🇦")),
        "Portuguese" => Some(("pt", "🇵🇹")),
        "Portuguese (Brazil)" => Some(("pt-BR", "🇧🇷")),
        "Spanish" => Some(("es", "🇪🇸")),
        "Latino" => Some(("es-419", "🇲🇽")),
        "French" => Some(("fr", "🇫🇷")),
        "German" => Some(("de", "🇩🇪")),
        "Italian" => Some(("it", "🇮🇹")),
        "Korean" => Some(("ko", "🇰🇷")),
        "Hindi" => Some(("hi", "🇮🇳")),
        "Bengali" => Some(("bn", "🇧🇩")),
        "Punjabi" => Some(("pa", "🇮🇳")),
        "Marathi" => Some(("mr", "🇮🇳")),
        "Gujarati" => Some(("gu", "🇮🇳")),
        "Tamil" => Some(("ta", "🇮🇳")),
        "Telugu" => Some(("te", "🇮🇳")),
        "Kannada" => Some(("kn", "🇮🇳")),
        "Malayalam" => Some(("ml", "🇮🇳")),
        "Thai" => Some(("th", "🇹🇭")),
        "Vietnamese" => Some(("vi", "🇻🇳")),
        "Indonesian" => Some(("id", "🇮🇩")),
        "Turkish" => Some(("tr", "🇹🇷")),
        "Hebrew" => Some(("he", "🇮🇱")),
        "Persian" => Some(("fa", "🇮🇷")),
        "Ukrainian" => Some(("uk", "🇺🇦")),
        "Greek" => Some(("el", "🇬🇷")),
        "Lithuanian" => Some(("lt", "🇱🇹")),
        "Latvian" => Some(("lv", "🇱🇻")),
        "Estonian" => Some(("et", "🇪🇪")),
        "Polish" => Some(("pl", "🇵🇱")),
        "Czech" => Some(("cs", "🇨🇿")),
        "Slovak" => Some(("sk", "🇸🇰")),
        "Hungarian" => Some(("hu", "🇭🇺")),
        "Romanian" => Some(("ro", "🇷🇴")),
        "Bulgarian" => Some(("bg", "🇧🇬")),
        "Serbian" => Some(("sr", "🇷🇸")),
        "Croatian" => Some(("hr", "🇭🇷")),
        "Slovenian" => Some(("sl", "🇸🇮")),
        "Dutch" => Some(("nl", "🇳🇱")),
        "Danish" => Some(("da", "🇩🇰")),
        "Finnish" => Some(("fi", "🇫🇮")),
        "Swedish" => Some(("sv", "🇸🇪")),
        "Norwegian" => Some(("no", "🇳🇴")),
        "Malay" => Some(("ms", "🇲🇾")),
        _ => None,
    }
}

pub fn language_to_emoji(lang: &str) -> String {
    language_info(lang)
        .map(|(_, emoji)| emoji.to_string())
        .unwrap_or_else(|| "🏳️".to_string())
}

pub fn language_to_code(lang: &str) -> String {
    language_info(lang)
        .map(|(code, _)| code.to_string())
        .unwrap_or_else(|| lang.to_lowercase())
}

pub fn code_to_language(code: &str) -> Option<&'static str> {
    match code.to_lowercase().as_str() {
        "en" | "eng" | "english" => Some("English"),
        "ja" | "jpn" | "jap" | "japanese" => Some("Japanese"),
        "zh" | "chi" | "zho" | "chinese" => Some("Chinese"),
        "ru" | "rus" | "russian" => Some("Russian"),
        "ar" | "ara" | "arabic" => Some("Arabic"),
        "pt" | "por" | "portuguese" => Some("Portuguese"),
        "pt-br" | "ptbr" | "pob" => Some("Portuguese (Brazil)"),
        "es" | "spa" | "esp" | "spanish" => Some("Spanish"),
        "es-419" | "lat" | "latino" => Some("Latino"),
        "fr" | "fra" | "fre" | "french" => Some("French"),
        "de" | "deu" | "ger" | "german" => Some("German"),
        "it" | "ita" | "italian" => Some("Italian"),
        "ko" | "kor" | "korean" => Some("Korean"),
        "hi" | "hin" | "hindi" => Some("Hindi"),
        "bn" | "ben" | "bengali" => Some("Bengali"),
        "pa" | "pan" | "punjabi" => Some("Punjabi"),
        "mr" | "mar" | "marathi" => Some("Marathi"),
        "gu" | "guj" | "gujarati" => Some("Gujarati"),
        "ta" | "tam" | "tamil" => Some("Tamil"),
        "te" | "tel" | "telugu" => Some("Telugu"),
        "kn" | "kan" | "kannada" => Some("Kannada"),
        "ml" | "mal" | "malayalam" => Some("Malayalam"),
        "th" | "tha" | "thai" => Some("Thai"),
        "vi" | "vie" | "vietnamese" => Some("Vietnamese"),
        "id" | "ind" | "indonesian" => Some("Indonesian"),
        "tr" | "tur" | "turkish" => Some("Turkish"),
        "he" | "heb" | "hebrew" => Some("Hebrew"),
        "fa" | "per" | "fas" | "persian" => Some("Persian"),
        "uk" | "ukr" | "ukrainian" => Some("Ukrainian"),
        "el" | "ell" | "gre" | "greek" => Some("Greek"),
        "lt" | "lit" | "lithuanian" => Some("Lithuanian"),
        "lv" | "lav" | "latvian" => Some("Latvian"),
        "et" | "est" | "estonian" => Some("Estonian"),
        "pl" | "pol" | "polish" => Some("Polish"),
        "cs" | "cze" | "ces" | "czech" => Some("Czech"),
        "sk" | "slo" | "slk" | "slovak" => Some("Slovak"),
        "hu" | "hun" | "hungarian" => Some("Hungarian"),
        "ro" | "rum" | "ron" | "romanian" => Some("Romanian"),
        "bg" | "bul" | "bulgarian" => Some("Bulgarian"),
        "sr" | "srp" | "serbian" => Some("Serbian"),
        "hr" | "hrv" | "croatian" => Some("Croatian"),
        "sl" | "slv" | "slovenian" => Some("Slovenian"),
        "nl" | "dut" | "nld" | "dutch" => Some("Dutch"),
        "da" | "dan" | "danish" => Some("Danish"),
        "fi" | "fin" | "finnish" => Some("Finnish"),
        "sv" | "swe" | "swedish" => Some("Swedish"),
        "no" | "nor" | "norwegian" => Some("Norwegian"),
        "ms" | "msa" | "may" | "malay" => Some("Malay"),
        "multi" => Some("Multi"),
        "dual" | "dual audio" => Some("Dual Audio"),
        "dub" | "dubbed" => Some("Dubbed"),
        _ => None,
    }
}

pub fn flag_to_language(flag: &str) -> Option<&'static str> {
    match flag {
        "🇺🇸" | "🇬🇧" => Some("English"),
        "🇯🇵" => Some("Japanese"),
        "🇨🇳" | "🇹🇼" | "🇭🇰" => Some("Chinese"),
        "🇷🇺" => Some("Russian"),
        "🇸🇦" | "🇦🇪" => Some("Arabic"),
        "🇵🇹" => Some("Portuguese"),
        "🇧🇷" => Some("Portuguese (Brazil)"),
        "🇪🇸" => Some("Spanish"),
        "🇲🇽" | "🇦🇷" | "🇨🇴" => Some("Latino"),
        "🇫🇷" => Some("French"),
        "🇩🇪" | "🇦🇹" | "🇨🇭" => Some("German"),
        "🇮🇹" => Some("Italian"),
        "🇰🇷" => Some("Korean"),
        "🇮🇳" => Some("Hindi"),
        "🇧🇩" => Some("Bengali"),
        "🇹🇭" => Some("Thai"),
        "🇻🇳" => Some("Vietnamese"),
        "🇮🇩" => Some("Indonesian"),
        "🇹🇷" => Some("Turkish"),
        "🇮🇱" => Some("Hebrew"),
        "🇮🇷" => Some("Persian"),
        "🇺🇦" => Some("Ukrainian"),
        "🇬🇷" => Some("Greek"),
        "🇵🇱" => Some("Polish"),
        "🇨🇿" => Some("Czech"),
        "🇸🇰" => Some("Slovak"),
        "🇭🇺" => Some("Hungarian"),
        "🇷🇴" => Some("Romanian"),
        "🇧🇬" => Some("Bulgarian"),
        "🇷🇸" => Some("Serbian"),
        "🇭🇷" => Some("Croatian"),
        "🇸🇮" => Some("Slovenian"),
        "🇳🇱" | "🇧🇪" => Some("Dutch"),
        "🇩🇰" => Some("Danish"),
        "🇫🇮" => Some("Finnish"),
        "🇸🇪" => Some("Swedish"),
        "🇳🇴" => Some("Norwegian"),
        "🇲🇾" => Some("Malay"),
        "🌐" => Some("Multi"),
        _ => None,
    }
}

pub struct BuiltinFormatterDef {
    pub name: &'static str,
    pub description: &'static str,
}

pub fn builtin_formatter_definition(id: &str) -> Option<BuiltinFormatterDef> {
    Some(match id {
        "torrentio" => BuiltinFormatterDef {
            name: "{stream.proxied[\"🕵️‍♂️ \"||\"\"]}{stream.private[\"🔑 \"||\"\"]}{stream.type::=p2p[\"[P2P] \"||\"\"]}{service.id::exists[\"[{service.shortName}\"||\"\"]}{service.cached[\"+] \"||\" download] \"]}{addon.name} {stream.resolution::exists[\"{stream.resolution}\"||\"Unknown\"]}\n{?{stream.visualTags::join(' | ')}?}",
            description: "{?ℹ️{stream.message}?}\n{?{stream.folderName}?}\n{?{stream.filename}?}\n{stream.size::>0[\"💾{stream.size::bytes2} \"||\"\"]}{stream.folderSize::>0[\"/ 💾{stream.folderSize::bytes2}\"||\"\"]}{stream.seeders::>=0[\"👤{stream.seeders} \"||\"\"]}{?📅{stream.age} ?}{?⚙️{stream.indexer}?}\n{?{stream.languageEmojis::join(' / ')}?}{stream.subtitles::exists::and::stream.languageEmojis::exists[\" \"||\"\"]}{stream.subtitles::exists[\"Subs / {stream.subtitleEmojis::join(' / ')}\"||\"\"]}",
        },
        "torbox" => BuiltinFormatterDef {
            name: "{stream.proxied[\"🕵️‍♂️ \"||\"\"]}{stream.private[\"🔑 \"||\"\"]}{stream.type::=p2p[\"[P2P] \"||\"\"]}{addon.name}{stream.library[\" (Your Media) \"||\"\"]}{service.cached[\" (Instant \"||\" (\"]}{service.id::exists[\"{service.shortName})\"||\"\"]}{? ({stream.resolution})?}",
            description: "Quality: {stream.quality::exists[\"{stream.quality}\"||\"Unknown\"]}\nName: {stream.filename::exists[\"{stream.filename}\"||\"Unknown\"]}\nSize: {stream.size::>0[\"{stream.size::bytes} \"||\"\"]}{stream.folderSize::>0[\"/ {stream.folderSize::bytes} \"||\"\"]}{?| Source: {stream.indexer} ?}{stream.duration::>0[\"| Duration: {stream.duration::time} \"||\"\"]}\nLanguages: {?{stream.languages::join(', ')}?}{stream.subtitles::exists::and::stream.languages::exists[\" | \"||\"\"]}{?Subtitles: {stream.subtitles::join(', ')}?}\n{?Message: {stream.message}?}",
        },
        "gdrive" => BuiltinFormatterDef {
            name: "{stream.proxied[\"🕵️ \"||\"\"]}{stream.private[\"🔑 \"||\"\"]}{stream.type::=p2p[\"[P2P] \"||\"\"]}{?[{service.shortName}?}{service.cached[\"⚡] \"||\"⏳] \"]}{addon.name}{stream.library[\" (Your Media)\"||\"\"]} {?{stream.resolution}?}{stream.seadexBest[\" (Best)\"||\"\"]}{stream.seadex::and::stream.seadexBest::isfalse[\" (SeaDex Alt.)\"||\"\"]}{stream.rseMatched::exists::and::stream.seadex::isfalse[\" ({stream.rseMatched::first})\"||\"\"]}{stream.regexMatched::exists::and::stream.rseMatched::exists::isfalse::and::stream.seadex::isfalse[\" ({stream.regexMatched})\"||\"\"]}",
            description: "{?🎥 {stream.quality} ?}{?🎞️ {stream.encode} ?}{?🏷️ {stream.releaseGroup} ?}{?📡 {stream.network} ?}{stream.editions::exists[\"🏆 {stream.editions::join(' | ')} \"||\"\"]}\n{?📺 {stream.visualTags::join(' | ')} ?}{?🎧 {stream.audioTags::join(' | ')} ?}{?🔊 {stream.audioChannels::join(' | ')}?}\n{stream.size::>0[\"📦 {stream.size::sbytes} \"||\"\"]}{stream.folderSize::>0[\"/ {stream.folderSize::sbytes} \"||\"\"]}{stream.bitrate::>0[\"({stream.bitrate::sbitrate})\"||\"\"]}{stream.duration::>0[\"⏱️ {stream.duration::time} \"||\"\"]}{stream.seeders::>0[\"👥 {stream.seeders} \"||\"\"]}{?📅 {stream.age} ?}{?🔍 {stream.indexer}?}\n{?🌎 {stream.languages::join(' | ')}?}{?📝 {stream.subtitles::join(' | ')}?}\n{stream.filename::exists[\"📁\"||\"\"]} {?{stream.folderName}/?}{?{stream.filename}?}\n{?ℹ️ {stream.message}?}",
        },
        "lightgdrive" => BuiltinFormatterDef {
            name: "{stream.proxied[\"🕵️ \"||\"\"]}{stream.private[\"🔑 \"||\"\"]}{stream.type::=p2p[\"[P2P] \"||\"\"]}{?[{service.shortName}?}{stream.library[\"☁️\"||\"\"]}{service.cached[\"⚡] \"||\"⏳] \"]}{addon.name}{? {stream.resolution}?}{stream.seadexBest[\" (Best)\"||\"\"]}{stream.seadex::and::stream.seadexBest::isfalse[\" (SeaDex Alt.)\"||\"\"]}{stream.rseMatched::exists::and::stream.seadex::isfalse[\" ({stream.rseMatched::first})\"||\"\"]}{stream.regexMatched::exists::and::stream.rseMatched::exists::isfalse::and::stream.seadex::isfalse[\" ({stream.regexMatched})\"||\"\"]}",
            description: "{?📁 {stream.title::title}?}{? ({stream.year})?}{? {stream.seasonEpisode::join(' • ')}?}\n{?🎥 {stream.quality} ?}{?🎞️ {stream.encode} ?}{?🏷️ {stream.releaseGroup}?}{?📡 {stream.network} ?}{stream.editions::exists[\" 🏆 {stream.editions::join(' • ')}\"||\"\"]}\n{?📺 {stream.visualTags::join(' • ')} ?}{?🎧 {stream.audioTags::join(' • ')} ?}{?🔊 {stream.audioChannels::join(' • ')}?}\n{stream.size::>0[\"📦 {stream.size::sbytes} \"||\"\"]}{stream.folderSize::>0[\"/ {stream.folderSize::sbytes} \"||\"\"]}{stream.duration::>0[\"⏱️ {stream.duration::time} \"||\"\"]}{?📅 {stream.age} ?}{?🔍 {stream.indexer}?}\n{?🌐 {stream.languageEmojis::join(' / ')}?}{stream.subtitles::exists[\"📝 {stream.subtitleEmojis::join(' / ')}\"||\"\"]}\n{?ℹ️ {stream.message}?}",
        },
        "minimalisticgdrive" => BuiltinFormatterDef {
            name: "{stream.resolution::exists[\"{stream.resolution::replace('2160p','✨ 4K')::replace('1440p','📀 2K')::replace('1080p','🧿1080p')::replace('720p','💿720p')}\"||\"N/A\"]}{service.cached[\" 🎫 \"||\" 🎟️ \"]}\n{?{stream.quality::upper}?}",
            description: "{?🔆 {stream.visualTags::join(' • ')}  ?}{?🔊 {stream.audioTags::join(' • ')}?}\n{stream.size::>0[\"📦 {stream.size::sbytes} \"||\"\"]}\n{?🌎 {stream.languages::join(' • ')}?}{?📝 {stream.subtitles::join(' • ')}?}",
        },
        "prism" => BuiltinFormatterDef {
            name: "{stream.resolution::exists[\"{stream.resolution::replace('2160p', '🔥4K UHD')::replace('1440p','✨ QHD')::replace('1080p','🚀 FHD')::replace('720p','💿 HD')::replace('576p','💩 Low Quality')::replace('480p','💩 Low Quality')::replace('360p','💩 Low Quality')::replace('240p','💩 Low Quality')::replace('144p','💩 Low Quality')}\"||\"💩 Unknown\"]}",
            description: "{?🎬 {stream.title::title} ?}{?({stream.year}) ?}{?🍂 {stream.formattedSeasons} ?}{?🎞️ {stream.formattedEpisodes}?}{stream.seadexBest[\"🎚️ Best \"||\"\"]}{stream.seadex::and::stream.seadexBest::isfalse[\"🎚️ Alternative\"||\"\"]}{stream.rseMatched::exists::and::stream.seadex::isfalse[\" 🎚️ {stream.rseMatched::first}\"||\"\"]}{stream.regexMatched::exists::and::stream.rseMatched::exists::isfalse::and::stream.seadex::isfalse[\"🎚️ {stream.regexMatched} \"||\"\"]}\n{?🎥 {stream.quality} ?}{?📺 {stream.visualTags::join(' | ')} ?}{?🎞️ {stream.encode} ?}{stream.duration::>0[\"⏱️ {stream.duration::time} \"||\"\"]}{stream.editions::exists[\"🏆 {stream.editions::join(' | ')} \"||\"\"]}\n{?🎧 {stream.audioTags::join(' | ')} ?}{?🔊 {stream.audioChannels::join(' | ')} ?}{stream.languages::exists[\"🗣️ {stream.languageEmojis::join(' / ')}\"||\"\"]}{stream.subtitles::exists[\"📝 {stream.subtitleEmojis::join(' / ')}\"||\"\"]}\n{stream.size::>0[\"📦 {stream.size::sbytes} \"||\"\"]}{stream.folderSize::>0[\"/ {stream.folderSize::sbytes} \"||\"\"]}{stream.bitrate::>0[\"📊 {stream.bitrate::sbitrate} \"||\"\"]}{service.cached::isfalse::or::stream.type::=p2p::and::stream.seeders::>0[\"🌱 {stream.seeders} \"||\"\"]}{stream.type::=usenet::and::stream.age::exists[\"📅 {stream.age} \"||\"\"]}\n{?🏷️ {stream.releaseGroup} ?}{?📡 {stream.indexer} ?}{?🎭 {stream.network}?}\n{service.cached[\"⚡Ready \"||\"❌ Not Ready \"]}{service.id::exists[\"({service.shortName}) \"||\"\"]}{stream.library[\"📌 Library \"||\"\"]}{stream.type::=usenet[\"📰 Usenet \"||\"\"]}{stream.type::=p2p[\"⚠️ P2P \"||\"\"]}{stream.type::=http[\"💻 Web Link \"||\"\"]}{stream.type::=youtube[\"▶️ Youtube \"||\"\"]}{stream.type::=live[\"📺 Live \"||\"\"]}🔍{addon.name}\n{?ℹ️ {stream.message}?}",
        },
        "tamtaro" => BuiltinFormatterDef {
            name: "{stream.resolution::exists[\"{stream.resolution::replace('2160p','4K')::replace('1440p','2K')::replace('p','P')}\"||\"Unknown\"]} {service.cached[\"⚡\"||\"⏳\"]} {?〈{stream.quality::title}〉?}",
            description: "{?{stream.title::title}?}{? ({stream.year})?}{? {stream.seasonEpisode::join('·')}?}\n{?▣ {stream.encode} ?}{?✦ {stream.visualTags::join(' · ')} ?}{?♬ {stream.audioTags::join(' · ')} ?}{?♯ {stream.audioChannels::join(' · ')}?}\n{stream.size::>0[\"{stream.size::sbytes}\"||\"\"]}{? · {stream.bitrate::sbitrate}?}{? · ⇄ {stream.seeders}❦?}{? · {stream.age}?}\n{stream.proxied[\"⛊ \"||\"⛉ \"]}{?[{service.shortName}] ?}{addon.name}{? · {stream.releaseGroup}?}{? · {stream.indexer}?}\n{?{stream.smallLanguageCodes::join(' · ')}?}{? » {stream.rseMatched::join(' ')}?}",
        },
        _ => return None,
    })
}
