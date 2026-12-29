use axum::body::Body;
use axum::extract::State;
use axum::http::{header, HeaderMap, Method, StatusCode, Uri};
use axum::response::{IntoResponse, Response};
use axum::routing::any;
use axum::Router;
use base64::{engine::general_purpose::STANDARD as B64, Engine as _};
use chrono::{DateTime, Utc};
use urlencoding::encode;

use aiostreams_core::auth::{check_auth_token, AuthTokenCheck, Permission};

use crate::state::AppState;

pub fn webdav_enabled() -> bool {
    match std::env::var("SHARES_WEBDAV_ENABLED") {
        Ok(v) => !matches!(
            v.trim().trim_matches('"').to_ascii_lowercase().as_str(),
            "false" | "0" | "no"
        ),
        Err(_) => true,
    }
}

pub fn router() -> Router<AppState> {
    Router::new()
        .route("/webdav", any(webdav_handler))
        .route("/webdav/", any(webdav_handler))
        .route("/webdav/{*rest}", any(webdav_handler))
}

fn unauthorized() -> Response {
    (
        StatusCode::UNAUTHORIZED,
        [(header::WWW_AUTHENTICATE, "Basic realm=\"AIOStreams WebDAV\"")],
        "Unauthorized",
    )
        .into_response()
}

fn check_basic_webdav(headers: &HeaderMap) -> bool {
    let Some(raw) = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
    else {
        return false;
    };
    let Some(b64) = raw.strip_prefix("Basic ").or_else(|| raw.strip_prefix("basic ")) else {
        return false;
    };
    let Ok(bytes) = B64.decode(b64.trim()) else {
        return false;
    };
    let Ok(creds) = String::from_utf8(bytes) else {
        return false;
    };
    matches!(
        check_auth_token(Some(&creds), Some(Permission::Webdav)),
        AuthTokenCheck::Ok { .. }
    )
}

#[derive(Debug, Clone)]
struct DavNode {
    href: String,
    is_dir: bool,
    size: u64,
    content_type: String,
    modified_ms: i64,
    media_url: Option<String>,
}

fn xml_escape(s: &str) -> String {
    s.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
}

fn encode_href(segments: &[String], is_dir: bool) -> String {
    let mut out = String::from("/webdav");
    for seg in segments {
        out.push('/');
        out.push_str(&encode(seg));
    }
    if is_dir && !out.ends_with('/') {
        out.push('/');
    }
    out
}

fn mime_for_name(name: &str) -> &'static str {
    let lower = name.to_ascii_lowercase();
    if lower.ends_with(".mkv") {
        "video/x-matroska"
    } else if lower.ends_with(".mp4") || lower.ends_with(".m4v") {
        "video/mp4"
    } else if lower.ends_with(".avi") {
        "video/x-msvideo"
    } else if lower.ends_with(".webm") {
        "video/webm"
    } else if lower.ends_with(".srt") {
        "application/x-subrip"
    } else if lower.ends_with(".strm") {
        "text/plain; charset=utf-8"
    } else {
        "application/octet-stream"
    }
}

fn format_http_date(ms: i64) -> String {
    DateTime::<Utc>::from_timestamp_millis(ms)
        .unwrap_or(DateTime::UNIX_EPOCH)
        .format("%a, %d %b %Y %H:%M:%S GMT")
        .to_string()
}

fn dav_multistatus(nodes: &[DavNode]) -> String {
    let mut xml = String::from(
        "<?xml version=\"1.0\" encoding=\"utf-8\"?>\n<D:multistatus xmlns:D=\"DAV:\">\n",
    );
    for n in nodes {
        xml.push_str("  <D:response>\n");
        xml.push_str(&format!("    <D:href>{}</D:href>\n", xml_escape(&n.href)));
        xml.push_str("    <D:propstat>\n      <D:prop>\n");
        if n.is_dir {
            xml.push_str("        <D:resourcetype><D:collection/></D:resourcetype>\n");
        } else {
            xml.push_str("        <D:resourcetype/>\n");
            xml.push_str(&format!("        <D:getcontentlength>{}</D:getcontentlength>\n", n.size));
            xml.push_str(&format!(
                "        <D:getcontenttype>{}</D:getcontenttype>\n",
                xml_escape(&n.content_type)
            ));
        }
        xml.push_str(&format!(
            "        <D:getlastmodified>{}</D:getlastmodified>\n",
            format_http_date(n.modified_ms)
        ));
        xml.push_str("      </D:prop>\n      <D:status>HTTP/1.1 200 OK</D:status>\n    </D:propstat>\n");
        xml.push_str("  </D:response>\n");
    }
    xml.push_str("</D:multistatus>");
    xml
}

async fn list_children(
    state: &AppState,
    segments: &[String],
) -> Result<Option<(DavNode, Vec<DavNode>)>, aiostreams_core::ApiError> {
    let epoch = 1_704_067_200_000_i64;
    if segments.is_empty() {
        let root = DavNode {
            href: encode_href(&[], true),
            is_dir: true,
            size: 0,
            content_type: "httpd/unix-directory".to_string(),
            modified_ms: epoch,
            media_url: None,
        };
        let children = vec![
            DavNode {
                href: encode_href(&["usenet".to_string()], true),
                is_dir: true,
                size: 0,
                content_type: "httpd/unix-directory".to_string(),
                modified_ms: epoch,
                media_url: None,
            },
            DavNode {
                href: encode_href(&["torrents".to_string()], true),
                is_dir: true,
                size: 0,
                content_type: "httpd/unix-directory".to_string(),
                modified_ms: epoch,
                media_url: None,
            },
        ];
        return Ok(Some((root, children)));
    }

    let kind = match segments[0].as_str() {
        "usenet" => "usenet",
        "torrents" => "torrent",
        _ => return Ok(None),
    };

    let jobs = state.db.engine_library_share_jobs(kind).await?;
    if segments.len() == 1 {
        let me = DavNode {
            href: encode_href(segments, true),
            is_dir: true,
            size: 0,
            content_type: "httpd/unix-directory".to_string(),
            modified_ms: epoch,
            media_url: None,
        };
        let children = ["by-id", "content", "completed"]
            .into_iter()
            .map(|sub| DavNode {
                href: encode_href(&[segments[0].clone(), sub.to_string()], true),
                is_dir: true,
                size: 0,
                content_type: "httpd/unix-directory".to_string(),
                modified_ms: epoch,
                media_url: None,
            })
            .collect();
        return Ok(Some((me, children)));
    }

    let view = segments[1].as_str();
    if !matches!(view, "by-id" | "content" | "completed") {
        return Ok(None);
    }

    if segments.len() == 2 {
        let me = DavNode {
            href: encode_href(segments, true),
            is_dir: true,
            size: 0,
            content_type: "httpd/unix-directory".to_string(),
            modified_ms: epoch,
            media_url: None,
        };
        let mut children = Vec::new();
        let mut seen_cats = std::collections::HashSet::new();
        for (id, name, cat, client_added, hidden, added_at) in &jobs {
            if view == "by-id" {
                children.push(DavNode {
                    href: encode_href(&[segments[0].clone(), view.to_string(), id.clone()], true),
                    is_dir: true,
                    size: 0,
                    content_type: "httpd/unix-directory".to_string(),
                    modified_ms: *added_at,
                    media_url: None,
                });
                continue;
            }
            if *hidden || (view == "completed" && !*client_added) {
                continue;
            }
            if let Some(c) = cat.as_deref().filter(|s| !s.is_empty()) {
                if seen_cats.insert(c.to_string()) {
                    children.push(DavNode {
                        href: encode_href(
                            &[segments[0].clone(), view.to_string(), c.to_string()],
                            true,
                        ),
                        is_dir: true,
                        size: 0,
                        content_type: "httpd/unix-directory".to_string(),
                        modified_ms: epoch,
                        media_url: None,
                    });
                }
            } else {
                children.push(DavNode {
                    href: encode_href(
                        &[segments[0].clone(), view.to_string(), name.clone()],
                        true,
                    ),
                    is_dir: true,
                    size: 0,
                    content_type: "httpd/unix-directory".to_string(),
                    modified_ms: *added_at,
                    media_url: None,
                });
            }
        }
        return Ok(Some((me, children)));
    }

    // Match job either via by-id/<id> or content/completed/<cat?>/<name>
    if view == "by-id" {
        let id = &segments[2];
        let Some((_name, _cat, _st, _sz, _kept, _hidden, added_at)) =
            state.db.engine_library_get_item(kind, id).await?
        else {
            return Ok(None);
        };
        let files = state.db.engine_library_get_files(kind, id).await?;
        if segments.len() == 3 {
            let me = DavNode {
                href: encode_href(segments, true),
                is_dir: true,
                size: 0,
                content_type: "httpd/unix-directory".to_string(),
                modified_ms: added_at,
                media_url: None,
            };
            let children = files
                .iter()
                .map(|(idx, _, _, _, _, _)| DavNode {
                    href: encode_href(
                        &[
                            segments[0].clone(),
                            view.to_string(),
                            id.clone(),
                            idx.to_string(),
                        ],
                        true,
                    ),
                    is_dir: true,
                    size: 0,
                    content_type: "httpd/unix-directory".to_string(),
                    modified_ms: added_at,
                    media_url: None,
                })
                .collect();
            return Ok(Some((me, children)));
        }
        if segments.len() == 4 {
            let Ok(target_idx) = segments[3].parse::<i64>() else {
                return Ok(None);
            };
            let Some((_, _, fname, fsz, murl, _)) =
                files.into_iter().find(|(idx, _, _, _, _, _)| *idx == target_idx)
            else {
                return Ok(None);
            };
            let me = DavNode {
                href: encode_href(segments, true),
                is_dir: true,
                size: 0,
                content_type: "httpd/unix-directory".to_string(),
                modified_ms: added_at,
                media_url: None,
            };
            let child = DavNode {
                href: encode_href(
                    &[
                        segments[0].clone(),
                        view.to_string(),
                        id.clone(),
                        target_idx.to_string(),
                        fname.clone(),
                    ],
                    false,
                ),
                is_dir: false,
                size: fsz,
                content_type: mime_for_name(&fname).to_string(),
                modified_ms: added_at,
                media_url: murl,
            };
            return Ok(Some((me, vec![child])));
        }
        if segments.len() == 5 {
            let Ok(target_idx) = segments[3].parse::<i64>() else {
                return Ok(None);
            };
            let Some((_, _, fname, fsz, murl, _)) = files
                .into_iter()
                .find(|(idx, _, nm, _, _, _)| *idx == target_idx && nm == &segments[4])
            else {
                return Ok(None);
            };
            let me = DavNode {
                href: encode_href(segments, false),
                is_dir: false,
                size: fsz,
                content_type: mime_for_name(&fname).to_string(),
                modified_ms: added_at,
                media_url: murl,
            };
            return Ok(Some((me, Vec::new())));
        }
        return Ok(None);
    }

    // content / completed views
    let seg3 = &segments[2];
    let cat_jobs: Vec<_> = jobs
        .iter()
        .filter(|(_, _, cat, client_added, hidden, _)| {
            !hidden
                && (view != "completed" || *client_added)
                && cat.as_deref() == Some(seg3.as_str())
        })
        .collect();

    if segments.len() == 3 && !cat_jobs.is_empty() {
        let me = DavNode {
            href: encode_href(segments, true),
            is_dir: true,
            size: 0,
            content_type: "httpd/unix-directory".to_string(),
            modified_ms: epoch,
            media_url: None,
        };
        let children = cat_jobs
            .into_iter()
            .map(|(_, name, _, _, _, added_at)| DavNode {
                href: encode_href(
                    &[
                        segments[0].clone(),
                        view.to_string(),
                        seg3.clone(),
                        name.clone(),
                    ],
                    true,
                ),
                is_dir: true,
                size: 0,
                content_type: "httpd/unix-directory".to_string(),
                modified_ms: *added_at,
                media_url: None,
            })
            .collect();
        return Ok(Some((me, children)));
    }

    let (job_tuple, file_seg) = if !cat_jobs.is_empty() && segments.len() >= 4 {
        let jname = &segments[3];
        let matched = cat_jobs.into_iter().find(|(_, name, _, _, _, _)| name == jname);
        (matched, segments.get(4).cloned())
    } else {
        let matched = jobs.iter().find(|(_, name, cat, client_added, hidden, _)| {
            !hidden
                && (view != "completed" || *client_added)
                && cat.as_deref().unwrap_or("").is_empty()
                && name == seg3
        });
        (matched, segments.get(3).cloned())
    };

    let Some((jid, _jname, _cat, _client, _hidden, added_at)) = job_tuple else {
        return Ok(None);
    };
    let files = state.db.engine_library_get_files(kind, jid).await?;
    if let Some(fname_target) = file_seg {
        let Some((_, _, fname, fsz, murl, _)) = files
            .into_iter()
            .find(|(_, _, nm, _, _, _)| nm == &fname_target)
        else {
            return Ok(None);
        };
        let me = DavNode {
            href: encode_href(segments, false),
            is_dir: false,
            size: fsz,
            content_type: mime_for_name(&fname).to_string(),
            modified_ms: *added_at,
            media_url: murl,
        };
        return Ok(Some((me, Vec::new())));
    }

    let me = DavNode {
        href: encode_href(segments, true),
        is_dir: true,
        size: 0,
        content_type: "httpd/unix-directory".to_string(),
        modified_ms: *added_at,
        media_url: None,
    };
    let children = files
        .into_iter()
        .map(|(_, _, fname, fsz, murl, _)| {
            let mut next_segs = segments.to_vec();
            next_segs.push(fname.clone());
            DavNode {
                href: encode_href(&next_segs, false),
                is_dir: false,
                size: fsz,
                content_type: mime_for_name(&fname).to_string(),
                modified_ms: *added_at,
                media_url: murl,
            }
        })
        .collect();
    Ok(Some((me, children)))
}

async fn webdav_handler(
    State(state): State<AppState>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
) -> Response {
    if !webdav_enabled() {
        return (StatusCode::NOT_FOUND, "WebDAV is disabled").into_response();
    }
    if !check_basic_webdav(&headers) {
        return unauthorized();
    }

    if method == Method::OPTIONS {
        return (
            StatusCode::OK,
            [
                (header::ALLOW, "OPTIONS, GET, HEAD, PROPFIND, DELETE"),
                (header::HeaderName::from_static("dav"), "1, 2"),
                (header::HeaderName::from_static("ms-author-via"), "DAV"),
            ],
            "",
        )
            .into_response();
    }

    let rel_path = uri
        .path()
        .strip_prefix("/webdav")
        .unwrap_or(uri.path());
    let mut segments = Vec::new();
    for raw in rel_path.split('/') {
        if raw.is_empty() {
            continue;
        }
        let Ok(dec) = urlencoding::decode(raw) else {
            return StatusCode::BAD_REQUEST.into_response();
        };
        if dec == "." || dec == ".." {
            return StatusCode::FORBIDDEN.into_response();
        }
        segments.push(dec.into_owned());
    }

    let resolved = match list_children(&state, &segments).await {
        Ok(Some(res)) => res,
        Ok(None) => return StatusCode::NOT_FOUND.into_response(),
        Err(e) => return (StatusCode::INTERNAL_SERVER_ERROR, e.message).into_response(),
    };

    if method.as_str() == "PROPFIND" {
        let depth = headers
            .get("depth")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("1");
        let (me, children) = resolved;
        let mut list = vec![me];
        if depth != "0" {
            list.extend(children);
        }
        let body = dav_multistatus(&list);
        return (
            StatusCode::MULTI_STATUS,
            [(header::CONTENT_TYPE, "application/xml; charset=utf-8")],
            body,
        )
            .into_response();
    }

    let (node, _) = resolved;
    if method == Method::DELETE {
        if segments.len() >= 3 && segments[1] == "completed" {
            let kind = if segments[0] == "usenet" {
                "usenet"
            } else {
                "torrent"
            };
            if let Ok(jobs) = state.db.engine_library_share_jobs(kind).await {
                if let Some((jid, _, _, _, _, _)) = jobs
                    .into_iter()
                    .find(|(_, nm, _, _, _, _)| Some(nm) == segments.last())
                {
                    let _ = state.db.engine_library_hide(kind, &jid).await;
                    return StatusCode::NO_CONTENT.into_response();
                }
            }
        }
        return StatusCode::METHOD_NOT_ALLOWED.into_response();
    }

    if node.is_dir {
        if method == Method::HEAD {
            return StatusCode::OK.into_response();
        }
        return StatusCode::METHOD_NOT_ALLOWED.into_response();
    }

    if method == Method::HEAD {
        return (
            StatusCode::OK,
            [
                (header::CONTENT_TYPE, node.content_type),
                (header::CONTENT_LENGTH, node.size.to_string()),
                (header::ACCEPT_RANGES, "bytes".to_string()),
            ],
            "",
        )
            .into_response();
    }

    if method == Method::GET {
        if let Some(ref url) = node.media_url {
            let mut req = state.http.get(url);
            if let Some(r) = headers.get(header::RANGE) {
                req = req.header(header::RANGE, r);
            }
            if let Ok(up) = req.send().await {
                let st = StatusCode::from_u16(up.status().as_u16()).unwrap_or(StatusCode::OK);
                let mut builder = Response::builder().status(st);
                for h in [
                    header::CONTENT_TYPE,
                    header::CONTENT_LENGTH,
                    header::CONTENT_RANGE,
                    header::ACCEPT_RANGES,
                ] {
                    if let Some(v) = up.headers().get(&h) {
                        builder = builder.header(&h, v);
                    }
                }
                let body = Body::from_stream(up.bytes_stream());
                return builder
                    .body(body)
                    .unwrap_or_else(|_| StatusCode::BAD_GATEWAY.into_response());
            }
        }
        return (StatusCode::NOT_FOUND, "No stream source for this virtual file").into_response();
    }

    StatusCode::METHOD_NOT_ALLOWED.into_response()
}
