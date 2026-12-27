use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::path::Path;
use std::time::Duration;

const EMBEDDED_DEBRID_STARTER: &str =
    include_str!("../resources/templates/debrid-starter.json");

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TemplateMetadata {
    pub id: String,
    pub name: String,
    pub description: String,
    pub author: String,
    #[serde(default = "default_source")]
    pub source: String,
    #[serde(default = "default_version")]
    pub version: String,
    pub category: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tags: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub services: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub service_required: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_url: Option<String>,
}

fn default_source() -> String {
    "builtin".to_string()
}

fn default_version() -> String {
    "1.0.0".to_string()
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Template {
    pub metadata: TemplateMetadata,
    pub config: Value,
}

pub struct TemplateManager;

impl TemplateManager {
    pub async fn load_all(http: &reqwest::Client) -> Vec<Template> {
        let mut templates: Vec<Template> = Vec::new();

        // 1. Embedded builtin template(s).
        if let Ok(mut tpl) = serde_json::from_str::<Template>(EMBEDDED_DEBRID_STARTER) {
            tpl.metadata.source = "builtin".to_string();
            templates.push(tpl);
        }

        // 2. Local custom templates under ./data/templates/*.json.
        let custom_dir = Path::new("./data/templates");
        if custom_dir.is_dir() {
            if let Ok(entries) = std::fs::read_dir(custom_dir) {
                for entry in entries.flatten() {
                    let path = entry.path();
                    if path.extension().and_then(|e| e.to_str()) == Some("json") {
                        if let Ok(content) = std::fs::read_to_string(&path) {
                            if let Ok(mut tpl) = serde_json::from_str::<Template>(&content) {
                                tpl.metadata.source = "custom".to_string();
                                Self::upsert(&mut templates, tpl);
                            } else if let Ok(list) = serde_json::from_str::<Vec<Template>>(&content) {
                                for mut tpl in list {
                                    tpl.metadata.source = "custom".to_string();
                                    Self::upsert(&mut templates, tpl);
                                }
                            }
                        }
                    }
                }
            }
        }

        // 3. Remote TEMPLATE_URLS env var (comma-separated).
        if let Ok(urls_raw) = std::env::var("TEMPLATE_URLS") {
            for raw_url in urls_raw.split(',').map(str::trim).filter(|s| !s.is_empty()) {
                if let Ok(resp) = http.get(raw_url).timeout(Duration::from_secs(8)).send().await {
                    if resp.status().is_success() {
                        if let Ok(val) = resp.json::<Value>().await {
                            if let Ok(mut tpl) = serde_json::from_value::<Template>(val.clone()) {
                                tpl.metadata.source = "external".to_string();
                                tpl.metadata.source_url = Some(raw_url.to_string());
                                Self::upsert(&mut templates, tpl);
                            } else if let Ok(list) = serde_json::from_value::<Vec<Template>>(val) {
                                for mut tpl in list {
                                    tpl.metadata.source = "external".to_string();
                                    tpl.metadata.source_url = Some(raw_url.to_string());
                                    Self::upsert(&mut templates, tpl);
                                }
                            }
                        }
                    }
                }
            }
        }

        templates
    }

    fn upsert(list: &mut Vec<Template>, item: Template) {
        if let Some(pos) = list.iter().position(|t| t.metadata.id == item.metadata.id) {
            list[pos] = item;
        } else {
            list.push(item);
        }
    }
}
