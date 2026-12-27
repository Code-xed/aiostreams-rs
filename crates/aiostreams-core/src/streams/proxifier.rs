use crate::models::{ParsedStream, StreamProxyConfig, UserData};
use crate::proxy::{create_proxy, ProxyStreamInput};

pub struct Proxifier {
    user_data: UserData,
}

impl Proxifier {
    pub fn new(user_data: UserData) -> Self {
        Self { user_data }
    }

    pub fn should_proxy_stream(&self, stream: &ParsedStream) -> bool {
        let Some(ref proxy_cfg) = self.user_data.proxy else {
            return false;
        };
        if proxy_cfg.enabled != Some(true) || stream.url.is_none() || stream.proxied == Some(true) {
            return false;
        }
        if matches!(
            stream.stream_type.as_str(),
            "info" | "statistic" | "error" | "p2p" | "external" | "youtube"
        ) {
            return false;
        }
        if let Some(ref addons) = proxy_cfg.proxied_addons {
            if !addons.is_empty() && !addons.contains(&stream.addon.preset.id) {
                return false;
            }
        }
        if let Some(ref services) = proxy_cfg.proxied_services {
            if !services.is_empty() {
                let svc_match = stream
                    .service
                    .as_ref()
                    .map(|s| services.contains(&s.id))
                    .unwrap_or(false);
                if !svc_match {
                    return false;
                }
            }
        }
        true
    }

    pub async fn proxify(
        &self,
        mut streams: Vec<ParsedStream>,
    ) -> (Vec<ParsedStream>, Option<String>) {
        let Some(ref proxy_cfg) = self.user_data.proxy else {
            return (streams, None);
        };
        if proxy_cfg.enabled != Some(true) {
            return (streams, None);
        }

        let proxy_cfg_cloned: StreamProxyConfig = proxy_cfg.clone();
        let proxy = match create_proxy(proxy_cfg_cloned) {
            Ok(p) => p,
            Err(e) => return (streams, Some(e.message)),
        };

        let mut target_indices = Vec::new();
        let mut inputs = Vec::new();
        for (idx, s) in streams.iter().enumerate() {
            if self.should_proxy_stream(s) {
                if let Some(ref url) = s.url {
                    target_indices.push(idx);
                    inputs.push(ProxyStreamInput {
                        url: url.clone(),
                        filename: s.filename.clone(),
                        request_headers: s.request_headers.clone(),
                        response_headers: s.response_headers.clone(),
                    });
                }
            }
        }

        if inputs.is_empty() {
            return (streams, None);
        }

        match proxy.generate_urls(&inputs).await {
            Ok(urls) => {
                for (idx, proxied_url) in target_indices.into_iter().zip(urls.into_iter()) {
                    streams[idx].url = Some(proxied_url);
                    streams[idx].proxied = Some(true);
                }
                (streams, None)
            }
            Err(e) => (streams, Some(e.message)),
        }
    }
}
