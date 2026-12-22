use std::fs;
use std::path::{Path, PathBuf};

use piratetok_live_rs::structs::config::CdnEndpoint;
use serde::{Deserialize, Serialize};

const CONFIG_FILE: &str = "collector_config.json";

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum CdnChoice {
    Global,
    Eu,
    Us,
}

impl CdnChoice {
    pub fn to_cdn(self) -> CdnEndpoint {
        match self {
            CdnChoice::Global => CdnEndpoint::Global,
            CdnChoice::Eu => CdnEndpoint::Eu,
            CdnChoice::Us => CdnEndpoint::Us,
        }
    }

    pub fn label(self) -> &'static str {
        match self {
            CdnChoice::Global => "Global",
            CdnChoice::Eu => "EU",
            CdnChoice::Us => "US",
        }
    }

    pub fn next(self) -> Self {
        match self {
            CdnChoice::Global => CdnChoice::Eu,
            CdnChoice::Eu => CdnChoice::Us,
            CdnChoice::Us => CdnChoice::Global,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct AppConfig {
    pub streamer: String,
    pub proxy: String,
    pub cookies: String,
    pub cdn: CdnChoice,
    pub save_dir: String,
    pub auto_open_feed: bool,
    pub spam_burst_count: u32,
    pub spam_burst_window_secs: u64,
    pub spam_repeat_threshold: u32,
    pub audience_poll_secs: u64,
    pub coin_usd_rate: f64,
    pub max_retries: u32,
    pub stale_timeout_secs: u64,
    pub show_joins_in_feed: bool,
}

impl Default for AppConfig {
    fn default() -> Self {
        Self {
            streamer: String::new(),
            proxy: String::new(),
            cookies: String::new(),
            cdn: CdnChoice::Global,
            save_dir: "data".to_string(),
            auto_open_feed: true,
            spam_burst_count: 5,
            spam_burst_window_secs: 10,
            spam_repeat_threshold: 3,
            audience_poll_secs: 30,
            coin_usd_rate: 0.0105,
            max_retries: 20,
            stale_timeout_secs: 90,
            show_joins_in_feed: true,
        }
    }
}

impl AppConfig {
    pub fn clean_streamer(&self) -> String {
        parse_streamers(&self.streamer)
            .into_iter()
            .next()
            .unwrap_or_default()
    }

    pub fn parse_streamers_list(&self) -> Vec<String> {
        parse_streamers(&self.streamer)
    }

    pub fn load() -> Self {
        let path = Path::new(CONFIG_FILE);
        if let Ok(text) = fs::read_to_string(path) {
            if let Ok(cfg) = serde_json::from_str::<AppConfig>(&text) {
                return cfg;
            }
        }
        Self::default()
    }

    pub fn save(&self) {
        if let Ok(json) = serde_json::to_string_pretty(self) {
            let _ = fs::write(CONFIG_FILE, json);
        }
    }

    pub fn session_dir(&self, streamer: &str) -> PathBuf {
        PathBuf::from(&self.save_dir).join(sanitize_filename(streamer))
    }
}

pub fn parse_streamers(input: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut seen = std::collections::HashSet::new();
    for part in input.split(|c: char| c == ',' || c == ';' || c.is_whitespace()) {
        let clean = part.trim().trim_start_matches('@');
        if clean.is_empty() {
            continue;
        }
        let key = clean.to_lowercase();
        if seen.insert(key) {
            out.push(clean.to_string());
        }
    }
    out
}

pub fn sanitize_filename(name: &str) -> String {
    let s: String = name
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '_' || c == '-' || c == '.' {
                c
            } else {
                '_'
            }
        })
        .collect();
    if s.is_empty() {
        "unknown".to_string()
    } else {
        s
    }
}

#[derive(Clone, Debug)]
pub enum CliMode {
    Main { preset_streamer: Option<String> },
    Feed { ipc_addr: String, streamer: String },
}

pub fn parse_cli() -> CliMode {
    let args: Vec<String> = std::env::args().collect();
    let mut is_feed = false;
    let mut ipc_addr = String::new();
    let mut streamer = String::new();
    let mut preset_streamer: Option<String> = None;

    let mut i = 1;
    while i < args.len() {
        match args[i].as_str() {
            "--feed" => is_feed = true,
            "--ipc" => {
                if i + 1 < args.len() {
                    ipc_addr = args[i + 1].clone();
                    i += 1;
                }
            }
            "--streamer" => {
                if i + 1 < args.len() {
                    let v = args[i + 1].clone();
                    streamer = v.clone();
                    preset_streamer = Some(v);
                    i += 1;
                }
            }
            _ => {
                if preset_streamer.is_none() && !args[i].starts_with('-') {
                    preset_streamer = Some(args[i].clone());
                }
            }
        }
        i += 1;
    }

    if is_feed && !ipc_addr.is_empty() {
        CliMode::Feed {
            ipc_addr,
            streamer: if streamer.is_empty() {
                "tiktok".to_string()
            } else {
                streamer
            },
        }
    } else {
        CliMode::Main { preset_streamer }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_multiple_streamers_and_deduplicates() {
        let got = parse_streamers("@Alice, bob  @alice; charlie, @BOB");
        assert_eq!(got, vec!["Alice", "bob", "charlie"]);
    }
}
