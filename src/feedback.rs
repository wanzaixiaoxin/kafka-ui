use std::time::Duration;

use regex::Regex;
use chrono::TimeZone;
use serde_json::json;

use kafka_core::logging::LogEntry;
use kafka_core::service::KafkaCore;

pub const DEFAULT_GITHUB_REPO: &str = "wanzaixiaoxin/kafka-ui";

fn level_rank(level: &str) -> u8 {
    match level.to_ascii_lowercase().as_str() {
        "trace" => 0,
        "debug" => 1,
        "info" => 2,
        "warn" | "warning" => 3,
        "error" | "fatal" => 4,
        _ => 2,
    }
}

pub fn scrub_secrets(input: &str) -> String {
    let patterns: &[( &str, &str )] = &[
        (r#""password"\s*:\s*"[^"]*""#, r#""password":"***""#),
        (r#"(?i)(sasl\.password\s*[=:]\s*)\S+"#, r#"${1}***"#),
        (r#"(?i)(password\s*[=:]\s*)\S+"#, r#"${1}***"#),
        (r#"(?i)(token\s*[=:]\s*)\S+"#, r#"${1}***"#),
        (r#"gh[pousr]_[A-Za-z0-9_]{10,}"#, "***REDACTED_TOKEN***"),
        (r#"github_pat_[A-Za-z0-9_]{10,}"#, "***REDACTED_TOKEN***"),
    ];
    let mut out = input.to_string();
    for (pat, repl) in patterns {
        if let Ok(re) = Regex::new(pat) {
            out = re.replace_all(&out, *repl).to_string();
        }
    }
    out
}

pub fn format_log_line(e: &LogEntry) -> String {
    format!("{} [{}] {}", chrono::Local.timestamp_millis_opt(e.timestamp).single().map(|d| d.format("%Y-%m-%d %H:%M:%S").to_string()).unwrap_or_default(), e.level.to_uppercase(), e.message)
}

pub fn collect_logs(core: &KafkaCore, min_level: &str, max_lines: usize) -> String {
    let threshold = match min_level {
        "error" => 4,
        "warn" => 3,
        "debug" => 1,
        _ => 2, // info+
    };

    let mem_logs = core.log_service.get_logs();
    let mut lines: Vec<String> = mem_logs
        .iter()
        .filter(|e| level_rank(&e.level) >= threshold)
        .map(format_log_line)
        .collect();

    if lines.is_empty() || include_file_tail_lines(max_lines) {
        if let Ok(content) = std::fs::read_to_string(core.data_dir.join("app.log")) {
            let file_lines: Vec<String> = content
                .lines()
                .filter(|l| !l.trim().is_empty())
                .map(|l| scrub_secrets(l))
                .collect();
            let keep = file_lines.len().min(max_lines);
            let tail: Vec<String> = file_lines[file_lines.len() - keep..].to_vec();
            if !tail.is_empty() {
                let header = format!("\n--- app.log file tail ({} lines) ---", tail.len());
                lines.push(header);
                lines.extend(tail);
            }
        }
    }

    lines = lines.iter().map(|l| scrub_secrets(l)).collect();
    let total = lines.len();
    let start = total.saturating_sub(max_lines);
    lines[start..].join("\n")
}

fn include_file_tail_lines(max_lines: usize) -> bool {
    max_lines >= 100
}

pub fn env_summary() -> String {
    let os = std::env::consts::OS;
    let arch = std::env::consts::ARCH;
    format!(
        "- App Version: {}\n- UI Runtime: Native Rust + GPUI\n- OS / Arch: {} / {}\n- Language: {}\n- Report Time: {}",
        env!("CARGO_PKG_VERSION"),
        os,
        arch,
        crate::i18n::current_language(),
        chrono::Local::now().format("%Y-%m-%d %H:%M:%S %Z"),
    )
}

pub fn tail_chars(text: &str, max_chars: usize) -> String {
    let count = text.chars().count();
    if count <= max_chars {
        return text.to_string();
    }
    text.chars().skip(count - max_chars).collect()
}

pub fn build_issue_markdown(kind_label: &str, description: &str, logs: &str, max_log_chars: usize) -> String {
    let log_block = if logs.trim().is_empty() {
        "（未附加日志 / No logs attached）".to_string()
    } else {
        tail_chars(logs, max_log_chars)
    };
    format!(
        "## 反馈类型 / Type\n{kind_label}\n\n## 描述 / Description\n{}\n\n## 运行环境 / Environment\n{}\n\n<details>\n<summary>运行日志（已自动脱敏密码与 Token / Scrubbed Logs）</summary>\n\n```log\n{}\n```\n\n</details>\n\n> 完整日志报告文件可随本 Issue 手动拖拽上传（GitHub API 不支持直接上传附件到正文）。",
        if description.trim().is_empty() { "（未填写描述）" } else { description },
        env_summary(),
        log_block,
    )
}

pub fn percent_encode(input: &str) -> String {
    let mut out = String::new();
    for b in input.as_bytes() {
        match *b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => out.push(*b as char),
            other => out.push_str(&format!("%{:02X}", other)),
        }
    }
    out
}

pub fn build_new_issue_url(repo: &str, title: &str, body: &str, label: &str) -> String {
    format!(
        "https://github.com/{}/issues/new?title={}&body={}&labels={}",
        repo.trim().trim_matches('/'),
        percent_encode(title),
        percent_encode(body),
        percent_encode(label),
    )
}

pub fn save_log_report(path: &std::path::Path, content: &str) -> Result<(), String> {
    let report = format!("# Kafka Client Feedback Log Report\n\n{}\n\n## Logs\n\n{}\n", env_summary(), content);
    std::fs::write(path, report).map_err(|e| format!("保存日志报告失败: {e}"))
}

pub async fn submit_github_issue(repo: String, token: String, title: String, body: String, label: String) -> Result<String, String> {
    if token.trim().is_empty() {
        return Err("请填写 GitHub Personal Access Token（或使用「浏览器打开预填 Issue」方式，无需 Token）".into());
    }
    if !repo.contains('/') {
        return Err("GitHub 仓库格式应为 owner/repo（例如 wanzaixiaoxin/kafka-ui）".into());
    }
    let repo_clean = repo.trim().trim_matches('/').to_string();
    let url = format!("https://api.github.com/repos/{repo_clean}/issues");
    let token_clean = token.trim().to_string();

    tokio::task::spawn_blocking(move || {
        let payload = json!({
            "title": title,
            "body": body,
            "labels": [label],
        });
        let response = ureq::post(&url)
            .set("Authorization", &format!("Bearer {token_clean}"))
            .set("Accept", "application/vnd.github+json")
            .set("X-GitHub-Api-Version", "2022-11-28")
            .set("User-Agent", "kafka-client-gpui")
            .timeout(Duration::from_secs(25))
            .send_json(payload);

        match response {
            Ok(resp) => {
                let status = resp.status();
                let body_str = resp.into_string().map_err(|e| format!("读取 GitHub 响应失败: {e}"))?;
                if !(200..300).contains(&status) {
                    return Err(format!("GitHub 返回 HTTP {status}: {}", parse_github_error(&body_str)));
                }
                let v: serde_json::Value = serde_json::from_str(&body_str).map_err(|e| format!("解析 GitHub 响应失败: {e}"))?;
                v.get("html_url")
                    .and_then(|u| u.as_str())
                    .map(|s| s.to_string())
                    .ok_or_else(|| "GitHub 响应缺少 issue 链接".to_string())
            }
            Err(ureq::Error::Status(code, resp)) => {
                let msg = resp.into_string().unwrap_or_default();
                Err(format!("GitHub API 请求失败 (HTTP {code}): {}", parse_github_error(&msg)))
            }
            Err(e) => Err(format!("连接 GitHub 失败（请检查网络/代理或改用浏览器方式）: {e}")),
        }
    })
    .await
    .map_err(|e| format!("后台任务异常: {e}"))?
}

fn parse_github_error(raw: &str) -> String {
    if let Ok(v) = serde_json::from_str::<serde_json::Value>(raw) {
        if let Some(m) = v.get("message").and_then(|m| m.as_str()) {
            return m.to_string();
        }
    }
    let short: String = raw.chars().take(200).collect();
    short
}
