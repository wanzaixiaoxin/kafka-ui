use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use gpui::{Context, px};
use serde::Deserialize;

use crate::app::KafkaApp;
use crate::i18n::ch;
use ely_core::primitives::Severity;

pub const GITHUB_REPO: &str = "wanzaixiaoxin/kafka-ui";
pub const CURRENT_VERSION: &str = env!("CARGO_PKG_VERSION");

#[derive(Clone, Debug)]
pub struct ReleaseInfo {
    pub version: String,
    pub html_url: String,
    pub body: String,
    pub asset_url: Option<String>,
    pub asset_size: u64,
}

#[derive(Deserialize)]
struct GhAsset {
    name: String,
    size: u64,
    browser_download_url: String,
}

#[derive(Deserialize)]
struct GhRelease {
    tag_name: String,
    html_url: String,
    #[serde(default)]
    draft: bool,
    #[serde(default)]
    prerelease: bool,
    #[serde(default)]
    body: String,
    #[serde(default)]
    assets: Vec<GhAsset>,
}

pub fn parse_version(v: &str) -> (u64, u64, u64) {
    let s = v.trim().trim_start_matches(['v', 'V']);
    let mut parts = s.split('.').take(3);
    let next_num = |p: Option<&str>| {
        p.and_then(|x| {
            let digits: String = x.chars().take_while(|c| c.is_ascii_digit()).collect();
            digits.parse::<u64>().ok()
        })
        .unwrap_or(0)
    };
    (next_num(parts.next()), next_num(parts.next()), next_num(parts.next()))
}

pub fn is_newer_version(remote: &str, current: &str) -> bool {
    parse_version(remote) > parse_version(current)
}

fn parse_release_json(raw: &str) -> Result<ReleaseInfo, String> {
    let r: GhRelease = serde_json::from_str(raw).map_err(|e| format!("解析 Release 信息失败: {e}"))?;
    if r.draft || r.prerelease {
        return Err("当前最新 Release 为草稿或预发布版本".into());
    }
    let zip_assets: Vec<&GhAsset> = r.assets.iter().filter(|a| a.name.to_lowercase().ends_with(".zip")).collect();
    let chosen = zip_assets
        .iter()
        .find(|a| {
            let n = a.name.to_lowercase();
            n.contains("windows") && n.contains("x64")
        })
        .copied()
        .or_else(|| zip_assets.first().copied());

    Ok(ReleaseInfo {
        version: r.tag_name.trim_start_matches(['v', 'V']).to_string(),
        html_url: r.html_url,
        body: r.body,
        asset_url: chosen.map(|a| a.browser_download_url.clone()),
        asset_size: chosen.map(|a| a.size).unwrap_or(0),
    })
}

pub fn fetch_latest_release() -> Result<ReleaseInfo, String> {
    let url = format!("https://api.github.com/repos/{GITHUB_REPO}/releases/latest");
    let resp = ureq::get(&url)
        .set("Accept", "application/vnd.github+json")
        .set("User-Agent", "kafka-client-updater")
        .timeout(Duration::from_secs(20))
        .call()
        .map_err(|e| format!("连接 GitHub 查询更新失败（请检查网络）: {e}"))?;
    let body = resp.into_string().map_err(|e| format!("读取 GitHub 响应失败: {e}"))?;
    parse_release_json(&body)
}

pub fn download_asset(
    url: &str,
    dest_zip: &Path,
    downloaded: Arc<AtomicU64>,
    expected: Arc<AtomicU64>,
    cancel: Arc<AtomicBool>,
) -> Result<u64, String> {
    if !url.starts_with("https://") {
        return Err("仅允许通过 HTTPS 下载更新包".into());
    }
    use std::io::{Read, Write};
    let resp = ureq::get(url)
        .set("User-Agent", "kafka-client-updater")
        .set("Accept", "application/octet-stream")
        .timeout(Duration::from_secs(120))
        .call()
        .map_err(|e| format!("下载更新包失败: {e}"))?;

    if expected.load(Ordering::Relaxed) == 0 {
        if let Some(len) = resp.header("Content-Length").and_then(|s| s.parse::<u64>().ok()) {
            expected.store(len, Ordering::Relaxed);
        }
    }

    let tmp_path = dest_zip.with_extension("zip.part");
    if tmp_path.exists() {
        let _ = std::fs::remove_file(&tmp_path);
    }
    let mut file = std::fs::File::create(&tmp_path).map_err(|e| format!("创建临时下载文件失败: {e}"))?;
    let mut reader = resp.into_reader();
    let mut buf = vec![0u8; 64 * 1024];
    let mut total: u64 = 0;

    let result: Result<u64, String> = (|| {
        loop {
            if cancel.load(Ordering::Relaxed) {
                return Err("__cancelled__".to_string());
            }
            let n = reader.read(&mut buf).map_err(|e| format!("下载读取中断: {e}"))?;
            if n == 0 {
                break;
            }
            file.write_all(&buf[..n]).map_err(|e| format!("写入临时文件失败: {e}"))?;
            total += n as u64;
            downloaded.store(total, Ordering::Relaxed);
        }
        file.flush().map_err(|e| format!("刷新临时文件失败: {e}"))?;
        Ok(total)
    })();
    drop(file);

    match result {
        Ok(total) => {
            if total < 1024 {
                let _ = std::fs::remove_file(&tmp_path);
                return Err("下载的更新包体积异常，已丢弃".into());
            }
            if dest_zip.exists() {
                let _ = std::fs::remove_file(dest_zip);
            }
            std::fs::rename(&tmp_path, dest_zip).map_err(|e| format!("完成下载落盘失败: {e}"))?;
            Ok(total)
        }
        Err(e) => {
            let _ = std::fs::remove_file(&tmp_path);
            Err(e)
        }
    }
}

#[cfg(target_os = "windows")]
fn run_powershell_capture(script_or_args: Vec<String>) -> Result<String, String> {
    use std::os::windows::process::CommandExt;
    use std::process::{Command, Stdio};
    const CREATE_NO_WINDOW: u32 = 0x0800_0000;
    let out = Command::new("powershell")
        .args(&script_or_args)
        .creation_flags(CREATE_NO_WINDOW)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .output()
        .map_err(|e| format!("启动 PowerShell 失败: {e}"))?;
    if out.status.success() {
        Ok(String::from_utf8_lossy(&out.stdout).to_string())
    } else {
        let err = String::from_utf8_lossy(&out.stderr).to_string();
        let out_s = String::from_utf8_lossy(&out.stdout).to_string();
        Err(format!("PowerShell 执行失败: {err} {out_s}"))
    }
}

#[cfg(not(target_os = "windows"))]
fn run_powershell_capture(_args: Vec<String>) -> Result<String, String> {
    Err("仅支持 Windows 自动更新".into())
}

pub fn extract_and_verify_zip(zip_path: &Path, work_root: &Path, exe_name: &str) -> Result<PathBuf, String> {
    if work_root.exists() {
        std::fs::remove_dir_all(work_root).map_err(|e| format!("清理旧更新目录失败: {e}"))?;
    }
    std::fs::create_dir_all(work_root).map_err(|e| format!("创建更新临时目录失败: {e}"))?;

    let expand_cmd = format!(
        "Expand-Archive -LiteralPath {} -DestinationPath {} -Force -ErrorAction Stop",
        ps_quote(&clean_path(zip_path)),
        ps_quote(&clean_path(work_root))
    );
    run_powershell_capture(vec![
        "-NoProfile".into(),
        "-NonInteractive".into(),
        "-ExecutionPolicy".into(),
        "Bypass".into(),
        "-Command".into(),
        expand_cmd,
    ])
    .map_err(|e| format!("更新压缩包解压校验失败，未替换任何文件: {e}"))?;

    find_exe_dir(work_root, exe_name, 0).ok_or_else(|| format!("更新包内未找到 {exe_name}，已取消替换"))
}

fn find_exe_dir(dir: &Path, exe_name: &str, depth: usize) -> Option<PathBuf> {
    if dir.join(exe_name).is_file() {
        return Some(dir.to_path_buf());
    }
    if depth >= 3 {
        return None;
    }
    let entries = std::fs::read_dir(dir).ok()?;
    for entry in entries.flatten() {
        let p = entry.path();
        if p.is_dir() {
            if let Some(found) = find_exe_dir(&p, exe_name, depth + 1) {
                return Some(found);
            }
        }
    }
    None
}

fn clean_path(p: &Path) -> String {
    let s = p.to_string_lossy().to_string();
    if let Some(stripped) = s.strip_prefix(r"\\?\") {
        stripped.to_string()
    } else {
        s
    }
}

fn ps_quote(s: &str) -> String {
    format!("'{}'", s.replace('\'', "''"))
}

pub fn build_apply_script(
    pid_to_wait: u32,
    src_dir: &Path,
    target_dir: &Path,
    backup_dir: &Path,
    exe_name: &str,
    work_root: &Path,
    zip_path: &Path,
    launch_new: bool,
) -> String {
    let launch_line = if launch_new {
        "Start-Process -FilePath $exePath -WorkingDirectory $targetDir"
    } else {
        "Write-ULog 'Test mode: launch skipped'"
    };
    format!(
        r#"$ErrorActionPreference = 'Stop'
$logPath = Join-Path $env:TEMP 'kafka-client-update.log'
function Write-ULog($m) {{ try {{ Add-Content -LiteralPath $logPath -Value ((Get-Date).ToString('o') + ' ' + $m) -Encoding UTF8 }} catch {{}} }}
$pidToWait = {pid}
$srcDir = {src}
$targetDir = {target}
$backupDir = {backup}
$workRoot = {work}
$zipPath = {zip}
$exePath = Join-Path $targetDir {exe}
Write-ULog 'Update script started'
try {{
    for ($i = 0; $i -lt 80; $i++) {{
        if (-not (Get-Process -Id $pidToWait -ErrorAction SilentlyContinue)) {{ break }}
        Start-Sleep -Milliseconds 250
    }}
    if (Get-Process -Id $pidToWait -ErrorAction SilentlyContinue) {{
        Write-ULog 'Old process still running after grace period; stopping it as user confirmed update'
        Stop-Process -Id $pidToWait -Force -ErrorAction SilentlyContinue
        Start-Sleep -Seconds 1
    }}
    if (Test-Path -LiteralPath $backupDir) {{ Remove-Item -LiteralPath $backupDir -Recurse -Force -ErrorAction SilentlyContinue }}
    New-Item -ItemType Directory -Force -Path $backupDir | Out-Null
    Get-ChildItem -LiteralPath $srcDir -Recurse -File | ForEach-Object {{
        $rel = $_.FullName.Substring($srcDir.Length).TrimStart('\')
        $dst = Join-Path $targetDir $rel
        if (Test-Path -LiteralPath $dst) {{
            $bdst = Join-Path $backupDir $rel
            $bparent = Split-Path -Parent $bdst
            if (-not (Test-Path -LiteralPath $bparent)) {{ New-Item -ItemType Directory -Force -Path $bparent | Out-Null }}
            Copy-Item -LiteralPath $dst -Destination $bdst -Force
        }}
    }}
    $ok = $false
    for ($attempt = 0; $attempt -lt 20 -and -not $ok; $attempt++) {{
        try {{
            Get-ChildItem -LiteralPath $srcDir -Recurse -File | ForEach-Object {{
                $rel = $_.FullName.Substring($srcDir.Length).TrimStart('\')
                $dst = Join-Path $targetDir $rel
                $dparent = Split-Path -Parent $dst
                if (-not (Test-Path -LiteralPath $dparent)) {{ New-Item -ItemType Directory -Force -Path $dparent | Out-Null }}
                Copy-Item -LiteralPath $_.FullName -Destination $dst -Force -ErrorAction Stop
            }}
            $ok = $true
        }} catch {{
            Write-ULog ('Copy attempt failed: ' + $_.Exception.Message)
            Start-Sleep -Milliseconds 400
        }}
    }}
    if (-not $ok) {{ throw 'Failed to copy update files after retries' }}
    Write-ULog 'Files updated successfully'
    {launch}
    Start-Sleep -Seconds 1
    try {{ Remove-Item -LiteralPath $workRoot -Recurse -Force -ErrorAction SilentlyContinue }} catch {{}}
    try {{ Remove-Item -LiteralPath $backupDir -Recurse -Force -ErrorAction SilentlyContinue }} catch {{}}
    try {{ Remove-Item -LiteralPath $zipPath -Force -ErrorAction SilentlyContinue }} catch {{}}
}} catch {{
    Write-ULog ('Update failed: ' + $_.Exception.Message + '; rolling back from backup')
    if (Test-Path -LiteralPath $backupDir) {{
        Get-ChildItem -LiteralPath $backupDir -Recurse -File | ForEach-Object {{
            $rel = $_.FullName.Substring($backupDir.Length).TrimStart('\')
            $dst = Join-Path $targetDir $rel
            try {{ Copy-Item -LiteralPath $_.FullName -Destination $dst -Force -ErrorAction SilentlyContinue }} catch {{}}
        }}
    }}
}}
"#,
        pid = pid_to_wait,
        src = ps_quote(&clean_path(src_dir)),
        target = ps_quote(&clean_path(target_dir)),
        backup = ps_quote(&clean_path(backup_dir)),
        work = ps_quote(&clean_path(work_root)),
        zip = ps_quote(&clean_path(zip_path)),
        exe = ps_quote(exe_name),
        launch = launch_line,
    )
}

#[cfg(target_os = "windows")]
fn spawn_apply_script_detached(script_path: &Path) -> Result<(), String> {
    use std::os::windows::process::CommandExt;
    use std::process::{Command, Stdio};
    const CREATE_NO_WINDOW: u32 = 0x0800_0000;
    Command::new("powershell")
        .arg("-NoProfile")
        .arg("-NonInteractive")
        .arg("-ExecutionPolicy")
        .arg("Bypass")
        .arg("-WindowStyle")
        .arg("Hidden")
        .arg("-File")
        .arg(script_path)
        .creation_flags(CREATE_NO_WINDOW)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .map(|_| ())
        .map_err(|e| format!("启动更新替换进程失败: {e}"))
}

#[cfg(not(target_os = "windows"))]
fn spawn_apply_script_detached(_script_path: &Path) -> Result<(), String> {
    Err("仅支持 Windows 自动更新".into())
}

fn current_install_dir_and_name() -> Result<(PathBuf, String), String> {
    let exe = std::env::current_exe().map_err(|e| format!("获取程序路径失败: {e}"))?;
    let dir = exe.parent().map(Path::to_path_buf).ok_or_else(|| "获取安装目录失败".to_string())?;
    let name = exe.file_name().map(|n| n.to_string_lossy().to_string()).unwrap_or_else(|| "kafka-client.exe".into());
    Ok((dir, name))
}

impl KafkaApp {
    pub fn upd_has_new_version(&self) -> bool {
        self.upd_info.as_ref().map(|i| is_newer_version(&i.version, CURRENT_VERSION)).unwrap_or(false)
    }

    pub(crate) fn check_for_update(&mut self, manual: bool, cx: &mut Context<Self>) {
        if self.upd_checking {
            return;
        }
        self.upd_checking = true;
        self.upd_message = ch("正在检查最新版本…", "Checking for updates...").to_string();
        if manual {
            self.about_open = false;
            self.conn_menu_open = false;
            self.modal = crate::app::ModalState::Update;
        }
        cx.notify();

        self.spawn_bg(cx, async move { tokio::task::spawn_blocking(fetch_latest_release).await.map_err(|e| format!("任务异常: {e}"))? }, move |view, res, cx| {
            view.upd_checking = false;
            match res {
                Ok(info) => {
                    let newer = is_newer_version(&info.version, CURRENT_VERSION);
                    if newer {
                        view.upd_message = format!("{} v{} {}", ch("发现新版本", "New version"), info.version, ch("可用", "is available"));
                        tracing::info!(version = %info.version, "New version available");
                        view.upd_info = Some(info);
                        view.modal = crate::app::ModalState::Update;
                        view.upd_notes_scroll.set_offset(gpui::point(px(0.0), px(0.0)));
                    } else {
                        view.upd_info = None;
                        view.upd_message = format!("{} (v{})", ch("当前已是最新版本", "You are up to date"), CURRENT_VERSION);
                        if manual {
                            view.modal = crate::app::ModalState::Update;
                        }
                    }
                }
                Err(e) => {
                    view.upd_message = e.clone();
                    tracing::warn!(error = %e, "Update check failed");
                    if manual {
                        view.modal = crate::app::ModalState::Update;
                    }
                }
            }
            cx.notify();
        });
    }

    pub(crate) fn start_update_download(&mut self, cx: &mut Context<Self>) {
        if self.upd_downloading {
            return;
        }
        let Some(info) = self.upd_info.clone() else {
            self.toast(cx, ch("请先检查新版本", "Check for updates first"), Severity::Warning);
            return;
        };
        let Some(url) = info.asset_url.clone() else {
            let u = info.html_url.clone();
            self.upd_message = ch("该版本未提供便携压缩包，已打开 Release 下载页", "No portable zip asset; opened release page").to_string();
            let _ = open::that(&u);
            self.modal = crate::app::ModalState::Update;
            cx.notify();
            return;
        };

        self.upd_downloading = true;
        self.upd_staged_dir = None;
        self.upd_downloaded.store(0, Ordering::Relaxed);
        self.upd_expected.store(info.asset_size, Ordering::Relaxed);
        let cancel = Arc::new(AtomicBool::new(false));
        self.upd_cancel = cancel.clone();
        self.upd_message = ch("正在后台下载更新包…", "Downloading update package in background...").to_string();
        self.modal = crate::app::ModalState::Update;
        cx.notify();

        let downloaded = self.upd_downloaded.clone();
        let expected = self.upd_expected.clone();
        let tag_ver = info.version.clone();
        self.spawn_bg(
            cx,
            async move {
                tokio::task::spawn_blocking(move || {
                    let work_root = std::env::temp_dir().join(format!("kafka-client-update-{}", tag_ver));
                    let zip_path = std::env::temp_dir().join(format!("kafka-client-update-{}.zip", tag_ver));
                    download_asset(&url, &zip_path, downloaded, expected, cancel).and_then(|_| {
                        extract_and_verify_zip(&zip_path, &work_root, "kafka-client.exe")
                    })
                })
                .await
                .map_err(|e| format!("更新任务异常: {e}"))?
            },
            move |view, res, cx| {
                view.upd_downloading = false;
                match res {
                    Ok(src_dir) => {
                        view.upd_staged_dir = Some(src_dir);
                        view.upd_message = ch("更新包已下载并解压校验通过，点击「重启并更新」即可自动完成升级。", "Package downloaded and verified. Click Restart & Update to apply.").to_string();
                        view.toast(cx, ch("更新包已下载就绪，可在版本更新窗口重启升级", "Update package ready to install"), ely_core::primitives::Severity::Success);
                    }
                    Err(e) if e == "__cancelled__" => {
                        view.upd_message = ch("已取消下载", "Download cancelled").to_string();
                    }
                    Err(e) => {
                        view.upd_message = e.clone();
                        view.toast(cx, short_text_e(&e), Severity::Danger);
                    }
                }
                cx.notify();
            },
        );

        cx.spawn(async move |this, cx| {
            loop {
                cx.background_executor().timer(Duration::from_millis(200)).await;
                let cont = this.update(cx, |view, _cx| view.upd_downloading);
                if !matches!(cont, Ok(true)) {
                    break;
                }
                let _ = this.update(cx, |_, cx| cx.notify());
            }
        })
        .detach();
    }

    pub(crate) fn cancel_update_download(&mut self, cx: &mut Context<Self>) {
        self.upd_cancel.store(true, Ordering::Relaxed);
        cx.notify();
    }

    pub(crate) fn apply_staged_update_and_restart(&mut self, cx: &mut Context<Self>) {
        let Some(src_dir) = self.upd_staged_dir.clone() else {
            self.toast(cx, ch("更新包尚未就绪", "Update package is not ready yet"), Severity::Warning);
            return;
        };
        let (target_dir, exe_name) = match current_install_dir_and_name() {
            Ok(v) => v,
            Err(e) => {
                self.toast(cx, e, Severity::Danger);
                return;
            }
        };
        let work_root = src_dir.parent().map(Path::to_path_buf).unwrap_or_else(|| src_dir.clone());
        let backup_dir = PathBuf::from(format!("{}-backup", clean_path(&work_root)));
        let tag = self.upd_info.as_ref().map(|i| i.version.as_str()).unwrap_or("latest").to_string();
        let zip_path = std::env::temp_dir().join(format!("kafka-client-update-{}.zip", tag));

        let script_text = build_apply_script(
            std::process::id(),
            &src_dir,
            &target_dir,
            &backup_dir,
            &exe_name,
            &work_root,
            &zip_path,
            true,
        );
        let script_path = std::env::temp_dir().join("kafka-client-apply-update.ps1");
        if let Err(e) = std::fs::write(&script_path, format!("\u{FEFF}{script_text}")) {
            self.toast(cx, format!("写入更新脚本失败: {e}"), Severity::Danger);
            return;
        }
        match spawn_apply_script_detached(&script_path) {
            Ok(()) => {
                tracing::info!(target = %clean_path(&target_dir), "Restarting to apply update");
                cx.quit();
            }
            Err(e) => {
                self.toast(cx, e, Severity::Danger);
            }
        }
    }

    pub(crate) fn open_release_page(&self) {
        let url = self.upd_info.as_ref().map(|i| i.html_url.clone()).unwrap_or_else(|| format!("https://github.com/{GITHUB_REPO}/releases/latest"));
        let _ = open::that(&url);
    }
}

fn short_text_e(s: &str) -> String {
    s.chars().take(120).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn semver_tuple_comparison() {
        assert!(is_newer_version("v1.0.2", "1.0.1"));
        assert!(is_newer_version("1.0.10", "1.0.9"));
        assert!(is_newer_version("2.0.0", "1.99.99"));
        assert!(!is_newer_version("1.0.1", "1.0.1"));
        assert!(!is_newer_version("v1.0.0", "1.0.1"));
        assert_eq!(parse_version("v1.2.3-rc1"), (1, 2, 3));
    }

    #[test]
    fn release_json_picks_windows_x64_zip() {
        let json = r#"{
            "tag_name": "v9.9.9",
            "html_url": "https://github.com/o/r/releases/tag/v9.9.9",
            "draft": false,
            "prerelease": false,
            "body": "notes",
            "assets": [
                {"name": "other.zip", "size": 10, "browser_download_url": "https://example/other.zip"},
                {"name": "kafka-client-v9.9.9-windows-x64.zip", "size": 12345, "browser_download_url": "https://example/win.zip"}
            ]
        }"#;
        let info = parse_release_json(json).unwrap();
        assert_eq!(info.version, "9.9.9");
        assert_eq!(info.asset_url.as_deref(), Some("https://example/win.zip"));
        assert_eq!(info.asset_size, 12345);
        assert!(is_newer_version(&info.version, CURRENT_VERSION) || info.version == CURRENT_VERSION);
    }

    #[cfg(target_os = "windows")]
    #[test]
    fn apply_script_replaces_files_and_backs_up() {
        use std::process::{Command, Stdio};
        use std::os::windows::process::CommandExt;
        const CREATE_NO_WINDOW: u32 = 0x0800_0000;

        let base = std::env::temp_dir().join(format!("kupd-script-test-{}", std::process::id()));
        if base.exists() {
            std::fs::remove_dir_all(&base).ok();
        }
        let target = base.join("install");
        let work = base.join("staging");
        let backup = base.join("staging-backup");
        std::fs::create_dir_all(&target).unwrap();
        std::fs::create_dir_all(&work.join("pkg")).unwrap();
        std::fs::write(target.join("dummy-app.exe"), b"OLD_EXE").unwrap();
        std::fs::write(target.join("keep-user.txt"), b"USER_DATA").unwrap();
        std::fs::write(work.join("pkg").join("dummy-app.exe"), b"NEW_EXE").unwrap();
        std::fs::write(work.join("pkg").join("extra.txt"), b"NEW_RES").unwrap();

        // Non-existent PID makes wait loop exit immediately
        let script = build_apply_script(999_999_999, &work.join("pkg"), &target, &backup, "dummy-app.exe", &work, &base.join("dummy.zip"), false);
        let script_path = base.join("apply.ps1");
        std::fs::write(&script_path, format!("\u{FEFF}{script}")).unwrap();

        let st = Command::new("powershell")
            .arg("-NoProfile").arg("-NonInteractive").arg("-ExecutionPolicy").arg("Bypass")
            .arg("-File").arg(&script_path)
            .creation_flags(CREATE_NO_WINDOW)
            .stdin(Stdio::null()).stdout(Stdio::null()).stderr(Stdio::null())
            .status()
            .unwrap();
        assert!(st.success());
        assert_eq!(std::fs::read(target.join("dummy-app.exe")).unwrap(), b"NEW_EXE");
        assert_eq!(std::fs::read(target.join("extra.txt")).unwrap(), b"NEW_RES");
        assert_eq!(std::fs::read(target.join("keep-user.txt")).unwrap(), b"USER_DATA");
        assert!(!backup.exists(), "backup cleaned after success");
        assert!(!work.exists(), "staging cleaned after success");
        std::fs::remove_dir_all(&base).ok();
    }
}
