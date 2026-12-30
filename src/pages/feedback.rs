use crate::i18n::{ch, tr};
use ely_core::buttons::{Button, ButtonVariant};
use ely_core::forms::{Choice, Input, Select, Switch};
use ely_core::primitives::{IconName, Severity};
use ely_core::theme::ActiveTheme;
use gpui::{AnyElement, Context, IntoElement, ParentElement, Styled, div, px};

use crate::app::KafkaApp;
use crate::feedback::{
    DEFAULT_GITHUB_REPO, build_issue_markdown, build_new_issue_url, collect_logs,
    save_log_report, submit_github_issue,
};
use crate::pages::topic_detail::{read_text};
use crate::ui_helpers::{labeled_field, muted_hint, section_card, short_text};
use super::{page_scroll, page_title};

pub fn render(app: &KafkaApp, cx: &mut Context<KafkaApp>) -> AnyElement {
    let view = cx.entity();

    let kind_choices = vec![
        Choice::new("bug", ch("Bug 缺陷反馈", "Bug Report")),
        Choice::new("feature", ch("新功能建议", "Feature Request")),
        Choice::new("question", ch("使用咨询 / 其他", "Question / Other")),
    ];
    let kind_sel = Select::new("fb-kind", kind_choices)
        .selected(app.fb_kind.clone())
        .on_change({
            let v = view.clone();
            move |val, _, cx| v.update(cx, |v, cx| { v.fb_kind = val.to_string(); cx.notify(); })
        });

    let level_choices = vec![
        Choice::new("error", ch("仅 Error 及以上", "Error and above")),
        Choice::new("warn", ch("Warn 及以上", "Warn and above")),
        Choice::new("info", ch("Info 及以上", "Info and above")),
        Choice::new("debug", ch("Debug 及以上", "Debug and above")),
    ];
    let level_sel = Select::new("fb-log-level", level_choices)
        .selected(app.fb_log_level.clone())
        .on_change({
            let v = view.clone();
            move |val, _, cx| v.update(cx, |v, cx| { v.fb_log_level = val.to_string(); cx.notify(); })
        });


    let form_card = div()
        .flex()
        .flex_col()
        .gap_3()
        .child(
            div()
                .flex()
                .flex_wrap()
                .gap_3()
                .child(div().w(px(260.0)).child(labeled_field(ch("反馈类型", "Feedback Type"), kind_sel, cx)))
                .child(
                    div().flex_1().min_w(px(280.)).child(labeled_field(
                        ch("GitHub 目标仓库（owner/repo）", "GitHub Repository (owner/repo)"),
                        Input::new(&app.fb_repo),
                        cx,
                    )),
                ),
        )
        .child(labeled_field(ch("Issue 标题 *", "Issue Title *"), Input::new(&app.fb_title), cx))
        .child(labeled_field(ch("问题描述 / 复现步骤 / 期望行为", "Description / Steps to Reproduce / Expected Behavior"), Input::new(&app.fb_desc), cx));

    let logs_card = div()
        .flex()
        .flex_col()
        .gap_3()
        .child(
            div()
                .flex()
                .flex_wrap()
                .items_center()
                .gap_4()
                .child({
                    let v = view.clone();
                    Switch::new("fb-inc-logs", app.fb_include_logs).label(ch("附带运行日志", "Attach runtime logs")).on_change(move |on, _, cx| {
                        v.update(cx, |v, cx| { v.fb_include_logs = on; cx.notify(); });
                    })
                })
                .child(div().w(px(220.0)).child(labeled_field(ch("日志最低级别", "Minimum Log Level"), level_sel, cx)))
                .child(div().w(px(180.0)).child(labeled_field(ch("最多附带行数", "Max Log Lines"), Input::new(&app.fb_log_max_lines), cx))),
        )
        .child(muted_hint(
            ch(
                "隐私保护：自动正则脱敏 password / token / GitHub Token（ghp_ 等）字段。由于 GitHub 官方 API 不支持直接向 Issue 正文上传附件，反馈会将摘要日志折叠嵌入正文，同时在本地保存完整日志报告供手动拖拽上传。",
                "Privacy: passwords and tokens (password=, ghp_, github_pat_) are automatically redacted. GitHub's public API cannot upload file attachments to issue bodies, so summary logs are embedded in a collapsible section and a full log report is saved locally for drag-and-drop upload.",
            ),
            cx,
        ));

    let v_browser = view.clone();
    let v_save_log = view.clone();

    let submit_card = div()
        .flex()
        .flex_col()
        .gap_4()
        .child(
            div()
                .flex()
                .flex_col()
                .gap_2()
                .child(div().font_weight(gpui::FontWeight::SEMIBOLD).child(ch("方式一：浏览器提交（推荐，无需 Token）", "Option 1: Browser Submission (Recommended, no token needed)")))
                .child(muted_hint(
                    ch(
                        "自动保存完整日志报告到本地，并在默认浏览器中打开预填好标题与正文的 GitHub New Issue 页面（需浏览器已登录 GitHub，确认后点击 Submit 提交；可将本地日志文件拖进 Issue 编辑器作为附件）。",
                        "Saves logs locally and opens a pre-filled GitHub issue page in your browser (requires GitHub login). Drag the saved log file into attachments if needed.",
                    ),
                    cx,
                ))
                .child(
                    div()
                        .flex()
                        .flex_wrap()
                        .gap_2()
                        .child(Button::new("fb-open-browser", ch("生成日志并在浏览器中打开", "Generate Logs & Open in Browser")).primary().icon(IconName::ExternalLink).on_click(move |_, _, cx| {
                            v_browser.update(cx, |v, cx| {
                                let title = read_text(&v.fb_title, cx).trim().to_string();
                                if title.is_empty() {
                                    v.toast(cx, ch("请填写 Issue 标题", "Please enter an issue title"), Severity::Warning);
                                    return;
                                }
                                let desc = read_text(&v.fb_desc, cx);
                                let repo = {
                                    let r = read_text(&v.fb_repo, cx);
                                    if r.trim().is_empty() { DEFAULT_GITHUB_REPO.to_string() } else { r.trim().to_string() }
                                };
                                let logs = if v.fb_include_logs {
                                    let max_lines = read_text(&v.fb_log_max_lines, cx).trim().parse::<usize>().unwrap_or(500).min(5000);
                                    collect_logs(&v.core, &v.fb_log_level, max_lines)
                                } else {
                                    String::new()
                                };

                                let log_path = v.core.data_dir.join("feedback-logs.log");
                                let saved_ok = save_log_report(&log_path, &logs).is_ok();
                                if saved_ok {
                                    v.fb_saved_log_path = Some(log_path.to_string_lossy().to_string());
                                }

                                let kind_label = match v.fb_kind.as_str() {
                                    "feature" => "Feature Request",
                                    "question" => "Question",
                                    _ => "Bug Report",
                                };
                                let label = match v.fb_kind.as_str() {
                                    "feature" => "enhancement",
                                    "question" => "question",
                                    _ => "bug",
                                };

                                let mut body = build_issue_markdown(kind_label, &desc, &logs, 5000);
                                let mut url = build_new_issue_url(&repo, &title, &body, label);
                                if url.len() > 14000 {
                                    body = build_issue_markdown(kind_label, &desc, &logs, 1500);
                                    url = build_new_issue_url(&repo, &title, &body, label);
                                }

                                tracing::info!(repo = %repo, "Opening GitHub new issue page in browser");
                                match open::that(&url) {
                                    Ok(()) => {
                                        v.toast(
                                            cx,
                                            if saved_ok {
                                                format!("{} ({})", ch("已在浏览器打开 Issue 页面", "Opened issue page in browser"), log_path.display())
                                            } else {
                                                ch("已在浏览器打开 Issue 页面", "Opened issue page in browser").to_string()
                                            },
                                            Severity::Success,
                                        );
                                    }
                                    Err(e) => {
                                        cx.write_to_clipboard(gpui::ClipboardItem::new_string(url));
                                        v.toast(cx, format!("{}: {e}", ch("无法自动打开浏览器，链接已复制到剪贴板", "Could not open browser; URL copied to clipboard")), Severity::Warning);
                                    }
                                }
                                cx.notify();
                            });
                        }))
                        .child(Button::new("fb-save-log-only", ch("导出日志报告文件…", "Export Log Report File...")).on_click(move |_, _, cx| {
                            v_save_log.update(cx, |v, cx| {
                                let logs = collect_logs(&v.core, &v.fb_log_level, 5000);
                                v.prompt_save_path(cx, "kafka-feedback-logs.log", move |v, path_str, cx| {
                                    let content = logs.clone();
                                    let path_show = path_str.clone();
                                    v.spawn_bg(
                                        cx,
                                        async move {
                                            tokio::task::spawn_blocking(move || {
                                                save_log_report(std::path::Path::new(&path_str), &content)
                                            })
                                            .await
                                            .map_err(|e| e.to_string())?
                                        },
                                        move |view, res, cx| {
                                            match res {
                                                Ok(()) => view.toast(cx, format!("{}: {}", ch("日志报告已保存", "Log report saved"), path_show), Severity::Success),
                                                Err(e) => view.toast(cx, e, Severity::Danger),
                                            }
                                        },
                                    );
                                });
                            });
                        })),
                ),
        )
        .child(
            div().w_full().h(px(1.0)).bg(cx.theme().colors.border),
        )
        .child(
            div()
                .flex()
                .flex_col()
                .gap_2()
                .child(div().font_weight(gpui::FontWeight::SEMIBOLD).child(ch("方式二：应用内通过 GitHub API 直接创建 Issue（需 Token）", "Option 2: Submit Directly via GitHub API (Token required)")))
                .child(labeled_field(
                    ch("GitHub Token（仅本次内存使用，不写入配置）", "GitHub Token (used in memory only, never saved)"),
                    Input::new(&app.fb_token),
                    cx,
                ))
                .child(
                    div()
                        .flex()
                        .flex_wrap()
                        .items_center()
                        .gap_2()
                        .child(Button::new("fb-api-submit", ch("直接提交到 GitHub Issue", "Submit to GitHub Issues")).icon(IconName::Send).loading(app.fb_sending).disabled(app.fb_sending).on_click({
                            let v_api = view.clone();
                            move |_, _, cx| {
                                v_api.update(cx, |v, cx| {
                                    let title = read_text(&v.fb_title, cx).trim().to_string();
                                    if title.is_empty() {
                                        v.toast(cx, ch("请填写 Issue 标题", "Please enter an issue title"), Severity::Warning);
                                        return;
                                    }
                                    let token = read_text(&v.fb_token, cx);
                                    if token.trim().is_empty() {
                                        v.toast(cx, ch("请填写 GitHub Token，或使用上方方式一", "Please enter a GitHub token, or use Option 1 above"), Severity::Warning);
                                        return;
                                    }
                                    let desc = read_text(&v.fb_desc, cx);
                                    let repo = {
                                        let r = read_text(&v.fb_repo, cx);
                                        if r.trim().is_empty() { DEFAULT_GITHUB_REPO.to_string() } else { r.trim().to_string() }
                                    };
                                    let logs = if v.fb_include_logs {
                                        let max_lines = read_text(&v.fb_log_max_lines, cx).trim().parse::<usize>().unwrap_or(500).min(5000);
                                        collect_logs(&v.core, &v.fb_log_level, max_lines)
                                    } else {
                                        String::new()
                                    };
                                    let _ = save_log_report(&v.core.data_dir.join("feedback-logs.log"), &logs);

                                    let (kind_label, label) = match v.fb_kind.as_str() {
                                        "feature" => ("Feature Request", "enhancement"),
                                        "question" => ("Question", "question"),
                                        _ => ("Bug Report", "bug"),
                                    };
                                    let body = build_issue_markdown(kind_label, &desc, &logs, 45000);
                                    v.fb_sending = true;
                                    v.fb_last_issue_url = None;
                                    tracing::info!(repo = %repo, label = %label, "Submitting feedback issue to GitHub API");
                                    v.spawn_bg(cx, async move { submit_github_issue(repo, token, title, body, label.to_string()).await }, move |view, res, cx| {
                                        view.fb_sending = false;
                                        match res {
                                            Ok(url) => {
                                                tracing::info!(issue_url = %url, "GitHub issue created successfully");
                                                view.fb_last_issue_url = Some(url.clone());
                                                view.toast(cx, ch("Issue 已成功创建，正在打开…", "Issue created successfully, opening..."), Severity::Success);
                                                let _ = open::that(&url);
                                            }
                                            Err(e) => {
                                                tracing::error!(error = %e, "GitHub issue creation failed");
                                                view.notice = Some((true, e.clone()));
                                                view.toast(cx, short_text(&e, 140), Severity::Danger);
                                            }
                                        }
                                        cx.notify();
                                    });
                                });
                            }
                        }))
                        .child(if let Some(ref url) = app.fb_last_issue_url {
                            let u = url.clone();
                            Button::new("fb-open-created", short_text(url, 50)).variant(ButtonVariant::Link).on_click(move |_, _, _| {
                                let _ = open::that(&u);
                            }).into_any_element()
                        } else { div().into_any_element() }),
                )
                .child(muted_hint(ch("Token 不会持久化保存。默认仓库可在上方修改。", "Tokens are never saved to disk. Repository is editable above."), cx)),
        );


    let mut root = div().flex().flex_col().gap_3();
    root = root.child(page_title(tr("意见反馈")).child(muted_hint(ch("将问题或建议提交到 GitHub Issues，支持自动附带脱敏日志", "Submit bugs or feature ideas to GitHub Issues with optional scrubbed logs"), cx)));
    root = root.child(section_card(ch("反馈内容", "Feedback Content"), form_card, cx));
    root = root.child(section_card(ch("附加日志设置", "Log Attachment Options"), logs_card, cx));
    root = root.child(section_card(ch("提交方式", "Submission Method"), submit_card, cx));

    page_scroll("feedback-scroll", root).into_any_element()
}
