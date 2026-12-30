use crate::i18n::ch;
use ely_core::buttons::Button;
use ely_core::data_display::{Badge, Tone};
use ely_core::forms::{Choice, Input, Select};
use ely_core::primitives::Severity;
use ely_core::tables::Table;
use ely_core::theme::ActiveTheme;
use gpui::{AnyElement, Context, IntoElement, ParentElement, Styled, div, px};

use crate::app::KafkaApp;
use crate::ui_helpers::{fmt_ts, labeled_field, muted_hint, section_card, short_text};
use super::{page_scroll, page_title};

fn lvl_rank(lvl: &str) -> u8 {
    match lvl {
        "error" | "fatal" => 4,
        "warn" | "warning" => 3,
        "info" => 2,
        "debug" => 1,
        _ => 0,
    }
}

pub fn render(app: &KafkaApp, cx: &mut Context<KafkaApp>) -> AnyElement {
    let view = cx.entity();
    let threshold = match app.log_level_filter.as_str() {
        "error" => 4,
        "warn" => 3,
        "info" => 2,
        "debug" => 1,
        _ => 0,
    };
    let kw = app.log_keyword_text.to_lowercase();
    let filtered: Vec<_> = app.logs.iter().filter(|e| {
        lvl_rank(&e.level) >= threshold && (kw.is_empty() || e.message.to_lowercase().contains(&kw))
    }).collect();

    let error_total = app.logs.iter().filter(|e| lvl_rank(&e.level) >= 4).count();
    let warn_total = app.logs.iter().filter(|e| lvl_rank(&e.level) == 3).count();

    let level_choices = vec![
        Choice::new("all", ch("全部级别", "All levels")),
        Choice::new("info", ch("Info 及以上", "Info and above")),
        Choice::new("warn", ch("Warn 及以上", "Warn and above")),
        Choice::new("error", ch("仅 Error", "Error only")),
    ];
    let level_sel = Select::new("logs-page-level", level_choices)
        .selected(app.log_level_filter.clone())
        .on_change({
            let v = view.clone();
            move |val, _, cx| v.update(cx, |v, cx| { v.log_level_filter = val.to_string(); cx.notify(); })
        });

    let copy_text = filtered.iter().map(|e| format!("{} [{}] {}", fmt_ts(e.timestamp), e.level.to_uppercase(), e.message)).collect::<Vec<_>>().join("\n");

    let stat_box = |label: &str, n: usize, tone: Tone, cx: &gpui::App| {
        let colors = &cx.theme().colors;
        div()
            .flex_1()
            .flex()
            .items_center()
            .justify_between()
            .px_4()
            .py_3()
            .rounded_lg()
            .border_1()
            .border_color(colors.border)
            .bg(colors.surface)
            .child(div().text_color(colors.fg_muted).child(label.to_string()))
            .child(div().flex().items_center().child(Badge::new(n.to_string()).tone(tone)))
    };

    let stats = div()
        .flex()
        .gap_3()
        .child(stat_box(ch("日志总数", "Total Logs"), app.logs.len(), Tone::Info, cx))
        .child(stat_box("Error", error_total, if error_total > 0 { Tone::Danger } else { Tone::Success }, cx))
        .child(stat_box("Warn", warn_total, Tone::Warning, cx))
        .child(stat_box(ch("当前筛选显示", "Filtered Shown"), filtered.len().min(500), Tone::Accent, cx));

    let filters = div()
        .flex()
        .flex_wrap()
        .items_end()
        .gap_3()
        .child(div().w(px(220.0)).child(labeled_field(ch("级别过滤", "Level Filter"), level_sel, cx)))
        .child(div().flex_1().min_w(px(260.)).child(labeled_field(ch("关键词搜索", "Keyword Filter"), Input::new(&app.log_keyword), cx)))
        .child(Button::new("logs-refresh", ch("重新加载", "Reload")).on_click({
            let v = view.clone();
            move |_, _, cx| v.update(cx, |v, cx| { v.logs = v.core.log_service.get_logs(); cx.notify(); })
        }))
        .child(Button::new("logs-copy", ch("复制筛选结果", "Copy Filtered")).on_click({
            let text = copy_text.clone();
            let v = view.clone();
            move |_, _, cx| {
                cx.write_to_clipboard(gpui::ClipboardItem::new_string(text.clone()));
                v.update(cx, |v, cx| v.toast(cx, ch("日志已复制到剪贴板", "Logs copied to clipboard"), Severity::Success));
            }
        }))
        .child(Button::new("logs-export", ch("导出为文件…", "Export to File...")).on_click({
            let text = copy_text.clone();
            let v = view.clone();
            move |_, _, cx| {
                let text_c = text.clone();
                v.update(cx, |v, cx| {
                    let text_in = text_c.clone();
                    v.prompt_save_path(cx, "kafka-logs.log", move |v, path_str, cx| {
                        let content = text_in.clone();
                        v.spawn_bg(
                            cx,
                            async move {
                                tokio::task::spawn_blocking(move || std::fs::write(&path_str, content.as_bytes()).map_err(|e| e.to_string()))
                                    .await
                                    .map_err(|e| e.to_string())?
                            },
                            move |view, res, cx| {
                                match res {
                                    Ok(()) => view.toast(cx, ch("日志文件已导出", "Log file exported"), Severity::Success),
                                    Err(e) => view.toast(cx, format!("{e}"), Severity::Danger),
                                }
                            },
                        );
                    });
                });
            }
        }))
        .child(Button::new("logs-clear-all", ch("清空显示与缓存", "Clear Logs")).on_click({
            let v = view.clone();
            move |_, _, cx| v.update(cx, |v, cx| {
                v.core.log_service.clear();
                v.logs.clear();
                v.pending_logs.clear();
                v.error_badge_count = 0;
                cx.notify();
            })
        }))
        .child(Button::new("logs-open-dir", ch("打开日志目录", "Open Log Folder")).on_click({
            let dir = app.core.data_dir.clone();
            move |_, _, _| { let _ = std::process::Command::new("explorer").arg(&dir).spawn(); }
        }));

    let mut table = Table::new([ch("时间", "Time"), ch("级别", "Level"), ch("内容", "Message")]);
    for e in filtered.iter().rev().take(500) {
        let tone = match e.level.as_str() {
            "error" | "fatal" => Tone::Danger,
            "warn" => Tone::Warning,
            "info" => Tone::Info,
            _ => Tone::Neutral,
        };
        table = table.row([
            div().w(px(140.0)).child(fmt_ts(e.timestamp)).into_any_element(),
            div().flex().items_center().child(Badge::new(e.level.to_uppercase()).tone(tone)).into_any_element(),
            div().font_family(cx.theme().mono_family.clone()).child(short_text(&e.message, 160)).into_any_element(),
        ]);
    }

    let mut root = div().flex().flex_col().gap_3();
    root = root.child(
        div()
            .flex()
            .items_center()
            .justify_between()
            .child(page_title(ch("运行日志", "Runtime Logs")).child(muted_hint(ch("实时展示应用运行与业务操作日志，可用于排查问题或附加到反馈报告", "Live application and operation logs for troubleshooting and feedback reports"), cx)))
            .child(Button::new("logs-back-home", ch("← 返回", "← Back")).on_click({
                let v = view.clone();
                move |_, _, cx| v.update(cx, |v, cx| { v.go_back(cx); })
            })),
    );
    root = root.child(stats);
    root = root.child(section_card(ch("筛选与导出", "Filter & Export"), filters, cx));
    root = root.child(
        section_card(
            ch("日志列表（最新在前，最多显示 500 条）", "Logs (newest first, up to 500 rows)"),
            crate::ui_helpers::table_scroll("logs-page-table", table),
            cx,
        ),
    );

    page_scroll("logs-page-scroll", root).into_any_element()
}
