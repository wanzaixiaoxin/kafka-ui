use ely_core::buttons::{Button, ButtonVariant};
use ely_core::forms::{Choice, Input, Select};
use ely_core::primitives::{IconName, Severity};
use ely_core::theme::ActiveTheme;
use gpui::{AnyElement, Context, Entity, IntoElement, ParentElement, Styled, div, px};

use kafka_core::kafka::export_service::{ExportOptions, ExportProgress};

use crate::app::KafkaApp;
use crate::i18n::ch;
use crate::pages::topic_detail::{opt_i64, read_text};
use crate::ui_helpers::{labeled_field, muted_hint, section_card};
use super::{page_scroll, page_title};

fn topic_picker(entity: &Entity<ely_core::forms::TextInput>, topics: &[kafka_core::kafka::topic_service::TopicInfo]) -> Option<gpui::Div> {
    if topics.is_empty() {
        return None;
    }
    let target = entity.clone();
    let choices: Vec<Choice> = topics.iter().take(500).map(|t| Choice::new(t.topic.clone(), t.topic.clone())).collect();
    Some(
        div().w(px(250.0)).child(
            Select::new("ex-topic-pick", choices)
                .placeholder(ch("从已有 Topic 选择…", "Pick a topic..."))
                .on_change(move |val, _, cx| {
                    let val_s: String = val.to_string();
                    target.update(cx, |t, cx| t.set_text(val_s, cx));
                }),
        ),
    )
}

fn progress_view(p: Option<&ExportProgress>, _running: bool, cx: &gpui::App) -> gpui::Div {
    let colors = &cx.theme().colors;
    let (status_text, pct, current, total, detail) = match p {
        Some(pr) => {
            let st = match pr.status.as_str() {
                "running" => ch("进行中", "Running"),
                "completed" => ch("已完成", "Completed"),
                "cancelled" => ch("已取消", "Cancelled"),
                _ => ch("出错", "Error"),
            };
            (st, pr.percent, pr.current, pr.total, pr.error.clone().unwrap_or_default())
        }
        None => (ch("空闲", "Idle"), 0.0, 0, 0, String::new()),
    };
    let width = (360.0 * (pct.clamp(0.0, 100.0) as f32) / 100.0).max(0.0);

    div()
        .flex()
        .flex_col()
        .gap_2()
        .child(
            div()
                .text_size(px(13.0))
                .child(format!("{status_text} · {current} / {total}（{pct:.1}%）")),
        )
        .child(
            div()
                .w(px(360.0))
                .h(px(8.0))
                .rounded_full()
                .bg(colors.sunken)
                .child(div().h_full().w(px(width)).rounded_full().bg(colors.accent)),
        )
        .children((!detail.is_empty()).then(|| div().text_size(px(12.0)).text_color(colors.danger).child(detail)))
}

pub fn render(app: &KafkaApp, cx: &mut Context<KafkaApp>) -> AnyElement {
    let view = cx.entity();

    let v_browse_save = view.clone();
    let v_exp_start = view.clone();
    let v_exp_cancel = view.clone();

    let exp_fmt = Select::new("ex-format", [
        Choice::new("jsonl", "JSON Lines (.jsonl)"),
        Choice::new("csv", "CSV (.csv)"),
    ])
    .selected(app.ex_format.clone())
    .size(ely_core::theme::ControlSize::Sm)
    .on_change({
        let v = view.clone();
        move |val, _, cx| v.update(cx, |v, cx| { v.ex_format = val.to_string(); cx.notify(); })
    });

    let start_sel = Select::new("ex-start-mode", [
        Choice::new("latest", ch("最新 N 条（默认）", "Latest N (default)")),
        Choice::new("earliest", ch("从最早保留位点开始", "From log start offset")),
        Choice::new("offset", ch("从指定起始 Offset", "From specific offset")),
    ])
    .selected(app.ex_start_mode.clone())
    .size(ely_core::theme::ControlSize::Sm)
    .on_change({
        let v = view.clone();
        move |val, _, cx| v.update(cx, |v, cx| { v.ex_start_mode = val.to_string(); cx.notify(); })
    });

    let export_card = div()
        .flex()
        .flex_col()
        .gap_3()
        .child(
            div()
                .flex()
                .items_end()
                .gap_3()
                .child(div().flex_1().child(labeled_field(ch("导出 Topic *", "Export Topic *"), Input::new(&app.ex_topic), cx)))
                .children(topic_picker(&app.ex_topic, &app.topics))
                .child(div().w(px(210.0)).child(labeled_field(ch("导出格式", "Format"), exp_fmt, cx)))
                .child(div().w(px(160.0)).child(labeled_field(ch("最大条数", "Max Count"), Input::new(&app.ex_max), cx))),
        )
        .child(
            div()
                .flex()
                .flex_wrap()
                .items_end()
                .gap_3()
                .child(div().w(px(230.0)).child(labeled_field(ch("起始位置", "Start Position"), start_sel, cx)))
                .children(if app.ex_start_mode == "offset" {
                    Some(div().w(px(200.0)).child(labeled_field(ch("起始 Offset", "Start Offset"), Input::new(&app.ex_start_offset), cx)))
                } else {
                    None
                }),
        )
        .child(
            div()
                .flex()
                .flex_wrap()
                .items_end()
                .gap_2()
                .child(div().flex_1().min_w(px(260.)).child(labeled_field(ch("保存文件路径", "Save File Path"), Input::new(&app.ex_path), cx)))
                .child(Button::new("ex-browse", ch("浏览…", "Browse...")).on_click(move |_, _, cx| {
                    v_browse_save.update(cx, |v, cx| {
                        let default_name = format!("export.{}", v.ex_format);
                        v.prompt_save_path(cx, &default_name, |v, path_str, cx| {
                            v.set_input(&v.ex_path, &path_str, cx);
                        });
                    });
                })),
        )
        .child(
            div()
                .flex()
                .items_center()
                .gap_2()
                .child(Button::new("ex-start", ch("开始导出", "Start Export")).icon(IconName::Download).primary().disabled(app.ex_running).on_click(move |_, _, cx| {
                    v_exp_start.update(cx, |v, cx| {
                        let topic = read_text(&v.ex_topic, cx).trim().to_string();
                        let path = read_text(&v.ex_path, cx).trim().to_string();
                        let max_count_raw = opt_i64(&read_text(&v.ex_max, cx)).unwrap_or(0);
                        if topic.is_empty() || path.is_empty() || max_count_raw <= 0 {
                            v.toast(cx, ch("请完整填写 Topic、保存路径和有效的导出条数", "Fill topic, save path and valid count"), Severity::Warning);
                            return;
                        }
                        let mode = v.ex_start_mode.clone();
                        let start_off = if mode == "offset" {
                            let t = read_text(&v.ex_start_offset, cx).trim().to_string();
                            if t.parse::<i64>().is_err() {
                                v.toast(cx, ch("请填写有效的起始 Offset 整数", "Enter a valid start offset integer"), Severity::Warning);
                                return;
                            }
                            Some(t)
                        } else {
                            None
                        };
                        let opts = ExportOptions {
                            topic,
                            partition: None,
                            offset_start: start_off,
                            offset_end: None,
                            max_count: max_count_raw.clamp(1, 200_000) as u32,
                            from_beginning: Some(mode == "earliest"),
                            format: v.ex_format.clone(),
                            save_path: path,
                        };
                        let Some(cid) = v.active_conn_id.clone() else {
                            v.ex_running = false;
                            v.toast(cx, ch("请先选择激活的连接", "Select an active connection first"), Severity::Warning);
                            return;
                        };
                        v.ex_running = true;
                        v.ex_progress = None;
                        let tag = v.window_token.clone();
                        let token_check = tag.clone();
                        let core = v.core.clone();
                        v.spawn_bg(cx, async move { core.start_export(&cid, &tag, opts).await }, move |view, res, cx| {
                            if view.window_token != token_check {
                                return;
                            }
                            if let Err(e) = res {
                                view.ex_running = false;
                                view.toast(cx, e, Severity::Danger);
                            }
                            cx.notify();
                        });
                    });
                }))
                .child(Button::new("ex-cancel", ch("取消导出", "Cancel")).variant(ButtonVariant::Danger).disabled(!app.ex_running).on_click(move |_, _, cx| {
                    v_exp_cancel.update(cx, |v, _cx| {
                        let core = v.core.clone();
                        let h = v.rt.clone();
                        let tag = v.window_token.clone();
                        h.spawn(async move { core.cancel_export(&tag).await; });
                    });
                })),
        )
        .child(progress_view(app.ex_progress.as_ref(), app.ex_running, cx));

    let mut root = div().flex().flex_col().gap_3();
    root = root.child(page_title(ch("消息导出", "Message Export")).child(muted_hint(ch("将 Topic 中的消息导出为 JSONL 或 CSV 文件，支持导出过程中取消；二进制字段以 valueBase64 保留", "Export topic messages to JSONL or CSV with cancellable progress"), cx)));
    root = root.child(section_card(ch("导出条件", "Export Options"), export_card, cx));
    root = root.child(muted_hint(ch("提示：如需按指定分区或 Offset 范围导出，可在 Topic 详情的「消息浏览」中设置条件查询后点击「导出本次结果」。", "Tip: for specific partition or offset ranges, use Topic Details -> Messages -> Export."), cx));

    page_scroll("export-scroll", root).into_any_element()
}
