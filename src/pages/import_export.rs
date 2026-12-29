use crate::i18n::{ch, tr};
use ely_core::buttons::{Button, ButtonVariant};
use ely_core::forms::{Choice, Input, Select};
use ely_core::primitives::{IconName, Severity};
use ely_core::theme::ActiveTheme;
use gpui::{AnyElement, Context, IntoElement, ParentElement, Styled, div, px};

use kafka_core::kafka::import_export_service::{ExportOptions, ImportOptions};
use kafka_core::kafka::import_export_service::ImportExportProgress;

use crate::app::KafkaApp;
use crate::pages::topic_detail::{opt_i32, opt_i64, read_text};
use crate::ui_helpers::{labeled_field, muted_hint, section_card};
use super::{page_scroll, page_title};

fn progress_view(p: Option<&ImportExportProgress>, running: bool, label: &str, cx: &gpui::App) -> gpui::Div {
    let colors = &cx.theme().colors;
    let (status_text, pct, current, total, detail) = match p {
        Some(pr) => {
            let st = match pr.status.as_str() {
                "running" => "进行中",
                "completed" => "已完成",
                "cancelled" => "已取消",
                _ => "出错",
            };
            let extra = match (pr.success_count, pr.error_count) {
                (Some(s), Some(e)) => format!("（成功 {}，失败 {}）", s, e),
                _ => String::new(),
            };
            (st, pr.percent, pr.current, pr.total, format!("{}{}", pr.error.clone().unwrap_or_default(), extra))
        }
        None => ("空闲", 0.0, 0, 0, String::new()),
    };
    let width = (360.0 * (pct.clamp(0.0, 100.0) as f32) / 100.0).max(0.0);

    div()
        .flex()
        .flex_col()
        .gap_2()
        .child(
            div()
                .flex()
                .items_center()
                .gap_3()
                .child(muted_hint(label, cx))
                .child(div().font_weight(gpui::FontWeight::MEDIUM).child(format!("{status_text} · {current} / {total}（{pct:.1}%）")))
                .children(running.then(|| muted_hint("任务运行中…", cx))),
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
    let v_browse_open = view.clone();
    let v_imp_start = view.clone();
    let v_imp_cancel = view.clone();

    let exp_fmt = Select::new("ex-format", [Choice::new("jsonl", "JSON Lines (.jsonl)"), Choice::new("csv", "CSV (.csv)")])
        .selected(app.ex_format.clone())
        .on_change({
            let v = view.clone();
            move |val, _, cx| v.update(cx, |v, cx| { v.ex_format = val.to_string(); cx.notify(); })
        });

    let im_fmt = Select::new("im-format", [Choice::new("jsonl", "JSON Lines (.jsonl)"), Choice::new("csv", "CSV (.csv)")])
        .selected(app.im_format.clone())
        .on_change({
            let v = view.clone();
            move |val, _, cx| v.update(cx, |v, cx| { v.im_format = val.to_string(); cx.notify(); })
        });

    let export_card = div()
        .flex()
        .flex_col()
        .gap_3()
        .child(
            div()
                .flex()
                .flex_wrap()
                .gap_3()
                .child(div().flex_1().min_w(px(220.)).child(labeled_field(tr("导出 Topic *"), Input::new(&app.ex_topic), cx)))
                .child(div().w(px(150.0)).child(labeled_field(tr("分区号（可选）"), Input::new(&app.ex_partition), cx)))
                .child(div().w(px(170.0)).child(labeled_field(tr("起始 Offset"), Input::new(&app.ex_start), cx)))
                .child(div().w(px(170.0)).child(labeled_field(tr("结束 Offset"), Input::new(&app.ex_end), cx)))
                .child(div().w(px(140.0)).child(labeled_field("最大条数", Input::new(&app.ex_max), cx)))
                .child(div().w(px(200.0)).child(labeled_field(tr("导出格式"), exp_fmt, cx))),
        )
        .child(
            div()
                .flex()
                .items_end()
                .gap_2()
                .child(div().flex_1().child(labeled_field(tr("保存文件路径"), Input::new(&app.ex_path), cx)))
                .child(Button::new("ex-browse", tr("浏览…")).on_click(move |_, _, cx| {
                    let default_name = format!("export.{}", v_browse_save.read(cx).ex_format);
                    if let Some(path) = rfd::FileDialog::new().set_file_name(&default_name).save_file() {
                        v_browse_save.update(cx, |v, cx| {
                            v.set_input(&v.ex_path, &path.to_string_lossy(), cx);
                        });
                    }
                }))
                .child(Button::new("ex-start", tr("开始导出")).icon(IconName::Download).primary().disabled(app.ex_running).on_click(move |_, _, cx| {
                    v_exp_start.update(cx, |v, cx| {
                        let topic = read_text(&v.ex_topic, cx).trim().to_string();
                        let path = read_text(&v.ex_path, cx).trim().to_string();
                        let max_count = opt_i64(&read_text(&v.ex_max, cx)).unwrap_or(0);
                        if topic.is_empty() || path.is_empty() || max_count <= 0 {
                            v.toast(cx, "请完整填写 Topic、保存路径和有效的导出条数", Severity::Warning);
                            return;
                        }
                        let opts = ExportOptions {
                            topic,
                            partition: opt_i32(&read_text(&v.ex_partition, cx)),
                            offset_start: if v.ex_start.read(cx).text().trim().is_empty() { None } else { Some(read_text(&v.ex_start, cx)) },
                            offset_end: if v.ex_end.read(cx).text().trim().is_empty() { None } else { Some(read_text(&v.ex_end, cx)) },
                            max_count: max_count as u32,
                            format: v.ex_format.clone(),
                            save_path: path,
                        };
                        v.ex_running = true;
                        v.ex_progress = None;
                        let core = v.core.clone();
                        v.spawn_bg(cx, async move { core.start_export(opts).await }, |view, res, cx| {
                            if let Err(e) = res {
                                view.ex_running = false;
                                view.toast(cx, e, Severity::Danger);
                            }
                            cx.notify();
                        });
                    });
                }))
                .child(Button::new("ex-cancel", tr("取消导出")).variant(ButtonVariant::Danger).disabled(!app.ex_running).on_click(move |_, _, cx| {
                    let core = v_exp_cancel.read(cx).core.clone();
                    let h = v_exp_cancel.read(cx).rt.clone();
                    h.spawn(async move { core.cancel_export().await; });
                })),
        )
        .child(progress_view(app.ex_progress.as_ref(), app.ex_running, tr("导出进度"), cx));

    let import_card = div()
        .flex()
        .flex_col()
        .gap_3()
        .child(
            div()
                .flex()
                .flex_wrap()
                .gap_3()
                .child(div().flex_1().min_w(px(220.)).child(labeled_field(tr("导入目标 Topic *"), Input::new(&app.im_topic), cx)))
                .child(div().w(px(200.0)).child(labeled_field(tr("文件格式"), im_fmt, cx)))
                .child(div().w(px(220.0)).child(labeled_field(tr("CSV 指定 Key 列（可选）"), Input::new(&app.im_key_field), cx))),
        )
        .child(
            div()
                .flex()
                .items_end()
                .gap_2()
                .child(div().flex_1().child(labeled_field("数据文件路径（JSONL 每行一个 JSON，CSV 含 value 列）", Input::new(&app.im_path), cx)))
                .child(Button::new("im-browse", tr("选择文件…")).on_click(move |_, _, cx| {
                    if let Some(path) = rfd::FileDialog::new().add_filter("消息文件", &["jsonl", "csv", "json", "txt"]).pick_file() {
                        v_browse_open.update(cx, |v, cx| {
                            v.set_input(&v.im_path, &path.to_string_lossy(), cx);
                        });
                    }
                }))
                .child(Button::new("im-start", tr("开始导入")).icon(IconName::Upload).primary().disabled(app.im_running || app.is_active_read_only()).on_click(move |_, _, cx| {
                    v_imp_start.update(cx, |v, cx| {
                        let topic = read_text(&v.im_topic, cx).trim().to_string();
                        let path = read_text(&v.im_path, cx).trim().to_string();
                        if topic.is_empty() || path.is_empty() {
                            v.toast(cx, "请完整填写导入 Topic 和文件路径", Severity::Warning);
                            return;
                        }
                        let kf = read_text(&v.im_key_field, cx).trim().to_string();
                        let opts = ImportOptions {
                            topic,
                            file_path: path,
                            format: v.im_format.clone(),
                            key_field: if kf.is_empty() { None } else { Some(kf) },
                        };
                        v.im_running = true;
                        v.im_progress = None;
                        let core = v.core.clone();
                        v.spawn_bg(cx, async move { core.start_import(opts).await }, |view, res, cx| {
                            if let Err(e) = res {
                                view.im_running = false;
                                view.toast(cx, e, Severity::Danger);
                            }
                            cx.notify();
                        });
                    });
                }))
                .child(Button::new("im-cancel", tr("取消导入")).variant(ButtonVariant::Danger).disabled(!app.im_running).on_click(move |_, _, cx| {
                    let core = v_imp_cancel.read(cx).core.clone();
                    let h = v_imp_cancel.read(cx).rt.clone();
                    h.spawn(async move { core.cancel_import().await; });
                })),
        )
        .child(if app.is_active_read_only() { muted_hint(ch("只读保护已开启：当前连接仅允许导出和浏览，禁止导入。", "Read-only guard is on: import is disabled."), cx) } else { div() })
        .child(progress_view(app.im_progress.as_ref(), app.im_running, "导入进度（current 为已处理行数）", cx));

    let mut root = div().flex().flex_col().gap_3();
    root = root.child(page_title("消息批量导入 / 导出").child(muted_hint("支持 JSONL 与 CSV 格式，支持取消正在进行的任务；二进制字段以 valueBase64 保留", cx)));
    root = root.child(section_card(tr("批量导出消息"), export_card, cx));
    root = root.child(section_card(tr("批量导入消息"), import_card, cx));

    page_scroll("io-scroll", root).into_any_element()
}
