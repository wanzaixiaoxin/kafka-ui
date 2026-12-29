use crate::i18n::tr;
use ely_core::buttons::Button;
use ely_core::data_display::{Badge, Tone};
use ely_core::forms::{Choice, Input, Select, Switch};
use ely_core::primitives::{IconName, Severity};
use gpui::{AnyElement, Context, IntoElement, ParentElement, Styled, div, px};

use kafka_core::kafka::consumer_service::ConsumerOptions;

use crate::app::KafkaApp;
use crate::pages::topic_detail::{export_messages_jsonl, message_table, opt_i32, read_text};
use crate::ui_helpers::{labeled_field, muted_hint, section_card};
use super::{page_scroll, page_title};

pub fn render(app: &KafkaApp, cx: &mut Context<KafkaApp>) -> AnyElement {
    let view = cx.entity();
    let running = app.cons_consumer_id.is_some();

    let start_mode_choices = vec![
        Choice::new("latest", tr("最新消息（从当前末尾开始）")),
        Choice::new("earliest", tr("最早消息（从头开始）")),
        Choice::new("offset", tr("指定 Offset 开始")),
    ];
    let mode_select = Select::new("cons-start-mode", start_mode_choices)
        .selected(app.cons_start_mode.clone())
        .on_change({
            let v = view.clone();
            move |val, _, cx| {
                v.update(cx, |v, cx| {
                    v.cons_start_mode = val.to_string();
                    cx.notify();
                });
            }
        });

    let v_start = view.clone();
    let v_stop = view.clone();
    let v_clear = view.clone();
    let v_rc = view.clone();
    let v_export = view.clone();

    let controls = div()
        .flex()
        .flex_col()
        .gap_3()
        .child(
            div()
                .flex()
                .items_end()
                .gap_3()
                .child(div().flex_1().child(labeled_field(tr("目标 Topic *"), Input::new(&app.cons_topic), cx)))
                .children(if app.topics.is_empty() { None } else {
                    let choices: Vec<Choice> = app.topics.iter().take(500).map(|t| Choice::new(t.topic.clone(), t.topic.clone())).collect();
                    let target = app.cons_topic.clone();
                    Some(div().w(px(260.0)).child(Select::new("cons-topic-pick", choices).placeholder(tr("从已有 Topic 快速填入…")).on_change(move |val, _, cx| {
                        let val_s: String = val.to_string();
                        target.update(cx, |t, cx| t.set_text(val_s, cx));
                    })))
                }),
        )
        .child(
            div()
                .flex()
                .flex_wrap()
                .gap_3()
                .child(div().w(px(220.0)).child(labeled_field(tr("指定分区（可选，默认全部）"), Input::new(&app.cons_partition), cx)))
                .child(div().w(px(260.0)).child(labeled_field(tr("消费起始位置"), mode_select, cx)))
                .child(div().w(px(180.0)).child(labeled_field(tr("指定起始 Offset"), Input::new(&app.cons_offset), cx))),
        )
        .child(
            div()
                .flex()
                .flex_wrap()
                .items_center()
                .justify_between()
                .gap_3()
                .child(
                    div()
                        .flex()
                        .items_center()
                        .gap_4()
                        .child(Input::new(&app.cons_group).into_any_element())
                        .child(
                            Switch::new("cons-rc", app.cons_read_committed)
                                .label(tr("仅读已提交事务 (read_committed)"))
                                .on_change(move |on, _, cx| {
                                    v_rc.update(cx, |v, cx| { v.cons_read_committed = on; cx.notify(); });
                                }),
                        ),
                )
                .child(
                    div()
                        .flex()
                        .items_center()
                        .gap_2()
                        .child(Button::new("cons-start", tr("开始消费")).icon(IconName::Play).primary().disabled(running).on_click(move |_, _, cx| {
                            v_start.update(cx, |v, cx| {
                                let topic = read_text(&v.cons_topic, cx).trim().to_string();
                                if topic.is_empty() {
                                    v.toast(cx, "请输入要消费的 Topic", Severity::Warning);
                                    return;
                                }
                                let part_txt = read_text(&v.cons_partition, cx);
                                if !part_txt.trim().is_empty() && part_txt.trim().parse::<i32>().is_err() {
                                    v.toast(cx, "分区号必须是整数", Severity::Warning);
                                    return;
                                }
                                let off_txt = read_text(&v.cons_offset, cx);
                                if v.cons_start_mode == "offset" && off_txt.trim().parse::<i64>().is_err() {
                                    v.toast(cx, "选择指定 Offset 时必须填写有效的数字 Offset", Severity::Warning);
                                    return;
                                }
                                let gid_txt = read_text(&v.cons_group, cx);
                                let opts = ConsumerOptions {
                                    topic,
                                    partition: opt_i32(&part_txt),
                                    from_beginning: Some(v.cons_start_mode == "earliest"),
                                    from_offset: if v.cons_start_mode == "offset" { Some(off_txt.trim().to_string()) } else { None },
                                    group_id: if gid_txt.trim().is_empty() { None } else { Some(gid_txt.trim().to_string()) },
                                    read_committed: Some(v.cons_read_committed),
                                };
                                let core = v.core.clone();
                                v.spawn_bg(cx, async move { core.start_consumer(opts).await }, |view, res, cx| {
                                    match res {
                                        Ok(cid) => {
                                            view.cons_consumer_id = Some(cid);
                                            view.cons_messages.clear();
                                            view.pending_live.clear();
                                            view.cons_total = 0;
                                            view.toast(cx, "实时消费已启动", Severity::Success);
                                        }
                                        Err(e) => {
                                            view.toast(cx, e, Severity::Danger);
                                        }
                                    }
                                    cx.notify();
                                });
                            });
                        }))
                        .child(Button::new("cons-stop", tr("停止消费")).variant(ely_core::buttons::ButtonVariant::Danger).disabled(!running).on_click(move |_, _, cx| {
                            v_stop.update(cx, |v, cx| {
                                if let Some(cid) = v.cons_consumer_id.clone() {
                                    let core = v.core.clone();
                                    v.spawn_bg(cx, async move { core.stop_consumer(&cid).await; }, |view, _, cx| {
                                        view.cons_consumer_id = None;
                                        view.toast(cx, "已停止当前实时消费", Severity::Success);
                                    });
                                }
                            });
                        })),
                ),
        )
        .child(
            div()
                .flex()
                .items_center()
                .gap_2()
                .child(Button::new("cons-clear", tr("清空显示")).on_click(move |_, _, cx| {
                    v_clear.update(cx, |v, cx| {
                        v.cons_messages.clear();
                        v.pending_live.clear();
                        v.cons_total = 0;
                        cx.notify();
                    });
                }))
                .child(Button::new("cons-export", tr("导出缓冲区为 JSONL")).disabled(app.cons_messages.is_empty()).on_click(move |_, _, cx| {
                    v_export.update(cx, |v, cx| export_messages_jsonl(v, cx, &v.cons_messages.clone()));
                })),
        );

    let status_card = div()
        .flex()
        .items_center()
        .justify_between()
        .child(
            div()
                .flex()
                .items_center()
                .gap_2()
                .child(if running { Badge::new(tr("消费中")).tone(Tone::Success).dot() } else { Badge::new(tr("已停止")).tone(Tone::Neutral).dot() })
                .child(muted_hint(format!("累计收到 {} 条，当前缓冲 {} 条（最大保留 {} 条）", app.cons_total, app.cons_messages.len(), app.settings.max_messages), cx)),
        )
        .child(if running { muted_hint("切换页面后消费在后台继续；点击「停止消费」或切换集群连接会结束消费", cx) } else { div() });

    let mut root = div().flex().flex_col().gap_3();
    root = root.child(page_title("实时消息消费").child(muted_hint("按指定分区/位置实时消费消息；同名消息去旧留新展示在顶部", cx)));
    root = root.child(section_card(tr("消费控制"), controls, cx));
    root = root.child(section_card(tr("消费状态"), status_card, cx));
    root = root.child(section_card(tr("实时消息流"), div().flex().flex_col().gap_2().child(muted_hint("表格最多展示前 300 条，点「详情」查看完整 JSON / Headers / 重发", cx)).child(message_table("cons", &app.cons_messages, 300, cx)), cx));

    page_scroll("cons-scroll", root).into_any_element()
}
