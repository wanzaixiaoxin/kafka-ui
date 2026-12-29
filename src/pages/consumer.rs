use crate::i18n::{ch, tr};
use ely_core::theme::ActiveTheme;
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
        Choice::new("latest", ch("最新消息（从末尾开始）", "Latest (from end)")),
        Choice::new("earliest", ch("最早消息（从头开始）", "Earliest (from beginning)")),
        Choice::new("offset", ch("指定 Offset 开始", "From specific Offset")),
    ];
    let mode_select = Select::new("cons-start-mode", start_mode_choices)
        .selected(app.cons_start_mode.clone())
        .on_change({
            let v = view.clone();
            move |val, _, cx| v.update(cx, |v, cx| { v.cons_start_mode = val.to_string(); cx.notify(); })
        });

    let v_start = view.clone();
    let v_stop = view.clone();
    let v_adv = view.clone();

    let mut controls = div()
        .flex()
        .flex_col()
        .gap_3()
        .child(
            div()
                .flex()
                .flex_wrap()
                .items_end()
                .gap_3()
                .child(div().flex_1().min_w(px(240.)).child(labeled_field(tr("目标 Topic *"), Input::new(&app.cons_topic), cx)))
                .children(if app.topics.is_empty() { None } else {
                    let choices: Vec<Choice> = app.topics.iter().take(500).map(|t| Choice::new(t.topic.clone(), t.topic.clone())).collect();
                    let target = app.cons_topic.clone();
                    Some(div().w(px(220.0)).child(Select::new("cons-topic-pick", choices).placeholder(ch("快速选择…", "Quick pick...")).on_change(move |val, _, cx| {
                        let val_s: String = val.to_string();
                        target.update(cx, |t, cx| t.set_text(val_s, cx));
                    })))
                })
                .child(div().w(px(240.0)).child(labeled_field(tr("消费起始位置"), mode_select, cx)))
                .children(if app.cons_start_mode == "offset" {
                    Some(div().w(px(170.0)).child(labeled_field("起始 Offset", Input::new(&app.cons_offset), cx)))
                } else { None }),
        )
        .child(
            div()
                .flex()
                .items_center()
                .gap_2()
                .child(Button::new("cons-start", ch("开始消费", "Start")).icon(IconName::Play).primary().disabled(running).on_click(move |_, _, cx| {
                    v_start.update(cx, |v, cx| {
                        let topic = read_text(&v.cons_topic, cx).trim().to_string();
                        if topic.is_empty() {
                            v.toast(cx, ch("请输入要消费的 Topic", "Topic is required"), Severity::Warning);
                            return;
                        }
                        let part_txt = read_text(&v.cons_partition, cx);
                        if !part_txt.trim().is_empty() && part_txt.trim().parse::<i32>().is_err() {
                            v.toast(cx, ch("分区号必须是整数", "Partition must be integer"), Severity::Warning);
                            return;
                        }
                        let off_txt = read_text(&v.cons_offset, cx);
                        if v.cons_start_mode == "offset" && off_txt.trim().parse::<i64>().is_err() {
                            v.toast(cx, ch("请输入有效的数字 Offset", "Enter valid numeric Offset"), Severity::Warning);
                            return;
                        }
                        let opts = ConsumerOptions {
                            topic,
                            partition: opt_i32(&part_txt),
                            from_beginning: Some(v.cons_start_mode == "earliest"),
                            from_offset: if v.cons_start_mode == "offset" { Some(off_txt.trim().to_string()) } else { None },
                            group_id: None,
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
                                    view.toast(cx, ch("实时消费已启动", "Live consumer started"), Severity::Success);
                                }
                                Err(e) => view.toast(cx, e, Severity::Danger),
                            }
                            cx.notify();
                        });
                    });
                }))
                .child(Button::new("cons-stop", ch("停止消费", "Stop")).variant(ely_core::buttons::ButtonVariant::Danger).disabled(!running).on_click(move |_, _, cx| {
                    v_stop.update(cx, |v, cx| {
                        if let Some(cid) = v.cons_consumer_id.clone() {
                            let core = v.core.clone();
                            v.spawn_bg(cx, async move { core.stop_consumer(&cid).await; }, |view, _, cx| {
                                view.cons_consumer_id = None;
                                view.toast(cx, ch("已停止实时消费", "Consumer stopped"), Severity::Success);
                            });
                        }
                    });
                }))
                .child(Button::new("cons-adv-toggle", if app.cons_adv_open { ch("收起选项 ▴", "Fewer Options ▴") } else { ch("高级选项 ▾", "More Options ▾") }).on_click(move |_, _, cx| {
                    v_adv.update(cx, |v, cx| { v.cons_adv_open = !v.cons_adv_open; cx.notify(); });
                }))
                .children(if running {
                    Some(muted_hint(ch("后台消费中，可切换其他页面查看，随时回来停止", "Running in background; switch pages freely and stop anytime"), cx))
                } else { None }),
        );

    if app.cons_adv_open {
        let v_rc = view.clone();
        controls = controls.child(
            div()
                .flex()
                .items_end()
                .gap_4()
                .p_3()
                .rounded_lg()
                .border_1()
                .border_color(cx.theme().colors.border)
                .bg(cx.theme().colors.sunken)
                .child(div().w(px(220.0)).child(labeled_field(ch("仅消费指定分区（可选）", "Specific partition (optional)"), Input::new(&app.cons_partition), cx)))
                .child(
                    Switch::new("cons-rc", app.cons_read_committed)
                        .label(ch("仅读已提交事务 (read_committed)", "Read committed transactions only"))
                        .on_change(move |on, _, cx| v_rc.update(cx, |v, cx| { v.cons_read_committed = on; cx.notify(); })),
                ),
        );
    }

    let status_bar = div()
        .flex()
        .flex_wrap()
        .items_center()
        .justify_between()
        .gap_3()
        .child(
            div()
                .flex()
                .items_center()
                .gap_2()
                .child(if running { Badge::new(ch("消费中", "Consuming")).tone(Tone::Success).dot() } else { Badge::new(ch("已停止", "Stopped")).tone(Tone::Neutral).dot() })
                .child(muted_hint(format!("{} {} 条 · {} {} 条", ch("累计收到", "Received"), app.cons_total, ch("当前缓冲", "Buffered"), app.cons_messages.len()), cx)),
        )
        .child(
            div()
                .flex()
                .items_center()
                .gap_2()
                .child(Button::new("cons-clear", ch("清空显示", "Clear")).on_click({
                    let v_clear = view.clone();
                    move |_, _, cx| {
                        v_clear.update(cx, |v, cx| {
                            v.cons_messages.clear();
                            v.pending_live.clear();
                            v.cons_total = 0;
                            cx.notify();
                        });
                    }
                }))
                .child(Button::new("cons-export", ch("导出缓冲区", "Export Buffer")).disabled(app.cons_messages.is_empty()).on_click({
                    let v_export = view.clone();
                    move |_, _, cx| {
                        let msgs = v_export.read(cx).cons_messages.clone();
                        v_export.update(cx, |v, cx| export_messages_jsonl(v, cx, &msgs));
                    }
                })),
        );

    let mut root = div().flex().flex_col().gap_3();
    root = root.child(page_title(ch("实时消费", "Live Consumer")));
    root = root.child(section_card(ch("消费控制", "Consumer"), controls, cx));
    root = root.child(
        section_card(
            ch("实时消息", "Messages"),
            div()
                .flex()
                .flex_col()
                .gap_2()
                .child(status_bar)
                .child(crate::ui_helpers::table_scroll("cons-msg-tbl", message_table("cons", &app.cons_messages, 300, cx))),
            cx,
        ),
    );

    page_scroll("cons-scroll", root).into_any_element()
}
