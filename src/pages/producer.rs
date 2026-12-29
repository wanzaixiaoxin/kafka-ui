use crate::i18n::{ch, tr};
use std::collections::HashMap;

use ely_core::buttons::Button;
use ely_core::forms::{Choice, Input, JsonInput, Select, Switch};
use ely_core::primitives::{IconName, Severity};
use ely_core::theme::ActiveTheme;
use gpui::{AnyElement, Context, Entity, IntoElement, ParentElement, Styled, div, px};

use kafka_core::kafka::producer_service::KafkaMessage;

use crate::app::KafkaApp;
use crate::pages::topic_detail::{opt_i32, read_text};
use crate::ui_helpers::{kv_lines, labeled_field, pretty_json, section_card};
use super::{page_scroll, page_title};

pub fn quick_topic_picker(entity: &Entity<ely_core::forms::TextInput>, topics: &[kafka_core::kafka::topic_service::TopicInfo], id: &str) -> Option<gpui::Div> {
    if topics.is_empty() {
        return None;
    }
    let target = entity.clone();
    let choices: Vec<Choice> = topics.iter().take(500).map(|t| Choice::new(t.topic.clone(), t.topic.clone())).collect();
    Some(
        div().w(px(250.0)).child(
            Select::new(id.to_string(), choices)
                .placeholder(ch("选择已有 Topic…", "Pick existing topic..."))
                .on_change(move |val: &gpui::SharedString, _, cx| {
                    let val_s = val.to_string();
                    target.update(cx, |t, cx| t.set_text(val_s, cx));
                }),
        ),
    )
}

pub fn render(app: &KafkaApp, cx: &mut Context<KafkaApp>) -> AnyElement {
    let view = cx.entity();
    let read_only = app.is_active_read_only();

    let v_send = view.clone();
    let v_fmt = view.clone();
    let v_clear = view.clone();
    let v_sample = view.clone();
    let v_cons = view.clone();

    let adv_btn = {
        let v = view.clone();
        Button::new("prod-adv-toggle", if app.prod_adv_open { ch("收起高级选项 ▴", "Hide Advanced ▴") } else { ch("高级选项（分区/头/压缩/批量）▾", "Advanced Options ▾") })
            .on_click(move |_, _, cx| v.update(cx, |v, cx| { v.prod_adv_open = !v.prod_adv_open; cx.notify(); }))
    };

    let adv_panel = div()
        .flex()
        .flex_col()
        .gap_3()
        .p_3()
        .rounded_lg()
        .border_1()
        .border_color(cx.theme().colors.border)
        .bg(cx.theme().colors.sunken)
        .child(
            div()
                .flex()
                .flex_wrap()
                .items_end()
                .gap_4()
                .child(div().w(px(180.0)).child(labeled_field(tr("指定分区（可选）"), Input::new(&app.prod_partition), cx)))
                .child(div().w(px(200.0)).child(labeled_field(tr("压缩算法"), Select::new("prod-comp", vec![
                    Choice::new("default", "默认（连接配置）"),
                    Choice::new("none", "none（不压缩）"),
                    Choice::new("gzip", "gzip"),
                    Choice::new("snappy", "snappy"),
                    Choice::new("lz4", "lz4"),
                ]).selected(app.prod_compression.clone()).on_change({
                    let v = view.clone();
                    move |val, _, cx| v.update(cx, |v, cx| { v.prod_compression = val.to_string(); cx.notify(); })
                }), cx)))
                .child({
                    let v1 = view.clone();
                    Switch::new("prod-batch", app.prod_batch).label(tr("批量模式（每行一条 Value）")).on_change(move |on, _, cx| {
                        v1.update(cx, |v, cx| { v.prod_batch = on; cx.notify(); });
                    })
                })
                .child({
                    let v2 = view.clone();
                    Switch::new("prod-b64", app.prod_b64).label(tr("Value 按 Base64 二进制解码")).on_change(move |on, _, cx| {
                        v2.update(cx, |v, cx| { v.prod_b64 = on; cx.notify(); });
                    })
                }),
        )
        .child(labeled_field(tr("Headers（可选，每行 key=value）"), Input::new(&app.prod_headers), cx));

    let prod_card = div()
        .flex()
        .flex_col()
        .gap_3()
        .child(
            div()
                .flex()
                .items_end()
                .gap_3()
                .child(div().flex_1().child(labeled_field(tr("目标 Topic *"), Input::new(&app.prod_topic), cx)))
                .children(quick_topic_picker(&app.prod_topic, &app.topics, "prod-topic-pick")),
        )
        .child(labeled_field(tr("Key（可选）"), Input::new(&app.prod_key), cx))
        .child(
            div()
                .flex()
                .flex_col()
                .gap_2()
                .child(
                    div()
                        .flex()
                        .items_center()
                        .justify_between()
                        .child(div().text_size(px(12.0)).text_color(cx.theme().colors.fg_muted).child(if app.prod_batch { ch("消息 Value（每行一条，批量模式）", "Message Value (one per line)") } else { "消息 Value *" }))
                        .child(
                            div()
                                .flex()
                                .gap_2()
                                .child(Button::new("prod-sample", tr("示例模板")).on_click(move |_, _, cx| {
                                    v_sample.update(cx, |v, cx| v.set_input(&v.prod_value, "{\"id\": 1001, \"msg\": \"hello kafka\"}", cx));
                                }))
                                .child(Button::new("prod-fmt", tr("格式化 JSON")).on_click(move |_, _, cx| {
                                    v_fmt.update(cx, |v, cx| {
                                        let text = read_text(&v.prod_value, cx);
                                        if serde_json::from_str::<serde_json::Value>(&text).is_err() {
                                            v.toast(cx, ch("当前内容不是有效的 JSON", "Not valid JSON"), Severity::Warning);
                                        } else {
                                            v.set_input(&v.prod_value, &pretty_json(&text), cx);
                                        }
                                    });
                                }))
                                .child(Button::new("prod-clear-val", tr("清空")).on_click(move |_, _, cx| {
                                    v_clear.update(cx, |v, cx| v.set_input(&v.prod_value, "", cx));
                                })),
                        ),
                )
                .child(
                    div()
                        .font_family(cx.theme().mono_family.clone())
                        .child(if app.prod_batch || app.prod_b64 {
                            Input::new(&app.prod_value).into_any_element()
                        } else {
                            JsonInput::new(&app.prod_value).into_any_element()
                        }),
                ),
        )
        .child(div().flex().child(adv_btn))
        .children(if app.prod_adv_open { Some(adv_panel) } else { None })
        .child(
            div()
                .flex()
                .flex_wrap()
                .items_center()
                .gap_3()
                .child(Button::new("prod-send", if app.prod_batch { tr("批量发送") } else { ch("发送消息", "Send") })
                    .icon(IconName::Send)
                    .primary()
                    .loading(app.prod_sending)
                    .disabled(app.prod_sending || read_only)
                    .on_click(move |_, _, cx| {
                        v_send.update(cx, |v, cx| {
                            let topic = read_text(&v.prod_topic, cx).trim().to_string();
                            if topic.is_empty() {
                                v.toast(cx, ch("目标 Topic 不能为空", "Topic is required"), Severity::Warning);
                                return;
                            }
                            let part_str = read_text(&v.prod_partition, cx);
                            if !part_str.trim().is_empty() && part_str.trim().parse::<i32>().is_err() {
                                v.toast(cx, ch("分区号必须是整数", "Partition must be an integer"), Severity::Warning);
                                return;
                            }
                            let part = opt_i32(&part_str);
                            let key_t = read_text(&v.prod_key, cx);
                            let key = if key_t.trim().is_empty() { None } else { Some(key_t) };
                            let h_pairs = kv_lines(&read_text(&v.prod_headers, cx));
                            let headers: Option<HashMap<String, String>> = if h_pairs.is_empty() { None } else { Some(h_pairs.into_iter().collect()) };
                            let value = read_text(&v.prod_value, cx);
                            let b64 = v.prod_b64;
                            let comp = if v.prod_compression == "default" { None } else { Some(v.prod_compression.clone()) };

                            v.prod_sending = true;
                            if v.prod_batch {
                                let items: Vec<KafkaMessage> = value
                                    .lines()
                                    .map(str::trim)
                                    .filter(|l| !l.is_empty())
                                    .map(|line| KafkaMessage {
                                        topic: topic.clone(),
                                        key: key.clone(),
                                        value: line.to_string(),
                                        partition: part,
                                        headers: headers.clone(),
                                        key_base64: None,
                                        value_base64: if b64 { Some(line.to_string()) } else { None },
                                    })
                                    .collect();
                                if items.is_empty() {
                                    v.prod_sending = false;
                                    v.toast(cx, ch("批量模式下没有非空行内容", "No non-empty lines to send"), Severity::Warning);
                                    cx.notify();
                                    return;
                                }
                                let core = v.core.clone();
                                v.spawn_bg(cx, async move { core.send_batch(items, comp).await }, |view, res, cx| {
                                    view.prod_sending = false;
                                    match res {
                                        Ok((ok_c, err_c, _)) => {
                                            view.prod_results.insert(0, format!("Batch: ok={ok_c}, failed={err_c}"));
                                            view.toast(cx, format!("{}: ok={ok_c}, failed={err_c}", ch("批量完成", "Batch done")), if err_c == 0 { Severity::Success } else { Severity::Warning });
                                        }
                                        Err(e) => view.toast(cx, e, Severity::Danger),
                                    }
                                    cx.notify();
                                });
                            } else {
                                let msg = KafkaMessage {
                                    topic: topic.clone(),
                                    key,
                                    value: if b64 { String::new() } else { value.clone() },
                                    partition: part,
                                    headers,
                                    key_base64: None,
                                    value_base64: if b64 { Some(value.trim().to_string()) } else { None },
                                };
                                let core = v.core.clone();
                                v.spawn_bg(cx, async move { core.send_message(msg, comp).await }, |view, res, cx| {
                                    view.prod_sending = false;
                                    match res {
                                        Ok(r) => {
                                            let s = format!("OK -> {} [partition={} offset={}]", r.topic, r.partition, r.offset);
                                            view.prod_results.insert(0, s.clone());
                                            view.prod_results.truncate(50);
                                            view.toast(cx, s, Severity::Success);
                                        }
                                        Err(e) => {
                                            view.prod_results.insert(0, format!("Error: {e}"));
                                            view.toast(cx, e, Severity::Danger);
                                        }
                                    }
                                    cx.notify();
                                });
                            }
                            cx.notify();
                        });
                    }))
                .child(Button::new("prod-go-consume", ch("去实时消费验证", "Verify via Live Consumer")).on_click(move |_, _, cx| {
                    let t = read_text(&v_cons.read(cx).prod_topic, cx).trim().to_string();
                    if t.is_empty() {
                        v_cons.update(cx, |v, cx| v.toast(cx, ch("请先填写目标 Topic", "Enter a topic first"), Severity::Warning));
                    } else {
                        v_cons.update(cx, |v, cx| v.go_consume(&t, cx));
                    }
                }))
                .children(if read_only {
                    Some(div().text_size(px(12.0)).text_color(cx.theme().colors.warning).child(ch("只读保护中：已禁止发送消息", "Read-Only Guard: sending disabled")))
                } else { None }),
        );

    let v_conn = view.clone();
    let mut root = div().flex().flex_col().gap_3();
    root = root.child(
        div()
            .flex()
            .items_center()
            .justify_between()
            .child(page_title(tr("消息生产")))
            .child(Button::new("prod-go-conn", ch("切换/管理连接", "Connections")).on_click(move |_, _, cx| {
                v_conn.update(cx, |v, cx| {
                    v.return_page = Some(v.page.clone());
                    v.page = crate::app::Page::Connections;
                    cx.notify();
                });
            })),
    );
    root = root.child(section_card(ch("发送消息", "Produce Message"), prod_card, cx));

    if !app.prod_results.is_empty() {
        let mut results = div().flex().flex_col().gap_1();
        for line in &app.prod_results {
            results = results.child(div().text_size(px(12.0)).font_family(cx.theme().mono_family.clone()).child(line.clone()));
        }
        root = root.child(section_card(tr("最近发送记录"), results, cx));
    }

    page_scroll("prod-scroll", root).into_any_element()
}
