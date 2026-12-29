use crate::i18n::tr;
use std::collections::HashMap;

use ely_core::buttons::Button;
use ely_core::forms::{Choice, Input, JsonInput, Select, Switch};
use ely_core::primitives::Severity;
use ely_core::theme::ActiveTheme;
use gpui::{AnyElement, Context, Entity, IntoElement, ParentElement, Styled, div, px};

use kafka_core::kafka::producer_service::KafkaMessage;

use crate::app::KafkaApp;
use crate::pages::topic_detail::{opt_i32, read_text};
use crate::ui_helpers::{kv_lines, labeled_field, muted_hint, pretty_json, section_card};
use super::{page_scroll, page_title};

fn quick_topic_picker(entity: &Entity<ely_core::forms::TextInput>, topics: &[kafka_core::kafka::topic_service::TopicInfo], id: &str) -> Option<gpui::Div> {
    if topics.is_empty() {
        return None;
    }
    let target = entity.clone();
    let choices: Vec<Choice> = topics.iter().take(500).map(|t| Choice::new(t.topic.clone(), t.topic.clone())).collect();
    Some(
        div().w(px(260.0)).child(
            Select::new(id.to_string(), choices)
                .placeholder(tr("从已有 Topic 快速填入…"))
                .on_change(move |val: &gpui::SharedString, _, cx| {
                    let val_s = val.to_string();
                    target.update(cx, |t, cx| t.set_text(val_s, cx));
                }),
        ),
    )
}

pub fn render(app: &KafkaApp, cx: &mut Context<KafkaApp>) -> AnyElement {
    let view = cx.entity();

    let v_send = view.clone();
    let v_fmt = view.clone();
    let v_clear = view.clone();
    let v_sample = view.clone();

    let comp_choices = vec![
        Choice::new("default", "默认（连接配置）"),
        Choice::new("none", "none（不压缩）"),
        Choice::new("gzip", "gzip"),
        Choice::new("snappy", "snappy"),
        Choice::new("lz4", "lz4"),
    ];
    let comp_select = Select::new("prod-comp", comp_choices)
        .selected(app.prod_compression.clone())
        .on_change({
            let v = view.clone();
            move |val, _, cx| {
                v.update(cx, |v, cx| {
                    v.prod_compression = val.to_string();
                    cx.notify();
                });
            }
        });

    let prod_card = div()
        .flex()
        .flex_col()
        .gap_3()
        .child(
            div()
                .flex()
                .items_end()
                .gap_3()
                .child(
                    div().flex_1().child(labeled_field(tr("目标 Topic *"), Input::new(&app.prod_topic), cx)),
                )
                .children(quick_topic_picker(&app.prod_topic, &app.topics, "prod-topic-pick")),
        )
        .child(
            div()
                .flex()
                .gap_3()
                .child(div().flex_1().child(labeled_field(tr("Key（可选）"), Input::new(&app.prod_key), cx)))
                .child(div().w(px(240.0)).child(labeled_field(tr("指定分区（可选）"), Input::new(&app.prod_partition), cx))),
        )
        .child(
            div()
                .flex()
                .items_center()
                .gap_4()
                .child(div().w(px(220.0)).child(labeled_field(tr("压缩算法"), comp_select, cx)))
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
        .child(labeled_field(tr("Headers（可选，每行 key=value）"), Input::new(&app.prod_headers), cx))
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
                        .child(labeled_field(if app.prod_batch { "消息 Value（每行一条，批量模式）" } else { "消息 Value *" }, div(), cx))
                        .child(
                            div()
                                .flex()
                                .gap_2()
                                .child(Button::new("prod-sample", tr("示例模板")).on_click(move |_, _, cx| {
                                    v_sample.update(cx, |v, cx| {
                                        let sample = "{\"id\": 1001, \"type\": \"order_created\", \"msg\": \"hello kafka\"}";
                                        v.set_input(&v.prod_value, sample, cx);
                                    });
                                }))
                                .child(Button::new("prod-fmt", tr("格式化 JSON")).on_click(move |_, _, cx| {
                                    v_fmt.update(cx, |v, cx| {
                                        let text = read_text(&v.prod_value, cx);
                                        if serde_json::from_str::<serde_json::Value>(&text).is_err() {
                                            v.toast(cx, "当前内容不是有效的 JSON", Severity::Warning);
                                        } else {
                                            v.set_input(&v.prod_value, &pretty_json(&text), cx);
                                            v.toast(cx, "JSON 已格式化", Severity::Success);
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
        .child(
            div()
                .flex()
                .items_center()
                .gap_3()
                .child(Button::new("prod-send", if app.prod_batch { tr("批量发送") } else { tr("发送消息") }).icon(ely_core::primitives::IconName::Send).primary().loading(app.prod_sending).on_click(move |_, _, cx| {
                    v_send.update(cx, |v, cx| {
                        let topic = read_text(&v.prod_topic, cx).trim().to_string();
                        if topic.is_empty() {
                            v.toast(cx, "目标 Topic 不能为空", Severity::Warning);
                            return;
                        }
                        let part_str = read_text(&v.prod_partition, cx);
                        if !part_str.trim().is_empty() && part_str.trim().parse::<i32>().is_err() {
                            v.toast(cx, "分区号必须是整数", Severity::Warning);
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
                                v.toast(cx, "批量模式下没有非空行内容可发送", Severity::Warning);
                                cx.notify();
                                return;
                            }
                            let core = v.core.clone();
                            v.spawn_bg(cx, async move { core.send_batch(items, comp).await }, |view, res, cx| {
                                view.prod_sending = false;
                                match res {
                                    Ok((ok_c, err_c, samples)) => {
                                        let summary = format!("批量发送完成：成功 {} 条，失败 {} 条 {}", ok_c, err_c, if samples.is_empty() { String::new() } else { format!("示例错误: {}", samples.join("; ")) });
                                        view.prod_results.insert(0, summary.clone());
                                        view.toast(cx, format!("批量发送：成功 {} 条，失败 {} 条", ok_c, err_c), if err_c == 0 { Severity::Success } else { Severity::Warning });
                                    }
                                    Err(e) => {
                                        view.toast(cx, e, Severity::Danger);
                                    }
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
                                        let s = format!("成功 → {} [partition={} offset={}]", r.topic, r.partition, r.offset);
                                        view.prod_results.insert(0, s.clone());
                                        view.prod_results.truncate(50);
                                        view.toast(cx, s, Severity::Success);
                                    }
                                    Err(e) => {
                                        view.prod_results.insert(0, format!("失败 → {e}"));
                                        view.toast(cx, e, Severity::Danger);
                                    }
                                }
                                cx.notify();
                            });
                        }
                        cx.notify();
                    });
                }))
                .child(muted_hint("支持 Key / 指定分区 / Headers / 压缩算法 / 批量逐行发送 / Base64 二进制消息", cx)),
        );

    let mut root = div().flex().flex_col().gap_3();
    root = root.child(page_title(tr("消息生产")).child(muted_hint("向当前激活连接的 Topic 发送文本或二进制消息", cx)));
    root = root.child(section_card(tr("消息编辑器"), prod_card, cx));

    if !app.prod_results.is_empty() {
        let mut results = div().flex().flex_col().gap_1();
        for line in &app.prod_results {
            results = results.child(div().text_size(px(12.0)).font_family(cx.theme().mono_family.clone()).child(line.clone()));
        }
        root = root.child(section_card(tr("最近发送记录"), results, cx));
    }

    page_scroll("prod-scroll", root).into_any_element()
}
