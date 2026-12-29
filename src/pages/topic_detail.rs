use crate::i18n::ch;
use ely_core::theme::ActiveTheme;
use ely_core::buttons::{Button, ButtonVariant};
use ely_core::data_display::{Badge, Tone};
use ely_core::forms::{Input, Switch};
use ely_core::primitives::Severity;
use ely_core::tables::Table;
use gpui::{AnyElement, Context, Entity, IntoElement, ParentElement, Styled, div, px};

use kafka_core::kafka::consumer_service::{ConsumedMessage, FetchMessagesOptions};

use crate::app::KafkaApp;
use crate::ui_helpers::{labeled_field, muted_hint, parse_timestamp_ms, section_card, short_text};
use super::{page_scroll, page_title};

pub fn read_text(entity: &Entity<ely_core::forms::TextInput>, cx: &gpui::App) -> String {
    entity.read(cx).text().to_string()
}

pub fn opt_i32(s: &str) -> Option<i32> {
    let t = s.trim();
    if t.is_empty() { None } else { t.parse().ok() }
}

pub fn opt_i64(s: &str) -> Option<i64> {
    let t = s.trim();
    if t.is_empty() { None } else { t.parse().ok() }
}

pub fn message_table(prefix: &str, messages: &[ConsumedMessage], max_show: usize, cx: &mut Context<KafkaApp>) -> Table {
    let view = cx.entity();
    let mut t = Table::new([
        ch("时间戳", "Timestamp"),
        ch("分区", "Partition"),
        "Offset",
        "Key",
        ch("Value 预览", "Value Preview"),
        ch("操作", "Actions"),
    ]);
    for (i, m) in messages.iter().take(max_show).enumerate() {
        let clone_for_detail = m.clone();
        let v_det = view.clone();
        let key_str = m.key.clone().unwrap_or_else(|| "-".to_string());
        let val_cell = if m.value_base64.is_some() {
            div().flex().gap_1().child(Badge::new(ch("二进制", "Base64")).tone(Tone::Warning)).child(short_text(&m.value, 60)).into_any_element()
        } else {
            div().child(short_text(&m.value, 80)).into_any_element()
        };
        t = t.row([
            div().child(crate::ui_helpers::fmt_ts(m.timestamp)).into_any_element(),
            div().child(m.partition.to_string()).into_any_element(),
            div().child(m.offset.clone()).into_any_element(),
            div().child(short_text(&key_str, 24)).into_any_element(),
            val_cell,
            Button::new(format!("{prefix}-msg-{i}"), ch("详情", "Details")).variant(ButtonVariant::Link).on_click(move |_, _, cx| {
                v_det.update(cx, |v, cx| v.open_message_detail(&clone_for_detail, cx));
            }).into_any_element(),
        ]);
    }
    t
}

pub fn render(topic_name: &str, app: &KafkaApp, cx: &mut Context<KafkaApp>) -> AnyElement {
    let view = cx.entity();
    let tname = topic_name.to_string();

    let v_back = view.clone();
    let t_reload = tname.clone();
    let v_reload = view.clone();

    let header = div()
        .flex()
        .items_center()
        .justify_between()
        .child(
            div()
                .flex()
                .items_center()
                .gap_3()
                .child(Button::new("td-back", ch("← 返回列表", "← Back")).on_click(move |_, _, cx| {
                    v_back.update(cx, |v, cx| {
                        v.page = crate::app::Page::Topics;
                        v.load_topics(cx);
                    });
                }))
                .child(page_title(&format!("Topic: {tname}"))),
        )
        .child(
            div()
                .flex()
                .gap_2()
                .child(Button::new("td-reload", ch("刷新详情", "Refresh")).on_click(move |_, _, cx| {
                    v_reload.update(cx, |v, cx| v.open_topic_detail(&t_reload, cx));
                })),
        );

    let tab_btn = |id: &'static str, key: &str, label: &str| {
        let v = view.clone();
        let key_s = key.to_string();
        let active = app.topic_detail_tab == key;
        Button::new(id, label.to_string())
            .variant(if active { ButtonVariant::Primary } else { ButtonVariant::Secondary })
            .on_click(move |_, _, cx| {
                let key_c = key_s.clone();
                v.update(cx, |v, cx| {
                    v.topic_detail_tab = key_c;
                    cx.notify();
                });
            })
    };

    let tabs = div()
        .flex()
        .gap_2()
        .child(tab_btn("td-tab-msgs", "messages", ch("消息浏览", "Messages")))
        .child(tab_btn("td-tab-parts", "partitions", ch("分区与 Offset", "Partitions & Offsets")))
        .child(tab_btn("td-tab-cfgs", "configs", ch("Topic 配置", "Configs")));

    let mut root = div().flex().flex_col().gap_3().child(header).child(tabs);

    match app.topic_detail_tab.as_str() {
        "partitions" => {
            if let Some(ref detail) = app.topic_detail {
                let mut ptable = Table::new([
                    ch("分区", "Partition"), "Leader", ch("副本", "Replicas"), "ISR",
                    "Earliest", "Latest", ch("消息数量", "Messages"),
                ]);
                for p in &detail.partitions {
                    let off = app.topic_offsets.iter().find(|o| o.partition == p.partition_id);
                    let (low_s, high_s) = off.map(|o| (o.earliest_offset.clone(), o.latest_offset.clone())).unwrap_or_else(|| ("-".into(), "-".into()));
                    let count_str = match (off, high_s.parse::<i64>(), low_s.parse::<i64>()) {
                        (Some(_), Ok(h), Ok(l)) => (h - l).to_string(),
                        _ => "-".to_string(),
                    };
                    ptable = ptable.row([
                        div().child(p.partition_id.to_string()).into_any_element(),
                        div().child(p.leader.to_string()).into_any_element(),
                        div().child(format!("{:?}", p.replicas)).into_any_element(),
                        div().child(format!("{:?}", p.isr)).into_any_element(),
                        div().child(low_s).into_any_element(),
                        div().child(high_s).into_any_element(),
                        div().child(count_str).into_any_element(),
                    ]);
                }
                root = root.child(section_card(ch("分区与副本信息", "Partitions & Replicas"), crate::ui_helpers::table_scroll("td-parts-tbl", ptable), cx));
            } else {
                root = root.child(section_card(ch("分区信息", "Partitions"), muted_hint(ch("正在加载分区元数据…", "Loading partition metadata..."), cx), cx));
            }
        }
        "configs" => {
            let cfg_q = app.td_cfg_search_text.to_lowercase();
            let filtered: Vec<_> = app.topic_configs.iter().filter(|c| cfg_q.is_empty() || c.name.to_lowercase().contains(&cfg_q)).collect();
            let mut ctable = Table::new([
                ch("配置项", "Config"), ch("当前值", "Value"), ch("来源", "Source"), ch("属性", "Flags"),
            ]);
            for c in filtered.into_iter().take(200) {
                ctable = ctable.row([
                    div().font_weight(gpui::FontWeight::MEDIUM).child(c.name.clone()).into_any_element(),
                    div().child(short_text(c.value.as_deref().unwrap_or("-"), 80)).into_any_element(),
                    div().child(c.source.clone()).into_any_element(),
                    div().child(if c.is_default { Badge::new(ch("默认", "Default")).tone(Tone::Neutral) } else { Badge::new(ch("自定义", "Custom")).tone(Tone::Accent) }).into_any_element(),
                ]);
            }
            let card = div()
                .flex()
                .flex_col()
                .gap_3()
                .child(div().w(px(320.0)).child(labeled_field(ch("按名称过滤", "Filter by name"), Input::new(&app.td_cfg_search), cx)))
                .child(crate::ui_helpers::table_scroll("td-cfgs-tbl", ctable));
            root = root.child(section_card(ch("Topic 配置（只读）", "Topic Configs (read-only)"), card, cx));
        }
        _ => {
            let v_export_msgs = view.clone();
            let v_fetch = view.clone();
            let tn_fetch = topic_name.to_string();

            let mut part_choices = vec![ely_core::forms::Choice::new("all", ch("全部分区", "All partitions"))];
            if let Some(ref d) = app.topic_detail {
                for p in &d.partitions {
                    part_choices.push(ely_core::forms::Choice::new(p.partition_id.to_string(), format!("{} {}", ch("分区", "Partition"), p.partition_id)));
                }
            }
            let part_sel = ely_core::forms::Select::new("td-part-select", part_choices)
                .selected(app.td_part_sel.clone())
                .on_change({
                    let v = view.clone();
                    move |val, _, cx| v.update(cx, |v, cx| { v.td_part_sel = val.to_string(); cx.notify(); })
                });

            let export_btn = Button::new("td-export-view", ch("导出本次结果", "Export Results"))
                .disabled(app.td_messages.is_empty())
                .on_click(move |_, _, cx| {
                    let msgs = v_export_msgs.read(cx).td_messages.clone();
                    v_export_msgs.update(cx, |v, cx| export_messages_jsonl(v, cx, &msgs));
                });

            let fetch_btn = Button::new("td-fetch-btn", ch("查询消息", "Query"))
                .primary()
                .loading(app.td_loading_msgs)
                .on_click(move |_, _, cx| {
                    v_fetch.update(cx, |v, cx| {
                        let off_t = read_text(&v.td_fetch_offset, cx);
                        let end_t = read_text(&v.td_fetch_end, cx);
                        let lim_t = read_text(&v.td_fetch_limit, cx);
                        let key_t = read_text(&v.td_fetch_key, cx);
                        let val_t = read_text(&v.td_fetch_val, cx);
                        let ts_t = read_text(&v.td_fetch_ts, cx);
                        let part_str = v.td_part_sel.clone();

                        let ts_ms = if ts_t.trim().is_empty() { None } else { match parse_timestamp_ms(&ts_t) { Some(x) => Some(x), None => { v.toast(cx, ch("起始时间格式无效", "Invalid start time"), Severity::Warning); return; } } };
                        let limit = opt_i64(&lim_t).unwrap_or(50).max(1) as u32;
                        let opts = FetchMessagesOptions {
                            topic: tn_fetch.clone(),
                            partition: if part_str == "all" { None } else { opt_i32(&part_str) },
                            offset: if off_t.trim().is_empty() { None } else { Some(off_t.trim().to_string()) },
                            from_beginning: Some(v.td_from_beginning),
                            limit: Some(limit),
                            offset_end: if end_t.trim().is_empty() { None } else { Some(end_t.trim().to_string()) },
                            key_filter: if key_t.trim().is_empty() { None } else { Some(key_t) },
                            value_filter: if val_t.trim().is_empty() { None } else { Some(val_t) },
                            regex_filter: Some(v.td_regex),
                            start_timestamp: ts_ms,
                            read_committed: Some(v.td_read_committed),
                        };
                        let Some(cid) = v.active_conn_id.clone() else {
                            v.td_loading_msgs = false;
                            v.toast(cx, ch("请先选择激活的连接", "Select an active connection"), Severity::Warning);
                            return;
                        };
                        v.td_loading_msgs = true;
                        let core = v.core.clone();
                        v.spawn_bg(cx, async move { core.fetch_messages(&cid, opts).await }, |view, res, cx| {
                            view.td_loading_msgs = false;
                            match res {
                                Ok(msgs) => {
                                    view.td_messages = msgs;
                                    view.notice = Some((false, msgs_len_label(view.td_messages.len())));
                                }
                                Err(e) => {
                                    view.notice = Some((true, e.clone()));
                                    view.toast(cx, short_text(&e, 120), Severity::Danger);
                                }
                            }
                            cx.notify();
                        });
                    });
                });

            let adv_btn = {
                let v = view.clone();
                Button::new("td-adv-toggle", if app.td_adv_filter_open { ch("收起筛选 ▴", "Hide Filters ▴") } else { ch("高级筛选 ▾", "More Filters ▾") })
                    .on_click(move |_, _, cx| v.update(cx, |v, cx| { v.td_adv_filter_open = !v.td_adv_filter_open; cx.notify(); }))
            };

            let filter_rows = div()
                .flex()
                .flex_col()
                .gap_3()
                .child(
                    div()
                        .flex()
                        .flex_wrap()
                        .items_end()
                        .gap_3()
                        .child(div().w(px(200.0)).child(labeled_field(ch("分区", "Partition"), part_sel, cx)))
                        .child(div().w(px(200.0)).child(labeled_field(ch("起始 Offset", "Start Offset"), Input::new(&app.td_fetch_offset), cx)))
                        .child(div().w(px(120.0)).child(labeled_field(ch("条数", "Count"), Input::new(&app.td_fetch_limit), cx)))
                        .child(div().flex_1())
                        .child(export_btn)
                        .child(adv_btn)
                        .child(fetch_btn),
                )
                .children(if app.td_adv_filter_open {
                    let v_fb = view.clone();
                    let v_rx = view.clone();
                    let v_rc = view.clone();
                    Some(
                        div()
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
                                    .gap_3()
                                    .child(div().flex_1().min_w(px(220.)).child(labeled_field(ch("Key 过滤", "Key Filter"), Input::new(&app.td_fetch_key), cx)))
                                    .child(div().flex_1().min_w(px(220.)).child(labeled_field(ch("Value 过滤", "Value Filter"), Input::new(&app.td_fetch_val), cx)))
                            )
                            .child(
                                div()
                                    .flex()
                                    .flex_wrap()
                                    .gap_3()
                                    .child(div().w(px(220.0)).child(labeled_field("结束 Offset", Input::new(&app.td_fetch_end), cx)))
                                    .child(div().w(px(260.0)).child(labeled_field(ch("起始时间", "Start Time"), Input::new(&app.td_fetch_ts), cx)))
                            )
                            .child(
                                div()
                                    .flex()
                                    .flex_wrap()
                                    .items_center()
                                    .gap_4()
                                    .child(Switch::new("td-fb", app.td_from_beginning).label(ch("从最早开始", "Earliest")).on_change(move |on, _, cx| {
                                        v_fb.update(cx, |v, cx| { v.td_from_beginning = on; cx.notify(); });
                                    }))
                                    .child(Switch::new("td-rx", app.td_regex).label(ch("正则过滤", "Regex")).on_change(move |on, _, cx| {
                                        v_rx.update(cx, |v, cx| { v.td_regex = on; cx.notify(); });
                                    }))
                                    .child(Switch::new("td-rc", app.td_read_committed).label(ch("仅已提交事务", "Read Committed")).on_change(move |on, _, cx| {
                                        v_rc.update(cx, |v, cx| { v.td_read_committed = on; cx.notify(); });
                                    })),
                            ),
                    )
                } else { None });

            let msg_hint = if app.td_loading_msgs {
                ch("正在查询消息…", "Querying messages...").to_string()
            } else {
                format!("{} ({})", msgs_len_label(app.td_messages.len()), ch("点击「详情」查看完整 JSON 与 Headers", "Click Details for full JSON and headers"))
            };

            root = root.child(section_card(ch("查询条件", "Query Options"), filter_rows, cx));
            root = root.child(section_card(
                ch("消息列表", "Messages"),
                div()
                    .flex()
                    .flex_col()
                    .gap_2()
                    .child(muted_hint(msg_hint, cx))
                    .child(crate::ui_helpers::table_scroll("td-msg-tbl", message_table("td", &app.td_messages, 300, cx))),
                cx,
            ));
        }
    }

    page_scroll("td-scroll", root).into_any_element()
}

fn msgs_len_label(n: usize) -> String {
    if crate::i18n::is_en() { format!("{n} messages matched (showing up to 300)") } else { format!("共查询到 {n} 条消息（列表最多显示前 300 条）") }
}

pub fn export_messages_jsonl(app: &KafkaApp, cx: &mut Context<KafkaApp>, messages: &[ConsumedMessage]) {
    if let Some(path) = rfd::FileDialog::new().set_file_name("messages.jsonl").save_file() {
        let mut lines = String::new();
        for m in messages {
            if let Ok(line) = serde_json::to_string(m) {
                lines.push_str(&line);
                lines.push('\n');
            }
        }
        let toaster = app.toaster.clone();
        match std::fs::write(&path, lines) {
            Ok(()) => { toaster.update(cx, |t, cx| t.push(ely_core::feedback::Toast::new(format!("已导出 {} 条消息到 {}", messages.len(), path.display())), cx)); }
            Err(e) => { toaster.update(cx, |t, cx| t.push(ely_core::feedback::Toast::new(format!("导出失败: {e}")), cx)); }
        };
    }
}
