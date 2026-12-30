use ely_core::buttons::{Button, ButtonVariant};
use ely_core::data_display::{Badge, Tone};
use ely_core::forms::{Choice, Input, Switch};
use ely_core::navigation::Tabs;
use ely_core::primitives::{IconName, Severity};
use ely_core::theme::{ActiveTheme, ControlSize};
use gpui::{AnyElement, Context, Entity, FontWeight, IntoElement, ParentElement, Styled, div, px};

use kafka_core::kafka::consumer_service::{ConsumedMessage, FetchMessagesOptions};

use crate::app::{KafkaApp, Page};
use crate::datatable::{cmp_num_str, cmp_text, render_compact_pager, render_paged_table, ColWidth, Column};
use crate::i18n::ch;
use crate::ui_helpers::{cell_badge, labeled_field, muted_hint, parse_timestamp_ms, section_card, short_text};
use super::page_scroll;

fn local_filter_matches(m: &ConsumedMessage, q_lower: &str) -> bool {
    m.value.to_lowercase().contains(q_lower)
        || m.key.as_deref().unwrap_or("").to_lowercase().contains(q_lower)
        || m.offset.contains(q_lower)
        || m.topic.to_lowercase().contains(q_lower)
        || m.headers.as_ref().map(|h| h.iter().any(|(k, v)| k.to_lowercase().contains(q_lower) || v.to_lowercase().contains(q_lower))).unwrap_or(false)
}

impl KafkaApp {
    pub(crate) fn start_message_fetch(&mut self, cx: &mut Context<Self>, topic_name: &str) {
        let off_t = read_text(&self.td_fetch_offset, cx);
        let end_t = read_text(&self.td_fetch_end, cx);
        let lim_t = read_text(&self.td_fetch_limit, cx);
        let key_t = read_text(&self.td_fetch_key, cx);
        let val_t = read_text(&self.td_fetch_val, cx);
        let ts_t = read_text(&self.td_fetch_ts, cx);
        let part_str = self.td_part_sel.clone();

        let ts_ms = if ts_t.trim().is_empty() {
            None
        } else {
            match parse_timestamp_ms(&ts_t) {
                Some(x) => Some(x),
                None => {
                    self.toast(cx, ch("起始时间格式无效", "Invalid start time"), Severity::Warning);
                    return;
                }
            }
        };
        let limit = opt_i64(&lim_t).unwrap_or(50).clamp(1, 100_000) as u32;
        let opts = FetchMessagesOptions {
            topic: topic_name.to_string(),
            partition: if part_str == "all" { None } else { opt_i32(&part_str) },
            offset: if off_t.trim().is_empty() { None } else { Some(off_t.trim().to_string()) },
            from_beginning: Some(self.td_from_beginning),
            limit: Some(limit),
            offset_end: if end_t.trim().is_empty() { None } else { Some(end_t.trim().to_string()) },
            key_filter: if key_t.trim().is_empty() { None } else { Some(key_t) },
            value_filter: if val_t.trim().is_empty() { None } else { Some(val_t) },
            regex_filter: Some(self.td_regex),
            start_timestamp: ts_ms,
            read_committed: Some(self.td_read_committed),
        };
        let Some(cid) = self.active_conn_id.clone() else {
            self.td_loading_msgs = false;
            self.toast(cx, ch("请先选择激活的连接", "Select an active connection"), Severity::Warning);
            return;
        };

        self.td_query_seq = self.td_query_seq.wrapping_add(1);
        let seq = self.td_query_seq;
        let token = self.window_token.clone();
        let cid_check = cid.clone();
        let topic_check = topic_name.to_string();
        self.notice = None;
        self.td_loading_msgs = true;
        cx.notify();

        let core = self.core.clone();
        self.spawn_bg(cx, async move { core.fetch_messages(&cid, opts).await }, move |view, res, cx| {
            if view.td_query_seq != seq
                || view.window_token != token
                || view.active_conn_id.as_deref() != Some(cid_check.as_str())
                || !matches!(&view.page, Page::TopicDetail(name) if name == &topic_check)
            {
                return;
            }
            view.td_loading_msgs = false;
            match res {
                Ok(msgs) => {
                    let loaded_n = msgs.len();
                    let q = view.msg_local_search_text.trim().to_lowercase();
                    let matched_n = if q.is_empty() { loaded_n } else { msgs.iter().filter(|m| local_filter_matches(m, &q)).count() };
                    view.td_messages = msgs;
                    view.tv_reset_page("td_msgs");
                    if matched_n == loaded_n {
                        view.toast(cx, format!("{} {} {}", ch("查询完成，获取", "Loaded"), loaded_n, ch("条消息", "messages")), Severity::Success);
                    } else {
                        view.toast(
                            cx,
                            format!("{} {} · {} {} {}", ch("拉取到", "Fetched"), loaded_n, ch("本地匹配", "local match"), matched_n, ch("条（点击「清除本地筛选」可查看全部）", "shown (Clear local filter to see all)")),
                            Severity::Warning,
                        );
                    }
                }
                Err(e) => {
                    view.notice = Some((true, e.clone()));
                    view.toast(cx, short_text(&e, 120), Severity::Danger);
                }
            }
            cx.notify();
        });
    }
}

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

pub fn render(topic_name: &str, app: &KafkaApp, cx: &mut Context<KafkaApp>) -> AnyElement {
    let view = cx.entity();
    let tname = topic_name.to_string();

    let v_back = view.clone();
    let t_reload = tname.clone();
    let v_reload = view.clone();

    let tabs_bar = Tabs::new(
        "td-tabs",
        [
            Choice::new("messages", ch("消息浏览", "Messages")),
            Choice::new("partitions", ch("分区与 Offset", "Partitions")),
            Choice::new("configs", ch("Topic 配置", "Configs")),
        ],
        app.topic_detail_tab.clone(),
    )
    .on_change({
        let v = view.clone();
        move |val, _, cx| {
            let val_s = val.to_string();
            v.update(cx, |v, cx| {
                v.topic_detail_tab = val_s;
                cx.notify();
            });
        }
    });

    let header_bar = div()
        .flex()
        .flex_wrap()
        .items_center()
        .justify_between()
        .gap_3()
        .child(
            div()
                .flex()
                .min_w_0()
                .items_center()
                .gap_3()
                .child(Button::new("td-back", ch("返回", "Back")).icon(IconName::ArrowLeft).variant(ButtonVariant::Secondary).size(ControlSize::Sm).on_click(move |_, _, cx| {
                    v_back.update(cx, |v, cx| {
                        v.page = crate::app::Page::Topics;
                        v.load_topics(cx);
                    });
                }))
                .child(
                    div()
                        .text_size(px(16.0))
                        .font_weight(FontWeight::SEMIBOLD)
                        .overflow_hidden()
                        .whitespace_nowrap()
                        .text_ellipsis()
                        .max_w(px(460.0))
                        .child(tname.clone()),
                ),
        )
        .child(
            Button::new("td-reload", ch("刷新", "Refresh"))
                .icon(IconName::RefreshCw)
                .variant(ButtonVariant::Secondary)
                .size(ControlSize::Sm)
                .on_click(move |_, _, cx| {
                    v_reload.update(cx, |v, cx| {
                        v.load_topic_meta(&t_reload, cx);
                        v.start_message_fetch(cx, &t_reload);
                    });
                }),
        );

    let mut root = div().flex().flex_col().gap_3().child(header_bar).child(tabs_bar);

    match app.topic_detail_tab.as_str() {
        "partitions" => {
            if let Some(ref detail) = app.topic_detail {
                let mut items: Vec<(i32, i32, String, String, i64, String, String)> = detail.partitions.iter().map(|p| {
                    let off = app.topic_offsets.iter().find(|o| o.partition == p.partition_id);
                    let (low_s, high_s) = off.map(|o| (o.earliest_offset.clone(), o.latest_offset.clone())).unwrap_or_else(|| ("-".into(), "-".into()));
                    let count_n = match (high_s.parse::<i64>(), low_s.parse::<i64>()) {
                        (Ok(h), Ok(l)) => h - l,
                        _ => 0,
                    };
                    let count_s = if off.is_some() { count_n.to_string() } else { "-".to_string() };
                    (p.partition_id, p.leader, low_s, high_s, count_n, count_s, format!("{:?}", p.replicas) + "|" + &format!("{:?}", p.isr))
                }).collect();
                let (sb, sd) = app.tv_sort("td_parts", "part", false);
                items.sort_by(|a, b| {
                    let ord = match sb.as_str() {
                        "leader" => a.1.cmp(&b.1),
                        "low" => cmp_num_str(&a.2, &b.2, false),
                        "high" => cmp_num_str(&a.3, &b.3, false),
                        "count" => a.4.cmp(&b.4),
                        _ => a.0.cmp(&b.0),
                    };
                    if sd { ord.reverse() } else { ord }
                });
                let total = items.len();
                let page_items = app.page_slice("td_parts", items);
                let rows: Vec<Vec<AnyElement>> = page_items.into_iter().map(|(pid, leader, low_s, high_s, _cn, count_s, rep_isr)| {
                    let mut parts = rep_isr.split('|');
                    let rep_s = parts.next().unwrap_or("").to_string();
                    let isr_s = parts.next().unwrap_or("").to_string();
                    vec![
                        div().font_weight(gpui::FontWeight::MEDIUM).child(pid.to_string()).into_any_element(),
                        div().child(leader.to_string()).into_any_element(),
                        div().child(rep_s).into_any_element(),
                        div().child(isr_s).into_any_element(),
                        div().child(low_s).into_any_element(),
                        div().child(high_s).into_any_element(),
                        div().child(count_s).into_any_element(),
                    ]
                }).collect();
                let cols = vec![
                    Column::new(ch("分区", "Partition"), "part", ColWidth::Fixed(90.0)),
                    Column::new("Leader", "leader", ColWidth::Fixed(90.0)),
                    Column::new(ch("副本", "Replicas"), "", ColWidth::Fixed(150.0)),
                    Column::new("ISR", "", ColWidth::Fixed(150.0)),
                    Column::new("Earliest", "low", ColWidth::Fixed(140.0)),
                    Column::new("Latest", "high", ColWidth::Fixed(140.0)),
                    Column::new(ch("消息数量", "Messages"), "count", ColWidth::Flex),
                ];
                root = root.child(section_card(ch("分区与副本信息", "Partitions & Replicas"), render_paged_table(app, cx, "td_parts", cols, rows, total, &sb, sd, ch("无分区数据", "No partitions")), cx));
            } else {
                root = root.child(section_card(ch("分区信息", "Partitions"), muted_hint(ch("正在加载分区元数据…", "Loading partition metadata..."), cx), cx));
            }
        }
        "configs" => {
            let cfg_q = app.td_cfg_search_text.to_lowercase();
            let mut filtered: Vec<_> = app.topic_configs.iter().filter(|c| cfg_q.is_empty() || c.name.to_lowercase().contains(&cfg_q)).cloned().collect();
            let (sb, sd) = app.tv_sort("td_configs", "name", false);
            filtered.sort_by(|a, b| {
                let ord = match sb.as_str() {
                    "value" => cmp_text(a.value.as_deref().unwrap_or(""), b.value.as_deref().unwrap_or(""), false),
                    "source" => cmp_text(&a.source, &b.source, false),
                    _ => cmp_text(&a.name, &b.name, false),
                };
                if sd { ord.reverse() } else { ord }
            });
            let total = filtered.len();
            let page_items = app.page_slice("td_configs", filtered);
            let rows: Vec<Vec<AnyElement>> = page_items.into_iter().map(|c| vec![
                div().font_weight(gpui::FontWeight::MEDIUM).child(c.name.clone()).into_any_element(),
                div().child(c.value.clone().unwrap_or_else(|| "-".into())).into_any_element(),
                div().child(c.source.clone()).into_any_element(),
                cell_badge(if c.is_default { ch("默认", "Default") } else { ch("自定义", "Custom") }, if c.is_default { Tone::Neutral } else { Tone::Info }).into_any_element(),
            ]).collect();
            let cols = vec![
                Column::new(ch("配置项", "Config"), "name", ColWidth::Fixed(280.0)),
                Column::new(ch("当前值", "Value"), "value", ColWidth::Flex),
                Column::new(ch("来源", "Source"), "source", ColWidth::Fixed(150.0)),
                Column::new(ch("属性", "Flags"), "", ColWidth::Fixed(110.0)),
            ];
            let card = div()
                .flex()
                .flex_col()
                .gap_3()
                .child(
                    div()
                        .flex()
                        .items_center()
                        .justify_between()
                        .child(div().w(px(320.0)).child(Input::new(&app.td_cfg_search)))
                        .child(muted_hint(format!("{} {}", ch("共", "Total"), format!("{} 项配置", total)), cx)),
                )
                .child(render_paged_table(app, cx, "td_configs", cols, rows, total, &sb, sd, ch("无匹配配置项", "No matching configs")));
            root = root.child(section_card(ch("Topic 配置（只读）", "Topic Configs (read-only)"), card, cx));
        }
        _ => {
            let mut filtered: Vec<ConsumedMessage> = if app.msg_local_search_text.trim().is_empty() {
                app.td_messages.clone()
            } else {
                let q = app.msg_local_search_text.to_lowercase();
                app.td_messages.iter().filter(|m| local_filter_matches(m, &q)).cloned().collect()
            };
            let (sb, sd) = app.tv_sort("td_msgs", "timestamp", true);
            filtered.sort_by(|a, b| {
                let ord = match sb.as_str() {
                    "partition" => a.partition.cmp(&b.partition).then_with(|| a.offset.parse::<i64>().unwrap_or(0).cmp(&b.offset.parse::<i64>().unwrap_or(0))),
                    "offset" => cmp_num_str(&a.offset, &b.offset, false),
                    "key" => cmp_text(a.key.as_deref().unwrap_or(""), b.key.as_deref().unwrap_or(""), false),
                    "value" => cmp_text(&a.value, &b.value, false),
                    _ => a.timestamp.cmp(&b.timestamp).then_with(|| cmp_num_str(&a.offset, &b.offset, false)),
                };
                if sd { ord.reverse() } else { ord }
            });

            let total_filtered = filtered.len();
            let total_loaded = app.td_messages.len();
            let page_items = app.page_slice("td_msgs", filtered);
            let mut rows: Vec<Vec<AnyElement>> = Vec::with_capacity(page_items.len());
            for (i, m) in page_items.into_iter().enumerate() {
                let clone_for_detail = m.clone();
                let v_det = view.clone();
                let key_str = m.key.clone().unwrap_or_else(|| "-".to_string());
                let val_cell = if m.value_base64.is_some() {
                    div().flex().gap_2().items_center().w_full().min_w_0().overflow_hidden().child(Badge::new(ch("二进制", "Base64")).tone(Tone::Warning)).child(div().flex_1().min_w_0().overflow_hidden().text_ellipsis().whitespace_nowrap().child(short_text(&m.value, 80))).into_any_element()
                } else {
                    div().w_full().min_w_0().overflow_hidden().text_ellipsis().whitespace_nowrap().child(m.value.clone()).into_any_element()
                };
                rows.push(vec![
                    div().w_full().min_w_0().overflow_hidden().text_ellipsis().whitespace_nowrap().child(crate::ui_helpers::fmt_ts(m.timestamp)).into_any_element(),
                    div().w_full().min_w_0().overflow_hidden().child(m.partition.to_string()).into_any_element(),
                    div().w_full().min_w_0().overflow_hidden().child(m.offset.clone()).into_any_element(),
                    div().w_full().min_w_0().overflow_hidden().text_ellipsis().whitespace_nowrap().child(key_str).into_any_element(),
                    val_cell,
                    Button::new(format!("td-msg-{i}"), ch("详情", "Details")).variant(ButtonVariant::Link).size(ely_core::theme::ControlSize::Sm).on_click(move |_, _, cx| {
                        v_det.update(cx, |v, cx| v.open_message_detail(&clone_for_detail, cx));
                    }).into_any_element(),
                ]);
            }
            let msg_cols = vec![
                Column::new(ch("时间戳", "Timestamp"), "timestamp", ColWidth::Fixed(184.0)),
                Column::new(ch("分区", "Partition"), "partition", ColWidth::Fixed(56.0)),
                Column::new("Offset", "offset", ColWidth::Fixed(96.0)),
                Column::new("Key", "key", ColWidth::Fixed(180.0)),
                Column::new("Value", "value", ColWidth::Flex),
                Column::new(ch("操作", "Actions"), "", ColWidth::Fixed(76.0)),
            ];

            let (query_row, adv_panel) = build_query_form(app, cx, view.clone(), topic_name);

            let filter_active = !app.msg_local_search_text.trim().is_empty();
            let stats_left = div()
                .flex()
                .flex_wrap()
                .items_center()
                .gap_2()
                .child(muted_hint(format!("{} {} · {} {} 条", ch("已加载", "Loaded"), total_loaded, ch("本地匹配", "Matched"), total_filtered), cx));
            let stats_left = if filter_active {
                let v_clear = view.clone();
                stats_left
                    .child(Badge::new(ch("本地筛选中", "Filter active")).tone(Tone::Warning))
                    .child(
                        Button::new("td-clear-local-filter", ch("清除本地筛选", "Clear local filter"))
                            .variant(ButtonVariant::Link)
                            .size(ControlSize::Sm)
                            .on_click(move |_, _, cx| {
                                v_clear.update(cx, |v, cx| {
                                    v.set_input(&v.msg_local_search, "", cx);
                                    v.msg_local_search_text = String::new();
                                    v.tv_reset_page("td_msgs");
                                    cx.notify();
                                });
                            }),
                    )
            } else {
                stats_left
            };

            let list_toolbar = div()
                .flex()
                .flex_wrap()
                .items_center()
                .justify_between()
                .gap_3()
                .child(stats_left)
                .child(
                    div()
                        .flex()
                        .items_center()
                        .gap_3()
                        .child(div().w(px(260.0)).child(Input::new(&app.msg_local_search).size(ControlSize::Sm)))
                        .child(render_compact_pager(app, cx, "td_msgs", total_filtered)),
                );

            let colors = cx.theme().colors.clone();
            let query_card = div()
                .flex()
                .flex_col()
                .gap_3()
                .p_3()
                .w_full()
                .min_w_0()
                .rounded_lg()
                .border_1()
                .border_color(colors.border)
                .bg(colors.surface)
                .child(query_row)
                .children(adv_panel);

            let msg_card_body = div()
                .flex()
                .flex_col()
                .gap_2()
                .child(list_toolbar)
                .child(render_paged_table(app, cx, "td_msgs", msg_cols, rows, total_filtered, &sb, sd, if app.td_loading_msgs {
                    ch("正在拉取消息，请稍候…", "Loading messages...")
                } else if filter_active && total_loaded > 0 {
                    ch("本地筛选词没有匹配当前已加载消息，点击上方「清除本地筛选」即可查看", "Local filter matched none of the loaded messages; click Clear local filter")
                } else {
                    ch("当前条件下暂无消息，可调整分区或 Offset 后点击「查询消息」", "No messages for current query options; adjust partition or offset and click Query")
                }));

            root = root.child(query_card).child(section_card(ch("消息列表", "Messages"), msg_card_body, cx));
        }
    }

    page_scroll("td-scroll", root).into_any_element()
}

fn build_query_form(app: &KafkaApp, cx: &mut Context<KafkaApp>, view: gpui::Entity<KafkaApp>, topic_name: &str) -> (gpui::Div, Option<gpui::Div>) {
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
        .size(ControlSize::Sm)
        .on_change({
            let v = view.clone();
            move |val, _, cx| v.update(cx, |v, cx| { v.td_part_sel = val.to_string(); v.tv_reset_page("td_msgs"); cx.notify(); })
        });

    let export_btn = Button::new("td-export-view", ch("导出本次结果", "Export"))
        .variant(ButtonVariant::Secondary)
        .size(ControlSize::Sm)
        .disabled(app.td_messages.is_empty())
        .on_click(move |_, _, cx| {
            let msgs = v_export_msgs.read(cx).td_messages.clone();
            v_export_msgs.update(cx, |v, cx| export_messages_jsonl(v, cx, &msgs));
        });

    let fetch_btn = Button::new("td-fetch-btn", ch("查询消息", "Query"))
        .primary()
        .size(ControlSize::Sm)
        .loading(app.td_loading_msgs)
        .on_click(move |_, _, cx| {
            v_fetch.update(cx, |v, cx| v.start_message_fetch(cx, &tn_fetch));
        });

    let adv_count = [app.td_regex, app.td_from_beginning, app.td_read_committed]
        .into_iter()
        .filter(|on| *on)
        .count();

    let adv_btn = {
        let v = view.clone();
        Button::new("td-adv-toggle", if app.td_adv_filter_open { ch("收起筛选", "Hide filters") } else { ch("高级筛选", "Filters") })
            .trailing_icon(if app.td_adv_filter_open { IconName::ChevronUp } else { IconName::ChevronDown })
            .variant(ButtonVariant::Secondary)
            .size(ControlSize::Sm)
            .on_click(move |_, _, cx| v.update(cx, |v, cx| { v.td_adv_filter_open = !v.td_adv_filter_open; cx.notify(); }))
    };

    let adv_entry = div()
        .flex()
        .items_center()
        .gap_1p5()
        .child(adv_btn)
        .children((adv_count > 0).then(|| Badge::new(adv_count.to_string()).tone(Tone::Info)));

    let query_row = div()
        .flex()
        .flex_wrap()
        .items_center()
        .gap_2()
        .child(div().w(px(150.0)).child(part_sel))
        .child(div().w(px(160.0)).child(Input::new(&app.td_fetch_offset).size(ControlSize::Sm)))
        .child(
            div()
                .flex()
                .items_center()
                .gap_1p5()
                .child(muted_hint(ch("条数", "Count"), cx))
                .child(div().w(px(76.0)).child(Input::new(&app.td_fetch_limit).size(ControlSize::Sm))),
        )
        .child(fetch_btn)
        .child(adv_entry)
        .child(export_btn);

    let adv_panel = if app.td_adv_filter_open {
        let v_fb = view.clone();
        let v_rx = view.clone();
        let v_rc = view.clone();
        Some(
            div()
                .flex()
                .flex_col()
                .gap_2p5()
                .p_3()
                .rounded_lg()
                .bg(cx.theme().colors.sunken)
                .child(
                    div()
                        .flex()
                        .flex_wrap()
                        .gap_3()
                        .child(div().w(px(220.0)).child(labeled_field(ch("Key 过滤", "Key Filter"), Input::new(&app.td_fetch_key).size(ControlSize::Sm), cx)))
                        .child(div().w(px(240.0)).child(labeled_field(ch("Value 过滤", "Value Filter"), Input::new(&app.td_fetch_val).size(ControlSize::Sm), cx)))
                        .child(div().w(px(170.0)).child(labeled_field("结束 Offset", Input::new(&app.td_fetch_end).size(ControlSize::Sm), cx)))
                        .child(div().w(px(240.0)).child(labeled_field(ch("起始时间", "Start Time"), Input::new(&app.td_fetch_ts).size(ControlSize::Sm), cx))),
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
    } else {
        None
    };

    (query_row, adv_panel)
}

pub fn export_messages_jsonl(app: &mut KafkaApp, cx: &mut Context<KafkaApp>, messages: &[ConsumedMessage]) {
    if messages.is_empty() {
        return;
    }
    let msgs = messages.to_vec();
    app.prompt_save_path(cx, "messages.jsonl", move |v, path_str, cx| {
        let msgs_c = msgs.clone();
        v.spawn_bg(
            cx,
            async move {
                tokio::task::spawn_blocking(move || -> Result<usize, String> {
                    use std::io::Write;
                    let file = std::fs::File::create(&path_str).map_err(|e| format!("{path_str}: {e}"))?;
                    let mut w = std::io::BufWriter::new(file);
                    let mut n = 0usize;
                    for m in &msgs_c {
                        let line = serde_json::to_string(m).map_err(|e| e.to_string())?;
                        writeln!(w, "{line}").map_err(|e| e.to_string())?;
                        n += 1;
                    }
                    w.flush().map_err(|e| e.to_string())?;
                    Ok(n)
                })
                .await
                .map_err(|e| e.to_string())?
            },
            move |view, res, cx| {
                match res {
                    Ok(n) => view.toast(cx, format!("{} {} {}", ch("已导出", "Exported"), n, ch("条消息", "messages")), Severity::Success),
                    Err(e) => view.toast(cx, format!("{}: {e}", ch("导出失败", "Export failed")), Severity::Danger),
                }
            },
        );
    });
}
