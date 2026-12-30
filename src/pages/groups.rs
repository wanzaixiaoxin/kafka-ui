use ely_core::buttons::{Button, ButtonVariant};
use ely_core::data_display::{Badge, Tone};
use ely_core::forms::{Choice, Input, Select, Switch};
use ely_core::navigation::Tabs;
use ely_core::primitives::IconName;
use ely_core::theme::ActiveTheme;
use gpui::{AnyElement, Context, IntoElement, ParentElement, Styled, div, px};

use crate::app::KafkaApp;
use crate::datatable::{cmp_num_str, cmp_text, render_paged_table, ColWidth, Column};
use crate::pages::topic_detail::read_text;
use crate::ui_helpers::{cell_badge, group_state_tone, lag_tone, labeled_field, muted_hint, section_card, short_text};
use crate::i18n::ch;
use super::{page_scroll, page_title};

pub fn render(app: &KafkaApp, cx: &mut Context<KafkaApp>) -> AnyElement {
    let view = cx.entity();
    let v_hide = view.clone();
    let q = app.group_search_text.to_lowercase();

    let mut root = div().flex().flex_col().gap_3();
    root = root.child(
        div()
            .flex()
            .flex_wrap()
            .items_center()
            .justify_between()
            .gap_2()
            .child(page_title(ch("消费者组", "Consumer Groups")))
            .child(
                div()
                    .flex()
                    .items_center()
                    .gap_2()
                    .child(div().w(px(280.0)).child(Input::new(&app.group_search)))
                    .child(
                        Switch::new("grp-hide-empty", app.groups_hide_empty)
                            .label(ch("隐藏空组", "Hide empty groups"))
                            .on_change(move |on, _, cx| {
                                v_hide.update(cx, |v, cx| {
                                    v.groups_hide_empty = on;
                                    v.tv_reset_page("groups");
                                    cx.notify();
                                });
                            }),
                    )
                    .child(Button::new("grp-refresh", ch("刷新", "Refresh")).icon(IconName::RefreshCw).on_click({
                        let v = view.clone();
                        move |_, _, cx| v.update(cx, |v, cx| { v.tv_reset_page("groups"); v.load_groups(cx); })
                    })),
            ),
    );

    if app.active_conn_id.is_none() {
        root = root.child(section_card(ch("未选择连接", "No Connection Selected"), muted_hint(ch("请先激活一个 Kafka 连接。", "Activate a Kafka connection first."), cx), cx));
        return page_scroll("grp-scroll", root).into_any_element();
    }

    let mut filtered: Vec<_> = app
        .groups
        .iter()
        .filter(|g| !(app.groups_hide_empty && (g.members == 0 || g.state.eq_ignore_ascii_case("empty"))))
        .filter(|g| q.is_empty() || g.group_id.to_lowercase().contains(&q))
        .cloned()
        .collect();
    let (sb, sd) = app.tv_sort("groups", "group_id", false);
    filtered.sort_by(|a, b| {
        let ord = match sb.as_str() {
            "state" => a.state.cmp(&b.state).then_with(|| a.group_id.cmp(&b.group_id)),
            "members" => a.members.cmp(&b.members).then_with(|| a.group_id.cmp(&b.group_id)),
            "protocol" => a.protocol.cmp(&b.protocol).then_with(|| a.group_id.cmp(&b.group_id)),
            _ => cmp_text(&a.group_id, &b.group_id, false),
        };
        if sd { ord.reverse() } else { ord }
    });

    let total = filtered.len();
    let page_items = app.page_slice("groups", filtered);
    let mut rows: Vec<Vec<AnyElement>> = Vec::with_capacity(page_items.len());
    for (i, g) in page_items.into_iter().enumerate() {
        let gid = g.group_id.clone();
        let v_det = view.clone();
        rows.push(vec![
            div().font_weight(gpui::FontWeight::MEDIUM).child(short_text(&g.group_id, 50)).into_any_element(),
            cell_badge(g.state.clone(), group_state_tone(&g.state)).into_any_element(),
            div().child(g.members.to_string()).into_any_element(),
            div().child(short_text(&g.protocol, 40)).into_any_element(),
            Button::new(format!("gd-{i}"), ch("详情与 Lag", "Details & Lag")).variant(ButtonVariant::Link).size(ely_core::theme::ControlSize::Sm).on_click(move |_, _, cx| {
                v_det.update(cx, |v, cx| v.open_group_detail(&gid, cx));
            }).into_any_element(),
        ]);
    }

    let cols = vec![
        Column::new("Group ID", "group_id", ColWidth::Flex),
        Column::new(tr_lbl_state(), "state", ColWidth::Fixed(140.0)),
        Column::new(ch("成员数", "Members"), "members", ColWidth::Fixed(100.0)),
        Column::new(ch("协议", "Protocol"), "protocol", ColWidth::Fixed(140.0)),
        Column::new(ch("操作", "Actions"), "", ColWidth::Fixed(140.0)),
    ];

    let card = section_card(
        ch("消费者组列表", "Consumer Groups"),
        render_paged_table(app, cx, "groups", cols, rows, total, &sb, sd, ch("未找到消费者组（可点击刷新）", "No consumer groups found (try Refresh)")),
        cx,
    );
    root = root.child(card);
    page_scroll("grp-scroll", root).into_any_element()
}

fn tr_lbl_state() -> &'static str {
    ch("状态", "State")
}

fn format_assignments(assignments: &[String]) -> String {
    if assignments.is_empty() {
        return "-".to_string();
    }
    let mut by_topic: std::collections::BTreeMap<String, Vec<i32>> = std::collections::BTreeMap::new();
    for a in assignments {
        if let Some((t, p)) = a.rsplit_once(':') {
            by_topic.entry(t.to_string()).or_default().push(p.parse::<i32>().unwrap_or(-1));
        }
    }
    let parts: Vec<String> = by_topic
        .into_iter()
        .map(|(t, mut ps)| {
            ps.sort();
            let list: Vec<String> = ps.into_iter().map(|p| p.to_string()).collect();
            format!("{}[{}]", t, list.join(","))
        })
        .collect();
    parts.join(", ")
}

pub fn render_detail(gid: &str, app: &KafkaApp, cx: &mut Context<KafkaApp>) -> AnyElement {
    let view = cx.entity();
    let gid_s = gid.to_string();

    let v_back = view.clone();
    let v_reload = view.clone();

    let mut root = div().flex().flex_col().gap_3();

    root = root.child(
        div()
            .flex()
            .items_center()
            .justify_between()
            .child(
                div()
                    .flex()
                    .items_center()
                    .gap_3()
                    .child(Button::new("gd-back", ch("← 返回列表", "← Back")).on_click(move |_, _, cx| {
                        v_back.update(cx, |v, cx| {
                            v.page = crate::app::Page::Groups;
                            v.load_groups(cx);
                        });
                    }))
                    .child(page_title(&format!("Group: {gid_s}"))),
            )
            .child(Button::new("gd-reload", ch("刷新详情", "Refresh")).icon(IconName::RefreshCw).on_click({
                let g_reload = gid.to_string();
                move |_, _, cx| {
                    v_reload.update(cx, |v, cx| {
                        let t = read_text(&v.gd_topic_filter, cx);
                        let filter = if t.trim().is_empty() { None } else { Some(t) };
                        v.load_group_detail_inner(g_reload.clone(), filter, cx);
                    });
                }
            })),
    );

    let tabs_bar = Tabs::new(
        "gd-tabs",
        [
            Choice::new("offsets", "Offset & Lag"),
            Choice::new("members", ch("组成员", "Members")),
        ],
        app.group_detail_tab.clone(),
    )
    .on_change({
        let v = view.clone();
        move |val, _, cx| {
            let val_s = val.to_string();
            v.update(cx, |v, cx| {
                v.group_detail_tab = val_s;
                cx.notify();
            });
        }
    });

    root = root.child(tabs_bar);

    let Some(ref detail) = app.group_detail else {
        root = root.child(section_card(ch("加载中", "Loading"), muted_hint(ch("正在查询消费者组信息与消费滞后（Lag）…", "Loading group info and lag..."), cx), cx));
        return page_scroll("gd-scroll", root).into_any_element();
    };

    let meta_item = |label: &str, value: String| {
        div()
            .flex()
            .items_center()
            .gap_1p5()
            .child(muted_hint(label.to_string(), cx))
            .child(div().text_size(px(13.0)).font_weight(gpui::FontWeight::MEDIUM).text_color(cx.theme().colors.fg).child(value))
    };

    let mut info_strip = div()
        .flex()
        .flex_wrap()
        .items_center()
        .gap_4()
        .child(Badge::new(detail.state.clone()).tone(group_state_tone(&detail.state)));
    if !detail.group_type.is_empty() {
        info_strip = info_strip.child(Badge::new(detail.group_type.clone()).tone(Tone::Info));
    }
    info_strip = info_strip
        .child(meta_item(ch("协议", "Protocol"), if detail.protocol.is_empty() { "-".into() } else { detail.protocol.clone() }))
        .child(meta_item(ch("活跃成员", "Active members"), detail.members.len().to_string()));
    if !detail.coordinator.is_empty() {
        info_strip = info_strip.child(meta_item("Coordinator", detail.coordinator.clone()));
    }

    root = root.child(info_strip);

    match app.group_detail_tab.as_str() {
        "members" => {
            let mut members = detail.members.clone();
            let (sb, sd) = app.tv_sort("gd_members", "client", false);
            members.sort_by(|a, b| {
                let ord = match sb.as_str() {
                    "member" => cmp_text(&a.member_id, &b.member_id, false),
                    "host" => cmp_text(&a.host, &b.host, false),
                    "parts" => a.assignments.len().cmp(&b.assignments.len()),
                    _ => cmp_text(&a.client_id, &b.client_id, false),
                };
                if sd { ord.reverse() } else { ord }
            });
            let total = members.len();
            let page_items = app.page_slice("gd_members", members);
            let rows: Vec<Vec<AnyElement>> = page_items.into_iter().map(|m| vec![
                div().w_full().min_w_0().overflow_hidden().text_ellipsis().whitespace_nowrap().child(m.client_id.clone()).into_any_element(),
                div().w_full().min_w_0().overflow_hidden().text_ellipsis().whitespace_nowrap().child(m.member_id.clone()).into_any_element(),
                div().w_full().min_w_0().overflow_hidden().text_ellipsis().whitespace_nowrap().child(m.host.clone()).into_any_element(),
                div().w_full().child(m.assignments.len().to_string()).into_any_element(),
                div().w_full().min_w_0().overflow_hidden().text_ellipsis().whitespace_nowrap().child(short_text(&format_assignments(&m.assignments), 240)).into_any_element(),
            ]).collect();
            let cols = vec![
                Column::new("Client ID", "client", ColWidth::Flex),
                Column::new("Member ID", "member", ColWidth::Fixed(210.0)),
                Column::new("Host", "host", ColWidth::Fixed(170.0)),
                Column::new(ch("分区数", "Parts"), "parts", ColWidth::Fixed(80.0)),
                Column::new(ch("分配分区明细", "Assigned Partitions"), "", ColWidth::Flex),
            ];
            root = root.child(section_card(ch("组成员列表", "Members"), render_paged_table(app, cx, "gd_members", cols, rows, total, &sb, sd, ch("暂无成员（组当前无活跃消费者）", "No active members in this group")), cx));
        }
        _ => {
            let lag_filter_choices = vec![
                Choice::new("all", ch("全部 Lag", "All Lag")),
                Choice::new("gt0", ch("Lag > 0", "Lag > 0")),
                Choice::new("ge100", ch("Lag ≥ 100", "Lag ≥ 100")),
                Choice::new("ge1000", ch("Lag ≥ 1000", "Lag ≥ 1000")),
            ];
            let lag_sel = Select::new("gd-lag-filter", lag_filter_choices)
                .selected(app.gd_lag_filter.clone())
                .on_change({
                    let v = view.clone();
                    move |val, _, cx| v.update(cx, |v, cx| {
                        v.gd_lag_filter = val.to_string();
                        v.tv_reset_page("gd_offsets");
                        cx.notify();
                    })
                });

            let total_lag: i64 = detail.offsets.iter().filter_map(|o| o.lag.parse::<i64>().ok()).sum();
            let g_filter = gid.to_string();

            let filter_bar = div()
                .flex()
                .flex_wrap()
                .items_end()
                .justify_between()
                .gap_3()
                .child(
                    div()
                        .flex()
                        .flex_wrap()
                        .items_end()
                        .gap_3()
                        .child(div().w(px(300.0)).child(labeled_field(ch("Topic 过滤（点按钮远端重查）", "Topic filter (re-query)"), Input::new(&app.gd_topic_filter), cx)))
                        .child(Button::new("gd-filter-apply", ch("重查", "Query")).on_click({
                            let v_btn = view.clone();
                            move |_, _, cx| {
                                v_filter_update(&v_btn, cx, g_filter.clone());
                            }
                        })),
                )
                .child(
                    div()
                        .flex()
                        .items_end()
                        .gap_3()
                        .child(div().w(px(170.0)).child(labeled_field(ch("本地 Lag 阈值筛选", "Local Lag filter"), lag_sel, cx)))
                        .child(
                            div()
                                .pb_1()
                                .flex()
                                .items_center()
                                .gap_2()
                                .child(muted_hint(ch("总积压:", "Total Lag:"), cx))
                                .child(Badge::new(total_lag.to_string()).tone(lag_tone(&total_lag.to_string()))),
                        ),
                );

            let min_lag: i64 = match app.gd_lag_filter.as_str() {
                "gt0" => 1,
                "ge100" => 100,
                "ge1000" => 1000,
                _ => i64::MIN,
            };
            let mut filtered: Vec<_> = detail.offsets.iter().filter(|o| o.lag.parse::<i64>().unwrap_or(0) >= min_lag).cloned().collect();
            let (sb, sd) = app.tv_sort("gd_offsets", "lag", true);
            filtered.sort_by(|a, b| {
                let ord = match sb.as_str() {
                    "topic" => cmp_text(&a.topic, &b.topic, false).then_with(|| a.partition.cmp(&b.partition)),
                    "partition" => a.partition.cmp(&b.partition),
                    "committed" => cmp_num_str(&a.current_offset, &b.current_offset, false),
                    "high" => cmp_num_str(&a.log_end_offset, &b.log_end_offset, false),
                    _ => cmp_num_str(&a.lag, &b.lag, false).then_with(|| a.topic.cmp(&b.topic)),
                };
                if sd { ord.reverse() } else { ord }
            });

            let total = filtered.len();
            let page_items = app.page_slice("gd_offsets", filtered);
            let rows: Vec<Vec<AnyElement>> = page_items.into_iter().map(|o| vec![
                div().child(o.topic.clone()).into_any_element(),
                div().child(o.partition.to_string()).into_any_element(),
                div().child(o.current_offset.clone()).into_any_element(),
                div().child(o.log_end_offset.clone()).into_any_element(),
                cell_badge(&o.lag, lag_tone(&o.lag)).into_any_element(),
            ]).collect();

            let cols = vec![
                Column::new("Topic", "topic", ColWidth::Flex),
                Column::new(ch("分区", "Partition"), "partition", ColWidth::Fixed(90.0)),
                Column::new("Committed", "committed", ColWidth::Fixed(150.0)),
                Column::new("Log End", "high", ColWidth::Fixed(140.0)),
                Column::new("Lag", "lag", ColWidth::Fixed(130.0)),
            ];

            let card_body = div()
                .flex()
                .flex_col()
                .gap_3()
                .child(filter_bar)
                .child(muted_hint(format!("{} · {}", format!("{} {} / {}", ch("符合阈值", "Matching"), total, ch("个分区", "partitions")), ch("点击 Lag 表头可按积压大小升降序排列", "Click Lag header to sort by backlog")), cx))
                .child(render_paged_table(app, cx, "gd_offsets", cols, rows, total, &sb, sd, ch("没有符合当前 Lag 阈值的分区", "No partitions match current Lag filter")));

            root = root.child(section_card(ch("分区消费进度", "Partition Offsets"), card_body, cx));
        }
    }

    page_scroll("gd-scroll", root).into_any_element()
}

fn v_filter_update(v: &gpui::Entity<KafkaApp>, cx: &mut gpui::App, gid: String) {
    v.update(cx, |v, cx| {
        let t = read_text(&v.gd_topic_filter, cx);
        let filter = if t.trim().is_empty() { None } else { Some(t) };
        v.tv_reset_page("gd_offsets");
        v.load_group_detail_inner(gid, filter, cx);
    });
}
