use crate::i18n::ch;
use ely_core::buttons::{Button, ButtonVariant};
use ely_core::data_display::Badge;
use ely_core::forms::Input;
use ely_core::primitives::IconName;
use ely_core::tables::Table;
use gpui::{AnyElement, Context, IntoElement, ParentElement, Styled, div, px};

use crate::app::KafkaApp;
use crate::pages::topic_detail::read_text;
use crate::ui_helpers::{group_state_tone, lag_tone, labeled_field, muted_hint, section_card, short_text};
use super::{page_scroll, page_title};

pub fn render(app: &KafkaApp, cx: &mut Context<KafkaApp>) -> AnyElement {
    let view = cx.entity();
    let q = app.group_search_text.to_lowercase();

    let mut root = div().flex().flex_col().gap_3();
    root = root.child(
        div()
            .flex()
            .items_center()
            .justify_between()
            .child(page_title(ch("消费者组", "Consumer Groups")).child(muted_hint(ch("查看消费组的消费进度（Lag）、成员与状态", "Inspect consumer group lag, members and state"), cx)))
            .child(
                div()
                    .flex()
                    .items_center()
                    .gap_2()
                    .child(div().w(px(280.0)).child(Input::new(&app.group_search)))
                    .child(Button::new("grp-refresh", ch("刷新", "Refresh")).icon(IconName::RefreshCw).on_click({
                        let v = view.clone();
                        move |_, _, cx| v.update(cx, |v, cx| v.load_groups(cx))
                    })),
            ),
    );

    if app.active_conn_id.is_none() {
        root = root.child(section_card(ch("未选择连接", "No Connection Selected"), muted_hint(ch("请先激活一个 Kafka 连接。", "Activate a Kafka connection first."), cx), cx));
        return page_scroll("grp-scroll", root).into_any_element();
    }

    let filtered: Vec<_> = app.groups.iter().filter(|g| q.is_empty() || g.group_id.to_lowercase().contains(&q)).collect();
    if filtered.is_empty() {
        root = root.child(section_card(ch("消费者组列表", "Consumer Groups"), muted_hint(ch("未找到消费者组（可点击刷新重新获取）", "No consumer groups found (click Refresh)"), cx), cx));
        return page_scroll("grp-scroll", root).into_any_element();
    }

    let mut table = Table::new(["Group ID", ch("状态", "State"), ch("成员数", "Members"), ch("分配协议", "Protocol"), ch("操作", "Actions")]);
    for (i, g) in filtered.into_iter().enumerate() {
        let gid = g.group_id.clone();
        let v_det = view.clone();
        table = table.row([
            div().child(short_text(&g.group_id, 40)).into_any_element(),
            div().child(Badge::new(g.state.clone()).tone(group_state_tone(&g.state))).into_any_element(),
            div().child(g.members.to_string()).into_any_element(),
            div().child(g.protocol.clone()).into_any_element(),
            Button::new(format!("gd-{i}"), ch("查看详情与 Lag", "View Lag & Details")).variant(ButtonVariant::Primary).on_click(move |_, _, cx| {
                v_det.update(cx, |v, cx| v.open_group_detail(&gid, cx));
            }).into_any_element(),
        ]);
    }

    root = root.child(section_card(ch("消费者组列表", "Consumer Groups"), crate::ui_helpers::table_scroll("grp-list-tbl", table), cx));
    page_scroll("grp-scroll", root).into_any_element()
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

    let tab_btn = |id: &'static str, key: &str, label: &str| {
        let v = view.clone();
        let key_s = key.to_string();
        let active = app.group_detail_tab == key;
        Button::new(id, label.to_string())
            .variant(if active { ButtonVariant::Primary } else { ButtonVariant::Secondary })
            .on_click(move |_, _, cx| {
                let key_c = key_s.clone();
                v.update(cx, |v, cx| {
                    v.group_detail_tab = key_c;
                    cx.notify();
                });
            })
    };

    root = root.child(
        div()
            .flex()
            .gap_2()
            .child(tab_btn("gd-tab-offsets", "offsets", "Offset & Lag"))
            .child(tab_btn("gd-tab-members", "members", ch("组成员", "Members"))),
    );

    let Some(ref detail) = app.group_detail else {
        root = root.child(section_card(ch("加载中", "Loading"), muted_hint(ch("正在查询消费者组信息与消费滞后（Lag）…", "Loading group info and lag..."), cx), cx));
        return page_scroll("gd-scroll", root).into_any_element();
    };

    let info_strip = div()
        .flex()
        .flex_wrap()
        .items_center()
        .gap_3()
        .child(Badge::new(detail.state.clone()).tone(group_state_tone(&detail.state)))
        .child(div().child(format!("{} {}", ch("协议:", "Protocol:"), if detail.protocol.is_empty() { "-" } else { &detail.protocol })))
        .child(div().child(format!("{} {}", ch("活跃成员:", "Active members:"), detail.members.len())));

    root = root.child(info_strip);

    match app.group_detail_tab.as_str() {
        "members" => {
            let mut mtable = Table::new(["Client ID", "Member ID", "Host"]);
            for m in &detail.members {
                mtable = mtable.row([
                    div().child(m.client_id.clone()).into_any_element(),
                    div().child(short_text(&m.member_id, 36)).into_any_element(),
                    div().child(m.host.clone()).into_any_element(),
                ]);
            }
            root = root.child(section_card(ch("组成员列表", "Members"), crate::ui_helpers::table_scroll("gd-members-tbl", mtable), cx));
        }
        _ => {
            let g_filter = gid.to_string();
            let filter_bar = div()
                .flex()
                .items_end()
                .gap_2()
                .child(div().w(px(340.0)).child(labeled_field(ch("Topic 关键词过滤（大集群加速查询）", "Filter by topic keyword"), Input::new(&app.gd_topic_filter), cx)))
                .child(Button::new("gd-filter-apply", ch("应用过滤并刷新", "Apply Filter")).on_click({
                    let v_btn = view.clone();
                    move |_, _, cx| {
                        v_filter_update(&v_btn, cx, g_filter.clone());
                    }
                }));

            let mut otable = Table::new(["Topic", ch("分区", "Partition"), "Committed Offset", "Log End Offset", "Lag"]);
            for o in &detail.offsets {
                otable = otable.row([
                    div().child(o.topic.clone()).into_any_element(),
                    div().child(o.partition.to_string()).into_any_element(),
                    div().child(o.current_offset.clone()).into_any_element(),
                    div().child(o.log_end_offset.clone()).into_any_element(),
                    div().child(Badge::new(o.lag.clone()).tone(lag_tone(&o.lag))).into_any_element(),
                ]);
            }

            let card_body = div()
                .flex()
                .flex_col()
                .gap_3()
                .child(filter_bar)
                .child(muted_hint(format!("{} · {} ({})", ch("Lag 着色：0=绿、<100=蓝、<1000=橙、≥1000=红", "Lag colors: 0=green, <100=blue, <1000=orange, >=1000=red"), ch("分区数", "Partitions"), detail.offsets.len()), cx))
                .child(crate::ui_helpers::table_scroll("gd-offsets-tbl", otable));

            root = root.child(section_card("Offset & Lag", card_body, cx));
        }
    }

    page_scroll("gd-scroll", root).into_any_element()
}

fn v_filter_update(v: &gpui::Entity<KafkaApp>, cx: &mut gpui::App, gid: String) {
    v.update(cx, |v, cx| {
        let t = read_text(&v.gd_topic_filter, cx);
        let filter = if t.trim().is_empty() { None } else { Some(t) };
        v.load_group_detail_inner(gid, filter, cx);
    });
}
