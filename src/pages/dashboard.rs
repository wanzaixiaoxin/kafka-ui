use crate::i18n::ch;
use ely_core::buttons::Button;
use ely_core::data_display::{Badge, Tone};
use ely_core::primitives::IconName;
use ely_core::tables::Table;
use ely_core::theme::ActiveTheme;
use gpui::{AnyElement, Context, FontWeight, IntoElement, ParentElement, Styled, div, px};

use crate::app::KafkaApp;
use crate::pages::connections::open_new_form;
use crate::ui_helpers::{muted_hint, section_card};
use super::{page_scroll, page_title};

fn metric_box(label: &str, value: String, sub: &str, tone: Tone, cx: &gpui::App) -> gpui::Div {
    let colors = &cx.theme().colors;
    div()
        .flex_1()
        .flex()
        .flex_col()
        .gap_2()
        .p_4()
        .rounded_lg()
        .border_1()
        .border_color(colors.border)
        .bg(colors.surface)
        .child(div().text_size(px(13.0)).text_color(colors.fg_muted).child(label.to_string()))
        .child(div().text_size(px(26.0)).font_weight(FontWeight::BOLD).text_color(colors.fg).child(value))
        .child(div().flex().items_center().child(Badge::new(sub.to_string()).tone(tone)))
}

pub fn render(app: &KafkaApp, cx: &mut Context<KafkaApp>) -> AnyElement {
    let view = cx.entity();
    let has_conn = app.active_conn_id.is_some();

    let refresh_btn = {
        let v = view.clone();
        Button::new("dash-refresh", ch("刷新", "Refresh"))
            .icon(IconName::RefreshCw)
            .disabled(!has_conn)
            .on_click(move |_, _, cx| {
                v.update(cx, |v, cx| v.reload_overview(cx));
            })
    };

    let mut root = div().flex().flex_col().gap_3();
    root = root.child(
        div()
            .flex()
            .items_center()
            .justify_between()
            .child(page_title(ch("集群概览", "Cluster Overview")))
            .child(refresh_btn),
    );

    if !has_conn {
        let v_new = view.clone();
        root = root.child(
            section_card(
                ch("连接你的第一个 Kafka 集群", "Connect to your first Kafka cluster"),
                div()
                    .flex()
                    .flex_wrap()
                    .items_center()
                    .justify_between()
                    .gap_3()
                    .child(muted_hint(ch("添加连接后即可浏览 Topic 消息、查看分区与消费者组滞后情况。", "Add a connection to browse topic messages, partitions and consumer lag."), cx))
                    .child(
                        div()
                            .flex()
                            .gap_2()
                            .child(Button::new("dash-new-conn-direct", ch("新建连接", "New Connection")).primary().on_click(move |_, _, cx| {
                                v_new.update(cx, |v, cx| open_new_form(v, cx));
                            }))
                            .child(Button::new("dash-go-conn", ch("连接管理", "Manage Connections")).on_click({
                                let v = view.clone();
                                move |_, _, cx| v.update(cx, |v, cx| {
                                    v.return_page = Some(v.page.clone());
                                    v.page = crate::app::Page::Connections;
                                    cx.notify();
                                })
                            })),
                    ),
                cx,
            ),
        );
        return page_scroll("dashboard-scroll", root).into_any_element();
    }

    match &app.overview {
        Some(o) => {
            root = root.child(
                div()
                    .flex()
                    .w_full()
                    .gap_3()
                    .child(metric_box(ch("Broker 节点", "Brokers"), o.brokers.len().to_string(), ch("节点正常通信", "Nodes reachable"), Tone::Success, cx))
                    .child(metric_box(ch("业务 Topic", "Topics"), o.topic_count.to_string(), ch("不含内部 Topic", "Excludes __internal"), Tone::Info, cx))
                    .child(metric_box(ch("分区总数", "Partitions"), o.partition_count.to_string(), ch("全部业务分区", "Business partitions"), Tone::Neutral, cx))
                    .child(metric_box(
                        ch("副本风险", "Replication Risks"),
                        format!("{} / {}", o.under_replicated_partitions, o.offline_partitions),
                        ch("欠复制 / 离线分区", "Under-rep. / Offline"),
                        if o.under_replicated_partitions > 0 || o.offline_partitions > 0 { Tone::Danger } else { Tone::Success },
                        cx,
                    )),
            );

            let mut broker_table = Table::new(["Broker ID", "Host", "Port", ch("Leader 分区数", "Leader Partitions")]);
            for b in &o.brokers {
                let leaders = o.leader_distribution.get(&b.id.to_string()).copied().unwrap_or(0);
                broker_table = broker_table.row([
                    div().child(b.id.to_string()).into_any_element(),
                    div().child(b.host.clone()).into_any_element(),
                    div().child(b.port.to_string()).into_any_element(),
                    div().child(leaders.to_string()).into_any_element(),
                ]);
            }
            let v_ops = view.clone();
            let ops_btn = Button::new("dash-go-ops", ch("进入集群运维", "Open Cluster Ops"))
                .icon(IconName::Server)
                .on_click(move |_, _, cx| {
                    v_ops.update(cx, |v, cx| {
                        v.page = crate::app::Page::Ops;
                        v.ops_tab = "brokers".to_string();
                        v.load_ops_brokers(None, cx);
                    });
                });

            let meta_line = div()
                .flex()
                .flex_wrap()
                .items_center()
                .justify_between()
                .gap_3()
                .child(
                    div()
                        .flex()
                        .flex_wrap()
                        .items_center()
                        .gap_4()
                        .child(muted_hint(
                            format!(
                                "Controller: {}",
                                o.controller_id.map(|id| format!("#{id}")).unwrap_or_else(|| "-".into())
                            ),
                            cx,
                        ))
                        .child(muted_hint(
                            format!("Cluster ID: {}", o.cluster_id.as_deref().filter(|s| !s.is_empty()).unwrap_or("-")),
                            cx,
                        )),
                )
                .child(ops_btn);
            root = root.child(section_card(ch("集群控制面信息", "Controller & Cluster Info"), meta_line, cx));
            root = root.child(section_card("Broker 列表", broker_table, cx));
        }
        None => {
            root = root.child(section_card(ch("集群指标", "Cluster Metrics"), muted_hint(ch("点击「刷新」加载最新拓扑与健康指标", "Click Refresh to load cluster topology and health"), cx), cx));
        }
    }

    page_scroll("dashboard-scroll", root).into_any_element()
}
