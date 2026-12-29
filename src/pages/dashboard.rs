use crate::i18n::tr;
use ely_core::buttons::Button;
use ely_core::data_display::{Badge, Tone};
use ely_core::primitives::IconName;
use ely_core::tables::Table;
use ely_core::theme::ActiveTheme;
use gpui::{AnyElement, Context, FontWeight, IntoElement, ParentElement, Styled, div, px};

use crate::app::KafkaApp;
use crate::ui_helpers::{muted_hint, section_card};
use super::{page_scroll, page_title};

fn metric_box(label: &str, value: String, tone: Tone, cx: &gpui::App) -> gpui::Div {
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
        .child(
            div()
                .text_size(px(26.0))
                .font_weight(FontWeight::BOLD)
                .text_color(colors.fg)
                .child(value),
        )
        .child(Badge::new("当前集群指标").tone(tone))
}

pub fn render(app: &KafkaApp, cx: &mut Context<KafkaApp>) -> AnyElement {
    let colors = cx.theme().colors.clone();
    let view = cx.entity();
    let has_conn = app.active_conn_id.is_some();

    let refresh_btn = {
        let v = view.clone();
        Button::new("dash-refresh", tr("刷新集群信息"))
            .icon(IconName::RefreshCw)
            .primary()
            .disabled(!has_conn)
            .on_click(move |_, _, cx| {
                let _ = v.update(cx, |v, cx| {
                    let core = v.core.clone();
                    v.spawn_bg(cx, async move { core.cluster_overview().await }, |view, res, cx| {
                        match res {
                            Ok(o) => view.overview = Some(o),
                            Err(e) => {
                                view.notice = Some((true, e.clone()));
                                view.toast(cx, e, ely_core::primitives::Severity::Danger);
                            }
                        }
                        cx.notify();
                    });
                });
            })
    };

    let mut root = div().flex().flex_col().gap_3();
    root = root.child(
        div()
            .flex()
            .items_center()
            .justify_between()
            .child(page_title(tr("集群概览")).child(muted_hint("Broker 拓扑、分区 Leader 分布与副本健康状态", cx)))
            .child(refresh_btn),
    );

    if !has_conn {
        let v = view.clone();
        root = root.child(
            section_card(
                tr("尚未选择集群连接"),
                div()
                    .flex()
                    .items_center()
                    .gap_3()
                    .child("请先在「连接管理」中激活一个 Kafka 集群。")
                    .child(Button::new("dash-go-conn", "前往连接管理").on_click(move |_, _, cx| {
                        v.update(cx, |v, cx| {
                            v.page = crate::app::Page::Connections;
                            cx.notify();
                        });
                    })),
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
                    .child(metric_box(tr("Broker 节点数"), o.brokers.len().to_string(), Tone::Accent, cx))
                    .child(metric_box("业务 Topic 数（不含 __内部）", o.topic_count.to_string(), Tone::Info, cx))
                    .child(metric_box(tr("分区总数"), o.partition_count.to_string(), Tone::Neutral, cx))
                    .child(metric_box(tr("离线分区"), o.offline_partitions.to_string(), if o.offline_partitions > 0 { Tone::Danger } else { Tone::Success }, cx)),
            );

            let mut broker_table = Table::new([tr("Broker ID"), "Host", "Port", tr("Leader 分区数")]);
            for b in &o.brokers {
                let leaders = o.leader_distribution.get(&b.id.to_string()).copied().unwrap_or(0);
                broker_table = broker_table.row([
                    div().child(b.id.to_string()).into_any_element(),
                    div().child(b.host.clone()).into_any_element(),
                    div().child(b.port.to_string()).into_any_element(),
                    div().child(leaders.to_string()).into_any_element(),
                ]);
            }
            root = root.child(section_card(tr("Broker 列表与 Leader 分布"), crate::ui_helpers::table_scroll("tbl-pages-dashboard-rs-4489", broker_table), cx));

            root = root.child(
                section_card(
                    tr("副本健康状态"),
                    div()
                        .flex()
                        .items_center()
                        .gap_4()
                        .child(
                            div()
                                .flex()
                                .items_center()
                                .gap_2()
                                .child(tr("欠复制分区（ISR < 副本数）:"))
                                .child(Badge::new(o.under_replicated_partitions.to_string()).tone(if o.under_replicated_partitions > 0 { Tone::Warning } else { Tone::Success })),
                        )
                        .child(
                            div()
                                .flex()
                                .items_center()
                                .gap_2()
                                .child(tr("无 Leader 离线分区:"))
                                .child(Badge::new(o.offline_partitions.to_string()).tone(if o.offline_partitions > 0 { Tone::Danger } else { Tone::Success })),
                        ),
                    cx,
                ),
            );
        }
        None => {
            root = root.child(section_card(tr("数据加载中"), muted_hint("点击「刷新集群信息」加载最新拓扑与指标", cx), cx));
        }
    }

    let _ = colors;
    page_scroll("dashboard-scroll", root).into_any_element()
}
