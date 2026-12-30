use ely_core::buttons::{Button, ButtonVariant};
use ely_core::data_display::Tone;
use ely_core::forms::{Input, Switch};
use ely_core::primitives::{IconName, Severity};
use gpui::{AnyElement, Context, IntoElement, ParentElement, Styled, div, px};

use crate::app::{KafkaApp, ModalState};
use crate::datatable::{cmp_text, render_paged_table, ColWidth, Column};
use crate::i18n::{ch, tr};
use crate::ui_helpers::{labeled_field, muted_hint, section_card};
use super::{page_scroll, page_title};

pub fn render(app: &KafkaApp, cx: &mut Context<KafkaApp>) -> AnyElement {
    let view = cx.entity();
    let search_q = app.topic_search_text.to_lowercase();

    let v_reload = view.clone();
    let v_show_int = view.clone();
    let v_new = view.clone();

    let toolbar = div()
        .flex()
        .flex_wrap()
        .items_center()
        .gap_3()
        .child(div().w(px(280.0)).child(Input::new(&app.topic_search)))
        .child(
            Switch::new("topic-show-internal", app.show_internal_topics)
                .label(tr("显示内部 Topic (__consumer_offsets 等)"))
                .on_change(move |on, _, cx| {
                    v_show_int.update(cx, |v, cx| {
                        v.show_internal_topics = on;
                        v.tv_reset_page("topics");
                        v.load_topics(cx);
                    });
                }),
        )
        .child(
            Button::new("topics-refresh", ch("刷新", "Refresh"))
                .icon(IconName::RefreshCw)
                .size(ely_core::theme::ControlSize::Sm)
                .on_click(move |_, _, cx| {
                    v_reload.update(cx, |v, cx| { v.tv_reset_page("topics"); v.load_topics(cx); });
                }),
        )
        .child(
            Button::new("topics-new", tr("新建 Topic"))
                .icon(IconName::Plus)
                .primary()
                .on_click(move |_, _, cx| {
                    if v_new.read(cx).active_conn_id.is_none() {
                        v_new.update(cx, |v, cx| v.toast(cx, ch("请先通过顶部下拉打开一个集群页签", "Open a cluster tab first"), Severity::Warning));
                        return;
                    }
                    if v_new.read(cx).is_active_read_only() {
                        v_new.update(cx, |v, cx| v.toast(cx, ch("当前连接处于只读保护，无法新建 Topic", "Read-only guard blocks topic creation"), Severity::Warning));
                        return;
                    }
                    v_new.update(cx, |v, cx| {
                        v.set_input(&v.new_topic_name, "", cx);
                        v.set_input(&v.new_topic_config, "", cx);
                        v.modal = ModalState::CreateTopic;
                        cx.notify();
                    });
                }),
        );

    let mut root = div().flex().flex_col().gap_3();
    root = root.child(
        div()
            .flex()
            .flex_wrap()
            .items_center()
            .justify_between()
            .gap_2()
            .child(page_title(tr("Topic 管理")))
            .child(toolbar),
    );

    if app.active_conn_id.is_none() {
        root = root.child(section_card(tr("未选择连接"), muted_hint(ch("请先打开一个集群页签或激活连接", "Open a cluster tab first"), cx), cx));
        return page_scroll("topics-scroll", root).into_any_element();
    }

    let mut filtered: Vec<_> = app.topics.iter().filter(|t| search_q.is_empty() || t.topic.to_lowercase().contains(&search_q)).cloned().collect();
    let (sb, sd) = app.tv_sort("topics", "topic", false);

    filtered.sort_by(|a, b| {
        let ord = match sb.as_str() {
            "partitions" => a.partitions.cmp(&b.partitions).then_with(|| a.topic.cmp(&b.topic)),
            "replicas" => a.replicas.cmp(&b.replicas).then_with(|| a.topic.cmp(&b.topic)),
            "type" => a.is_internal.cmp(&b.is_internal).then_with(|| a.topic.cmp(&b.topic)),
            _ => cmp_text(&a.topic, &b.topic, false),
        };
        if sd { ord.reverse() } else { ord }
    });

    let total = filtered.len();
    let page_items = app.page_slice("topics", filtered);
    let mut rows: Vec<Vec<AnyElement>> = Vec::with_capacity(page_items.len());
    for (i, t) in page_items.into_iter().enumerate() {
        let name = t.topic.clone();
        let v_det = view.clone();
        rows.push(vec![
            div().font_weight(gpui::FontWeight::MEDIUM).child(t.topic.clone()).into_any_element(),
            div().child(t.partitions.to_string()).into_any_element(),
            div().child(t.replicas.to_string()).into_any_element(),
            crate::ui_helpers::cell_badge(if t.is_internal { ch("内部", "Internal") } else { ch("业务", "Business") }, if t.is_internal { Tone::Info } else { Tone::Neutral }).into_any_element(),
            Button::new(format!("t-det-{i}"), tr("详情")).variant(ButtonVariant::Link).size(ely_core::theme::ControlSize::Sm).on_click(move |_, _, cx| {
                v_det.update(cx, |v, cx| v.open_topic_detail(&name, cx));
            }).into_any_element(),
        ]);
    }

    let cols = vec![
        Column::new(ch("Topic 名称", "Topic Name"), "topic", ColWidth::Flex),
        Column::new(tr("分区数"), "partitions", ColWidth::Fixed(100.0)),
        Column::new(tr("副本因子"), "replicas", ColWidth::Fixed(100.0)),
        Column::new(tr("类型"), "type", ColWidth::Fixed(110.0)),
        Column::new(tr("操作"), "", ColWidth::Fixed(100.0)),
    ];

    let card_body = div()
        .flex()
        .flex_col()
        .gap_2()
        .child(muted_hint(
            if search_q.is_empty() {
                format!("{} {total} {}", ch("共", "Total"), ch("个 Topic（点击表头可排序）", "topics (click headers to sort)"))
            } else {
                format!("{} {} / {} {}", ch("筛选", "Filtered"), total, app.topics.len(), ch("个 Topic（点击表头可排序）", "topics (click headers to sort)"))
            },
            cx,
        ))
        .child(render_paged_table(app, cx, "topics", cols, rows, total, &sb, sd, tr("未找到匹配的 Topic。可点击「刷新」重新拉取。")));

    root = root.child(section_card(tr("Topic 列表"), card_body, cx));
    page_scroll("topics-scroll", root).into_any_element()
}

pub fn topic_create_fields(app: &KafkaApp, cx: &gpui::App) -> gpui::Div {
    div()
        .flex()
        .flex_col()
        .gap_3()
        .child(labeled_field("Topic 名称 *", Input::new(&app.new_topic_name), cx))
        .child(
            div()
                .flex()
                .gap_3()
                .child(div().flex_1().child(labeled_field(tr("分区数"), Input::new(&app.new_topic_partitions), cx)))
                .child(div().flex_1().child(labeled_field(tr("副本因子"), Input::new(&app.new_topic_replicas), cx))),
        )
        .child(labeled_field("Topic 配置参数（可选，每行 key=value）", Input::new(&app.new_topic_config), cx))
}
