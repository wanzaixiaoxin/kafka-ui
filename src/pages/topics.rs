use crate::i18n::tr;
use ely_core::buttons::{Button, ButtonVariant};
use ely_core::data_display::{Badge, Tone};
use ely_core::forms::{Input, Switch};
use ely_core::primitives::IconName;
use ely_core::tables::Table;
use gpui::{AnyElement, Context, IntoElement, ParentElement, Styled, div, px};

use crate::app::{KafkaApp, ModalState};
use crate::ui_helpers::{labeled_field, muted_hint, section_card, short_text};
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
                        v.load_topics(cx);
                    });
                }),
        )
        .child(
            Button::new("topics-refresh", tr("刷新"))
                .icon(IconName::RefreshCw)
                .on_click(move |_, _, cx| {
                    v_reload.update(cx, |v, cx| v.load_topics(cx));
                }),
        )
        .child(
            Button::new("topics-new", tr("新建 Topic"))
                .icon(IconName::Plus)
                .primary()
                .on_click(move |_, _, cx| {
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
            .items_center()
            .justify_between()
            .child(page_title(tr("Topic 管理")).child(muted_hint(if crate::i18n::is_en() { format!("{} topics total (after filter)", app.topics.len()) } else { format!("共 {} 个 Topic（筛选后显示）", app.topics.len()) }, cx)))
            .child(toolbar),
    );

    if app.active_conn_id.is_none() {
        root = root.child(section_card(tr("未选择连接"), muted_hint(tr("请先前往「连接管理」激活一个 Kafka 连接。"), cx), cx));
        return page_scroll("topics-scroll", root).into_any_element();
    }

    let filtered: Vec<_> = app.topics.iter().filter(|t| search_q.is_empty() || t.topic.to_lowercase().contains(&search_q)).collect();

    if filtered.is_empty() {
        root = root.child(section_card(tr("Topic 列表"), muted_hint(tr("未找到匹配的 Topic。可点击「刷新」重新拉取。"), cx), cx));
        return page_scroll("topics-scroll", root).into_any_element();
    }

    let mut table = Table::new([tr("Topic 名称"), tr("分区数"), tr("副本因子"), tr("类型"), tr("操作")]);
    for (i, t) in filtered.into_iter().enumerate() {
        let name = t.topic.clone();
        let name_produce = t.topic.clone();
        let name_consume = t.topic.clone();
        let name_del = t.topic.clone();

        let v_detail = view.clone();
        let v_prod = view.clone();
        let v_cons = view.clone();
        let v_del = view.clone();

        table = table.row([
            div().font_weight(gpui::FontWeight::MEDIUM).child(short_text(&name, 40)).into_any_element(),
            div().child(t.partitions.to_string()).into_any_element(),
            div().child(t.replicas.to_string()).into_any_element(),
            div().child(if t.is_internal { Badge::new(tr("内部")).tone(Tone::Warning) } else { Badge::new(tr("业务")).tone(Tone::Info) }).into_any_element(),
            div()
                .flex()
                .gap_1()
                .child(Button::new(format!("t-det-{i}"), tr("详情")).variant(ButtonVariant::Link).on_click(move |_, _, cx| {
                    v_detail.update(cx, |v, cx| v.open_topic_detail(&name, cx));
                }))
                .child(Button::new(format!("t-prod-{i}"), tr("生产")).variant(ButtonVariant::Link).on_click(move |_, _, cx| {
                    v_prod.update(cx, |v, cx| v.go_produce(&name_produce, cx));
                }))
                .child(Button::new(format!("t-cons-{i}"), tr("消费")).variant(ButtonVariant::Link).on_click(move |_, _, cx| {
                    v_cons.update(cx, |v, cx| v.go_consume(&name_consume, cx));
                }))
                .child(Button::new(format!("t-del-{i}"), tr("删除")).variant(ButtonVariant::Danger).on_click(move |_, _, cx| {
                    v_del.update(cx, |v, cx| {
                        v.modal = ModalState::ConfirmDeleteTopic(name_del.clone());
                        cx.notify();
                    });
                }))
                .into_any_element(),
        ]);
    }

    root = root.child(section_card(tr("Topic 列表"), crate::ui_helpers::table_scroll("tbl-pages-topics-rs-4966", table), cx));
    page_scroll("topics-scroll", root).into_any_element()
}

#[allow(dead_code)]
pub fn topic_create_fields(app: &KafkaApp, cx: &gpui::App) -> gpui::Div {
    div()
        .flex()
        .flex_col()
        .gap_3()
        .child(labeled_field(tr("Topic 名称 *"), Input::new(&app.new_topic_name), cx))
        .child(
            div()
                .flex()
                .gap_3()
                .child(div().flex_1().child(labeled_field(tr("分区数"), Input::new(&app.new_topic_partitions), cx)))
                .child(div().flex_1().child(labeled_field(tr("副本因子"), Input::new(&app.new_topic_replicas), cx))),
        )
        .child(labeled_field(tr("Topic 配置参数（可选，每行 key=value）"), Input::new(&app.new_topic_config), cx))
}

