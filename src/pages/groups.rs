use crate::i18n::tr;
use crate::i18n::ch;
use ely_core::buttons::{Button, ButtonVariant};
use ely_core::data_display::Badge;
use ely_core::forms::{Choice, Input, Select};
use ely_core::primitives::{IconName, Severity};
use ely_core::tables::Table;
use gpui::{AnyElement, Context, IntoElement, ParentElement, Styled, div, px};

use crate::app::{KafkaApp, ModalState};
use crate::pages::topic_detail::read_text;
use crate::ui_helpers::{group_state_tone, lag_tone, labeled_field, muted_hint, parse_timestamp_ms, section_card, short_text};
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
            .child(page_title(tr("消费者组管理")).child(muted_hint("查看组状态、成员与消费滞后（Lag），支持删除非活跃组与重置 Offset", cx)))
            .child(
                div()
                    .flex()
                    .items_center()
                    .gap_2()
                    .child(div().w(px(280.0)).child(Input::new(&app.group_search)))
                    .child(Button::new("grp-refresh", tr("刷新")).icon(IconName::RefreshCw).on_click({
                        let v = view.clone();
                        move |_, _, cx| v.update(cx, |v, cx| v.load_groups(cx))
                    })),
            ),
    );

    if app.active_conn_id.is_none() {
        root = root.child(section_card(tr("未选择连接"), muted_hint("请先激活一个 Kafka 连接。", cx), cx));
        return page_scroll("grp-scroll", root).into_any_element();
    }

    let filtered: Vec<_> = app.groups.iter().filter(|g| q.is_empty() || g.group_id.to_lowercase().contains(&q)).collect();
    if filtered.is_empty() {
        root = root.child(section_card(tr("消费者组列表"), muted_hint(tr("未找到消费者组（可点击刷新重新获取）"), cx), cx));
        return page_scroll("grp-scroll", root).into_any_element();
    }

    let mut table = Table::new(["Group ID", tr("状态"), tr("成员数"), tr("分配协议"), tr("操作")]);
    for (i, g) in filtered.into_iter().enumerate() {
        let gid = g.group_id.clone();
        let gid_del = g.group_id.clone();
        let v_det = view.clone();
        let v_del = view.clone();
        table = table.row([
            div().child(short_text(&g.group_id, 36)).into_any_element(),
            div().child(Badge::new(g.state.clone()).tone(group_state_tone(&g.state))).into_any_element(),
            div().child(g.members.to_string()).into_any_element(),
            div().child(g.protocol.clone()).into_any_element(),
            div()
                .flex()
                .gap_2()
                .child(Button::new(format!("gd-{i}"), tr("详情与 Lag")).variant(ButtonVariant::Primary).on_click(move |_, _, cx| {
                    v_det.update(cx, |v, cx| v.open_group_detail(&gid, cx));
                }))
                .child(Button::new(format!("gx-{i}"), tr("删除")).variant(ButtonVariant::Danger).on_click(move |_, _, cx| {
                    v_del.update(cx, |v, cx| {
                        v.modal = ModalState::ConfirmDeleteGroup(gid_del.clone());
                        cx.notify();
                    });
                }))
                .into_any_element(),
        ]);
    }

    root = root.child(section_card(tr("消费者组列表"), crate::ui_helpers::table_scroll("tbl-pages-groups-rs-3337", table), cx));
    page_scroll("grp-scroll", root).into_any_element()
}

pub fn render_detail(gid: &str, app: &KafkaApp, cx: &mut Context<KafkaApp>) -> AnyElement {
    let view = cx.entity();
    let gid_s = gid.to_string();

    let v_back = view.clone();
    let v_refresh = view.clone();
    let v_del = view.clone();
    let v_filter = view.clone();
    let v_reset = view.clone();
    let g_reload = gid.to_string();
    let g_del = gid.to_string();
    let g_filter = gid.to_string();
    let g_reset = gid.to_string();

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
                    .child(Button::new("gd-back", tr("← 返回消费者组")).on_click(move |_, _, cx| {
                        v_back.update(cx, |v, cx| {
                            v.page = crate::app::Page::Groups;
                            v.load_groups(cx);
                        });
                    }))
                    .child(page_title(&format!("{}: {}", crate::i18n::ch("消费者组详情", "Consumer Group Details"), gid_s))),
            )
            .child(
                div()
                    .flex()
                    .gap_2()
                    .child(Button::new("gd-reload", tr("刷新详情")).icon(IconName::RefreshCw).on_click(move |_, _, cx| {
                        let filter = {
                            let t = read_text(&v_refresh.read(cx).gd_topic_filter, cx);
                            if t.trim().is_empty() { None } else { Some(t) }
                        };
                        v_refresh.update(cx, |v, cx| v.load_group_detail_inner(g_reload.clone(), filter, cx));
                    }))
                    .child(Button::new("gd-del-btn", tr("删除该组")).variant(ButtonVariant::Danger).on_click(move |_, _, cx| {
                        v_del.update(cx, |v, cx| {
                            v.modal = ModalState::ConfirmDeleteGroup(g_del.clone());
                            cx.notify();
                        });
                    })),
            ),
    );

    let Some(ref detail) = app.group_detail else {
        root = root.child(section_card(tr("加载中"), muted_hint("正在查询消费者组信息、已提交 Offset 与并发水位计算 Lag…", cx), cx));
        return page_scroll("gd-scroll", root).into_any_element();
    };

    let info = div()
        .flex()
        .flex_wrap()
        .items_center()
        .gap_4()
        .child(Badge::new(detail.state.clone()).tone(group_state_tone(&detail.state)))
        .child(div().child(format!("{} {}", ch("协议：", "Protocol:"), if detail.protocol.is_empty() { "-" } else { &detail.protocol })))
        .child(div().child(format!("活跃成员数：{}", detail.members.len())))
        .child(
            div()
                .flex()
                .items_end()
                .gap_2()
                .child(div().w(px(280.0)).child(labeled_field("Lag 查询 Topic 关键词过滤（大集群可加速）", Input::new(&app.gd_topic_filter), cx)))
                .child(Button::new("gd-filter-apply", tr("按过滤重查")).on_click(move |_, _, cx| {
                    v_filter.update(cx, |v, cx| {
                        let t = read_text(&v.gd_topic_filter, cx);
                        let filter = if t.trim().is_empty() { None } else { Some(t) };
                        v.load_group_detail_inner(g_filter.clone(), filter, cx);
                    });
                })),
        );
    root = root.child(section_card(tr("基本信息"), info, cx));

    let mut mtable = Table::new([tr("Client ID"), "Member ID", "Host"]);
    for m in &detail.members {
        mtable = mtable.row([
            div().child(m.client_id.clone()).into_any_element(),
            div().child(short_text(&m.member_id, 36)).into_any_element(),
            div().child(m.host.clone()).into_any_element(),
        ]);
    }
    root = root.child(section_card(tr("组成员"), crate::ui_helpers::table_scroll("tbl-pages-groups-rs-7252", mtable), cx));

    // Offset 重置卡片
    let mode_choices = vec![
        Choice::new("earliest", tr("重置到最早（Earliest）")),
        Choice::new("latest", tr("重置到最新（Latest）")),
        Choice::new("offset", tr("指定 Offset 数值")),
        Choice::new("timestamp", tr("按时间戳定位")),
    ];
    let mode_sel = Select::new("gd-reset-mode", mode_choices).selected(app.gd_reset_mode.clone()).on_change({
        let v = view.clone();
        move |val, _, cx| {
            v.update(cx, |v, cx| {
                v.gd_reset_mode = val.to_string();
                cx.notify();
            });
        }
    });

    let reset_card = div()
        .flex()
        .flex_col()
        .gap_3()
        .child(
            div()
                .flex()
                .flex_wrap()
                .gap_3()
                .child(div().w(px(260.0)).child(labeled_field(tr("限定 Topic（必填，避免误重置全集群）"), Input::new(&app.gd_reset_topic), cx)))
                .child(div().w(px(240.0)).child(labeled_field(tr("重置方式"), mode_sel, cx)))
                .child(div().w(px(180.0)).child(labeled_field(tr("目标 Offset（offset 模式填）"), Input::new(&app.gd_reset_offset), cx)))
                .child(div().w(px(250.0)).child(labeled_field(tr("时间戳 ms 或日期时间"), Input::new(&app.gd_reset_ts), cx))),
        )
        .child(
            div()
                .flex()
                .items_center()
                .gap_3()
                .child(Button::new("gd-reset-submit", tr("重置组 Offset")).variant(ButtonVariant::Danger).on_click(move |_, _, cx| {
                    v_reset.update(cx, |v, cx| {
                        let topic = read_text(&v.gd_reset_topic, cx).trim().to_string();
                        if topic.is_empty() {
                            v.toast(cx, "为防止误操作，请填写需要重置 Offset 的 Topic 名称", Severity::Warning);
                            return;
                        }
                        let mode = v.gd_reset_mode.clone();
                        let (offset, ts_ms, summary) = match mode.as_str() {
                            "offset" => {
                                let s = read_text(&v.gd_reset_offset, cx);
                                match s.trim().parse::<i64>() {
                                    Ok(n) if n >= 0 => (Some(n), None, format!("将消费者组「{g_reset}」在 Topic「{topic}」的所有分区重置到 Offset {n}")),
                                    _ => { v.toast(cx, "请输入有效的非负整数 Offset", Severity::Warning); return; }
                                }
                            }
                            "timestamp" => {
                                let s = read_text(&v.gd_reset_ts, cx);
                                match parse_timestamp_ms(&s) {
                                    Some(ts) => (None, Some(ts), format!("将消费者组「{g_reset}」在 Topic「{topic}」的所有分区重置到时间戳对应 Offset（{s}）")),
                                    None => { v.toast(cx, "时间戳格式无效（支持毫秒或 YYYY-MM-DD HH:MM:SS）", Severity::Warning); return; }
                                }
                            }
                            "latest" => (None, None, format!("将消费者组「{g_reset}」在 Topic「{topic}」的所有分区重置到最新 Offset（跳过堆积历史数据）")),
                            _ => (None, None, format!("将消费者组「{g_reset}」在 Topic「{topic}」的所有分区重置到最早 Offset（重新消费全部历史数据）")),
                        };
                        v.modal = ModalState::ConfirmResetGroup {
                            group_id: gid_s.clone(),
                            summary: format!("{summary}。要求该组当前没有活跃消费者成员（本操作只写已提交 Offset，不加入消费组）。"),
                            mode,
                            topic: Some(topic),
                            offset,
                            ts_ms,
                        };
                        cx.notify();
                    });
                }))
                .child(muted_hint("原理：以该 group.id 发送 OffsetCommit（不触发组再均衡），组内有活跃成员时会被安全拦截", cx)),
        );
    root = root.child(section_card(tr("Offset 重置（运维操作）"), reset_card, cx));

    let mut otable = Table::new(["Topic", tr("分区"), "Committed Offset", "Log End Offset", "Lag"]);
    for o in &detail.offsets {
        otable = otable.row([
            div().child(o.topic.clone()).into_any_element(),
            div().child(o.partition.to_string()).into_any_element(),
            div().child(o.current_offset.clone()).into_any_element(),
            div().child(o.log_end_offset.clone()).into_any_element(),
            div().child(Badge::new(o.lag.clone()).tone(lag_tone(&o.lag))).into_any_element(),
        ]);
    }
    root = root.child(
        section_card(
            &format!("分区 Offset 与消费滞后（共 {} 个分区有已提交 Offset）", detail.offsets.len()),
            div()
                .flex()
                .flex_col()
                .gap_2()
                .child(muted_hint("Lag 着色：0=绿色、<100=蓝色、<1000=橙色、≥1000=红色。若组刚消费新消息未提交 Offset，进度会略有滞后。", cx))
                .child(otable),
            cx,
        ),
    );

    page_scroll("gd-scroll", root).into_any_element()
}

