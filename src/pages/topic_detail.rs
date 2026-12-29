use crate::i18n::tr;
use ely_core::buttons::{Button, ButtonVariant};
use ely_core::data_display::{Badge, Tone};
use ely_core::forms::{Input, Switch};
use ely_core::primitives::Severity;
use ely_core::tables::Table;
use gpui::{AnyElement, Context, Entity, IntoElement, ParentElement, Styled, div, px};

use kafka_core::kafka::consumer_service::{ConsumedMessage, FetchMessagesOptions};

use crate::app::{KafkaApp, ModalState};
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
    let shown = messages.len().min(max_show);
    let mut t = Table::new([tr("时间戳"), tr("分区"), "Offset", "Key", tr("Value 预览"), tr("操作")]);
    for (i, m) in messages.iter().take(max_show).enumerate() {
        let clone_for_detail = m.clone();
        let v_det = view.clone();
        let key_str = m.key.clone().unwrap_or_else(|| "-".to_string());
        let bin_badge = if m.value_base64.is_some() {
            div().flex().gap_1().child(Badge::new("二进制/Base64").tone(Tone::Warning)).child(short_text(&m.value, 60)).into_any_element()
        } else {
            div().child(short_text(&m.value, 80)).into_any_element()
        };
        t = t.row([
            div().child(crate::ui_helpers::fmt_ts(m.timestamp)).into_any_element(),
            div().child(m.partition.to_string()).into_any_element(),
            div().child(m.offset.clone()).into_any_element(),
            div().child(short_text(&key_str, 24)).into_any_element(),
            bin_badge,
            Button::new(format!("{prefix}-msg-{i}"), tr("详情")).variant(ButtonVariant::Link).on_click(move |_, _, cx| {
                v_det.update(cx, |v, cx| v.open_message_detail(&clone_for_detail, cx));
            }).into_any_element(),
        ]);
    }
    let _ = shown;
    t
}

pub fn render(topic_name: &str, app: &KafkaApp, cx: &mut Context<KafkaApp>) -> AnyElement {
    let view = cx.entity();
    let tname = topic_name.to_string();

    let v_back = view.clone();
    let v_reload = view.clone();
    let v_prod = view.clone();
    let v_cons = view.clone();

    let t_prod = tname.clone();
    let t_cons = tname.clone();
    let t_reload = tname.clone();
    let header = div()
        .flex()
        .items_center()
        .justify_between()
        .child(
            div()
                .flex()
                .items_center()
                .gap_3()
                .child(Button::new("td-back", tr("← 返回列表")).on_click(move |_, _, cx| {
                    v_back.update(cx, |v, cx| {
                        v.page = crate::app::Page::Topics;
                        v.load_topics(cx);
                    });
                }))
                .child(page_title(&format!("{}: {}", crate::i18n::ch("Topic 详情", "Topic Details"), tname)))
        )
        .child(
            div()
                .flex()
                .gap_2()
                .child(Button::new("td-go-prod", tr("发送消息")).on_click(move |_, _, cx| {
                    v_prod.update(cx, |v, cx| v.go_produce(&t_prod, cx));
                }))
                .child(Button::new("td-go-cons", tr("实时消费")).on_click(move |_, _, cx| {
                    v_cons.update(cx, |v, cx| v.go_consume(&t_cons, cx));
                }))
                .child(Button::new("td-reload", tr("刷新详情")).on_click(move |_, _, cx| {
                    v_reload.update(cx, |v, cx| v.open_topic_detail(&t_reload, cx));
                })),
        );

    let mut root = div().flex().flex_col().gap_3().child(header);

    if let Some(ref detail) = app.topic_detail {
        let mut ptable = Table::new([tr("分区"), "Leader", tr("副本"), tr("ISR"), "Earliest Offset", "Latest Offset", tr("消息数量")]);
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
        root = root.child(section_card(tr("分区与副本信息"), crate::ui_helpers::table_scroll("tbl-pages-topic_detail-rs-5172", ptable), cx));
    } else {
        root = root.child(section_card(tr("分区信息"), muted_hint("正在加载分区元数据…", cx), cx));
    }

    // 运维卡片：扩分区 + 删除记录
    let v_expand = view.clone();
    let v_del_rec = view.clone();
    let tn_expand = topic_name.to_string();
    let tn_del = topic_name.to_string();
    let ops_card = div()
        .flex()
        .flex_col()
        .gap_4()
        .child(
            div()
                .flex()
                .items_end()
                .gap_3()
                .child(div().w(px(260.0)).child(labeled_field("增加分区（填写扩容后的总分区数）", Input::new(&app.td_new_partitions), cx)))
                .child(Button::new("td-expand-part", "扩容分区").on_click(move |_, _, cx| {
                    v_expand.update(cx, |v, cx| {
                        let n: usize = read_text(&v.td_new_partitions, cx).trim().parse().unwrap_or(0);
                        if n == 0 {
                            v.toast(cx, "请输入有效的正整数分区总数", Severity::Warning);
                            return;
                        }
                        let core = v.core.clone();
                        let topic = tn_expand.clone();
                        let topic_after = topic.clone();
                        v.spawn_bg(cx, async move { core.increase_partitions(&topic, n).await }, move |view, res, cx| {
                            match res {
                                Ok(()) => {
                                    view.toast(cx, "分区扩容成功", Severity::Success);
                                    view.open_topic_detail(&topic_after, cx);
                                }
                                Err(e) => view.toast(cx, e, Severity::Danger),
                            }
                            cx.notify();
                        });
                    });
                })),
        )
        .child(
            div()
                .flex()
                .flex_wrap()
                .items_end()
                .gap_3()
                .child(div().w(px(200.0)).child(labeled_field("分区号（留空=全部分区）", Input::new(&app.td_del_partition), cx)))
                .child(div().w(px(300.0)).child(labeled_field("删除小于该 Offset 的数据（留空=清空分区）", Input::new(&app.td_del_offset), cx)))
                .child(Button::new("td-delete-records", "删除 / 截断消息").variant(ButtonVariant::Danger).on_click(move |_, _, cx| {
                    let (part, off, label) = {
                        let p_txt = read_text(&v_del_rec.read(cx).td_del_partition, cx);
                        let o_txt = read_text(&v_del_rec.read(cx).td_del_offset, cx);
                        let p = opt_i32(&p_txt);
                        let o = opt_i64(&o_txt);
                        let label = if let Some(pid) = p {
                            if let Some(o_val) = o { format!("删除 Topic 分区 {pid} 中 Offset < {o_val} 的所有消息？此操作不可撤销。") }
                            else { format!("清空分区 {pid} 的全部历史消息？此操作不可撤销。") }
                        } else {
                            "对所有分区执行数据清理（未指定分区或 Offset）？此操作不可撤销。".to_string()
                        };
                        (p, o, label)
                    };
                    v_del_rec.update(cx, |v, cx| {
                        v.modal = ModalState::ConfirmDeleteRecords {
                            topic: tn_del.clone(),
                            partition: part,
                            offset: off,
                            label,
                        };
                        cx.notify();
                    });
                })),
        );
    root = root.child(section_card("Topic 运维（分区扩容 / 历史数据清理）", ops_card, cx));

    // 配置卡片
    let v_cfg_add = view.clone();
    let tn_cfg = topic_name.to_string();
    let cfg_q = app.td_cfg_search_text.to_lowercase();
    let filtered_cfgs: Vec<_> = app.topic_configs.iter().filter(|c| cfg_q.is_empty() || c.name.to_lowercase().contains(&cfg_q)).collect();

    let mut ctable = Table::new(["配置项（点击填入编辑框）", tr("当前值"), tr("来源"), tr("属性")]);
    for (i, c) in filtered_cfgs.into_iter().take(150).enumerate() {
        let name_c = c.name.clone();
        let val_c = c.value.clone().unwrap_or_default();
        let v_fill = view.clone();
        ctable = ctable.row([
            Button::new(format!("cfg-fill-{i}"), short_text(&c.name, 38)).variant(ButtonVariant::Link).on_click(move |_, _, cx| {
                v_fill.update(cx, |v, cx| {
                    v.set_input(&v.td_cfg_key, &name_c, cx);
                    v.set_input(&v.td_cfg_val, &val_c, cx);
                });
            }).into_any_element(),
            div().child(short_text(c.value.as_deref().unwrap_or("-"), 60)).into_any_element(),
            div().child(c.source.clone()).into_any_element(),
            div().flex().gap_1().child(if c.is_default { Badge::new(tr("默认")).tone(Tone::Neutral) } else { Badge::new(tr("自定义")).tone(Tone::Accent) }).into_any_element(),
        ]);
    }

    let cfg_card = div()
        .flex()
        .flex_col()
        .gap_3()
        .child(
            div()
                .flex()
                .flex_wrap()
                .items_end()
                .gap_3()
                .child(div().w(px(240.0)).child(labeled_field(tr("修改/新增配置 Key"), Input::new(&app.td_cfg_key), cx)))
                .child(div().w(px(240.0)).child(labeled_field("配置 Value", Input::new(&app.td_cfg_val), cx)))
                .child(Button::new("td-cfg-save", "保存该配置项").primary().on_click(move |_, _, cx| {
                    v_cfg_add.update(cx, |v, cx| {
                        let k = read_text(&v.td_cfg_key, cx).trim().to_string();
                        let val = read_text(&v.td_cfg_val, cx).trim().to_string();
                        if k.is_empty() {
                            v.toast(cx, "配置名不能为空", Severity::Warning);
                            return;
                        }
                        let core = v.core.clone();
                        let topic = tn_cfg.clone();
                        v.spawn_bg(cx, async move { core.alter_config("topic", &topic, vec![(k, val)]).await }, |view, res, cx| {
                            match res {
                                Ok(()) => {
                                    view.toast(cx, "配置修改成功（已保留其他原有自定义配置）", Severity::Success);
                                    if let crate::app::Page::TopicDetail(ref tp) = view.page { let topic_clone = tp.clone(); view.reload_topic_configs(&topic_clone, cx); }
                                }
                                Err(e) => view.toast(cx, e, Severity::Danger),
                            }
                            cx.notify();
                        });
                    });
                }))
                .child(div().w(px(260.0)).child(labeled_field("过滤配置项", Input::new(&app.td_cfg_search), cx))),
        )
        .child(ctable);
    root = root.child(section_card("Topic 配置（其余非默认配置会自动保留）", cfg_card, cx));

    // 消息查询与过滤卡片
    let v_fetch = view.clone();
    let v_export_msgs = view.clone();
    let tn_fetch = topic_name.to_string();

    let filter_rows = div()
        .flex()
        .flex_col()
        .gap_3()
        .child(
            div()
                .flex()
                .flex_wrap()
                .gap_3()
                .child(div().w(px(150.0)).child(labeled_field(tr("分区（留空全部）"), Input::new(&app.td_fetch_partition), cx)))
                .child(div().w(px(180.0)).child(labeled_field(tr("起始 Offset"), Input::new(&app.td_fetch_offset), cx)))
                .child(div().w(px(180.0)).child(labeled_field(tr("结束 Offset"), Input::new(&app.td_fetch_end), cx)))
                .child(div().w(px(120.0)).child(labeled_field(tr("条数上限"), Input::new(&app.td_fetch_limit), cx))),
        )
        .child(
            div()
                .flex()
                .flex_wrap()
                .gap_3()
                .child(div().flex_1().min_w(px(220.)).child(labeled_field("Key 过滤", Input::new(&app.td_fetch_key), cx)))
                .child(div().flex_1().min_w(px(220.)).child(labeled_field("Value 过滤", Input::new(&app.td_fetch_val), cx)))
                .child(div().w(px(260.0)).child(labeled_field(tr("按时间戳起始（可选）"), Input::new(&app.td_fetch_ts), cx))),
        )
        .child(
            div()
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
                        .child({
                            let v1 = view.clone();
                            Switch::new("td-fb", app.td_from_beginning).label(tr("从头开始拉取")).on_change(move |on, _, cx| {
                                v1.update(cx, |v, cx| { v.td_from_beginning = on; cx.notify(); });
                            })
                        })
                        .child({
                            let v2 = view.clone();
                            Switch::new("td-rx", app.td_regex).label(tr("正则匹配过滤")).on_change(move |on, _, cx| {
                                v2.update(cx, |v, cx| { v.td_regex = on; cx.notify(); });
                            })
                        })
                        .child({
                            let v3 = view.clone();
                            Switch::new("td-rc", app.td_read_committed).label(tr("仅已提交事务消息")).on_change(move |on, _, cx| {
                                v3.update(cx, |v, cx| { v.td_read_committed = on; cx.notify(); });
                            })
                        }),
                )
                .child(
                    div()
                        .flex()
                        .items_center()
                        .gap_2()
                        .child(Button::new("td-export-view", tr("导出本次结果")).disabled(app.td_messages.is_empty()).on_click(move |_, _, cx| {
                            v_export_msgs.update(cx, |v, cx| {
                                export_messages_jsonl(v, cx, &v.td_messages.clone());
                            });
                        }))
                        .child(Button::new("td-fetch-btn", tr("拉取消息")).primary().loading(app.td_loading_msgs).on_click(move |_, _, cx| {
                            v_fetch.update(cx, |v, cx| {
                                let part_t = read_text(&v.td_fetch_partition, cx);
                                let off_t = read_text(&v.td_fetch_offset, cx);
                                let end_t = read_text(&v.td_fetch_end, cx);
                                let lim_t = read_text(&v.td_fetch_limit, cx);
                                let key_t = read_text(&v.td_fetch_key, cx);
                                let val_t = read_text(&v.td_fetch_val, cx);
                                let ts_t = read_text(&v.td_fetch_ts, cx);

                                let ts_ms = if ts_t.trim().is_empty() { None } else { match parse_timestamp_ms(&ts_t) { Some(x) => Some(x), None => { v.toast(cx, "起始时间戳格式无效", Severity::Warning); return; } } };
                                let limit = opt_i64(&lim_t).unwrap_or(50).max(1) as u32;
                                let opts = FetchMessagesOptions {
                                    topic: tn_fetch.clone(),
                                    partition: opt_i32(&part_t),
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
                                v.td_loading_msgs = true;
                                let core = v.core.clone();
                                v.spawn_bg(cx, async move { core.fetch_messages(opts).await }, |view, res, cx| {
                                    view.td_loading_msgs = false;
                                    match res {
                                        Ok(msgs) => {
                                            view.td_messages = msgs;
                                            view.notice = Some((false, format!("拉取完成，共获取 {} 条消息", view.td_messages.len())));
                                        }
                                        Err(e) => {
                                            view.notice = Some((true, e.clone()));
                                            view.toast(cx, short_text(&e, 120), Severity::Danger);
                                        }
                                    }
                                    cx.notify();
                                });
                            });
                        })),
                ),
        );

    let msg_hint = if app.td_loading_msgs {
        "正在拉取消息…".to_string()
    } else {
        format!("共 {} 条消息（表格渲染前 300 条；点击详情可查看格式化 JSON / Headers / 复制或重发）", app.td_messages.len())
    };

    root = root.child(section_card(tr("消息浏览与过滤"), filter_rows, cx));
    root = root.child(section_card(tr("查询结果"), div().flex().flex_col().gap_2().child(muted_hint(&msg_hint, cx)).child(message_table("td", &app.td_messages, 300, cx)), cx));

    page_scroll("td-scroll", root).into_any_element()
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
        match std::fs::write(&path, lines) {
            Ok(()) => {
                let toaster = app.toaster.clone();
                toaster.update(cx, |t, cx| t.push(ely_core::feedback::Toast::new(format!("已导出 {} 条消息到 {}", messages.len(), path.display())), cx));
            }
            Err(e) => {
                let toaster = app.toaster.clone();
                toaster.update(cx, |t, cx| t.push(ely_core::feedback::Toast::new(format!("导出失败: {e}")), cx));
            }
        }
    }
}
