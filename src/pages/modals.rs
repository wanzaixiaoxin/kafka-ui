use crate::i18n::ch;
use crate::i18n::tr;
use std::collections::BTreeMap;

use ely_core::buttons::Button;
use ely_core::data_display::{Badge, Tone};
use ely_core::forms::{Choice, Input, Select};
use ely_core::overlays::{AlertDialog, ConfirmDialog, Dialog};
use ely_core::primitives::Severity;
use ely_core::theme::ActiveTheme;
use gpui::{AnyElement, ClipboardItem, Context, InteractiveElement, IntoElement, ParentElement, StatefulInteractiveElement, Styled, Window, div, px};

use kafka_core::store::connection_store::{ConnectionRecord, SaslConfig};

use crate::app::{KafkaApp, ModalState};
use crate::licenses::LICENSE_PACKAGES;
use crate::pages::connections::conn_form_fields;
use crate::pages::topic_detail::read_text;
use crate::pages::topics::topic_create_fields as topic_create_fields_wrap;
use crate::ui_helpers::{fmt_ts, kv_lines, labeled_field, short_text};

fn close_modal(view_entity: &gpui::Entity<KafkaApp>, cx: &mut gpui::App) {
    view_entity.update(cx, |v, cx| {
        v.modal = ModalState::None;
        cx.notify();
    });
}

pub fn build_conn_from_form(app: &KafkaApp, cx: &gpui::App) -> Result<ConnectionRecord, String> {
    let name = read_text(&app.conn_name, cx).trim().to_string();
    if name.is_empty() {
        return Err("连接名称不能为空".into());
    }
    let brokers_raw = read_text(&app.conn_brokers, cx);
    let brokers: Vec<String> = brokers_raw
        .split(['\n', ','])
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| s.to_string())
        .collect();
    if brokers.is_empty() {
        return Err("至少填写一个 Broker 地址".into());
    }

    let sasl = if app.conn_sasl_mech.is_empty() {
        None
    } else {
        let username = read_text(&app.conn_sasl_user, cx).trim().to_string();
        if username.is_empty() {
            return Err("选择 SASL 认证后用户名不能为空".into());
        }
        Some(SaslConfig {
            mechanism: app.conn_sasl_mech.clone(),
            username,
            password: read_text(&app.conn_sasl_pass, cx),
        })
    };

    let properties: BTreeMap<String, String> = kv_lines(&read_text(&app.conn_props, cx)).into_iter().collect();
    let existing = app.connections.iter().find(|c| c.id == app.editing_conn_id);

    Ok(ConnectionRecord {
        id: app.editing_conn_id.clone(),
        name,
        brokers,
        client_id: {
            let cid = read_text(&app.conn_client_id, cx).trim().to_string();
            if cid.is_empty() { "kafka-client".into() } else { cid }
        },
        ssl: app.conn_ssl,
        sasl,
        description: {
            let d = read_text(&app.conn_description, cx).trim().to_string();
            if d.is_empty() { None } else { Some(d) }
        },
        created_at: existing.map(|c| c.created_at).unwrap_or(0),
        updated_at: 0,
        ssl_ca_location: {
            let ca = read_text(&app.conn_ssl_ca, cx).trim().to_string();
            if ca.is_empty() { None } else { Some(ca) }
        },
        verify_certificate: Some(app.conn_verify_cert),
        properties,
    })
}

pub fn render_modal(modal: ModalState, app: &KafkaApp, _window: &mut Window, cx: &mut Context<KafkaApp>) -> Option<AnyElement> {
    match modal {
        ModalState::None => None,

        ModalState::Alert { title, message, severity } => {
            let view = cx.entity();
            Some(
                AlertDialog::new("modal-alert", severity, title, message, move |_, cx| {
                    close_modal(&view, cx);
                })
                .into_any_element(),
            )
        }

        ModalState::ConnectionForm => {
            let view_close = cx.entity();
            let view_cancel = cx.entity();
            let view_save = cx.entity();
            let is_edit = !app.editing_conn_id.is_empty();

            let body = div()
                .flex()
                .flex_col()
                .gap_4()
                .w_full()
                .child(
                    div()
                        .id("conn-form-scroll")
                        .w_full()
                        .max_h(px(460.0))
                        .overflow_y_scroll()
                        .pr_2()
                        .child(conn_form_fields(app, cx)),
                )
                .child(
                    div()
                        .flex()
                        .justify_end()
                        .gap_2()
                        .child(Button::new("cf-cancel", tr("取消")).on_click(move |_, _, cx| close_modal(&view_cancel, cx)))
                        .child(Button::new("cf-save", "保存连接").primary().on_click(move |_, _, cx| {
                            let built = {
                                let v = view_save.read(cx);
                                build_conn_from_form(v, cx)
                            };
                            match built {
                                Ok(record) => {
                                    let prev_id = record.id.clone();
                                    close_modal(&view_save, cx);
                                    view_save.update(cx, |v, cx| {
                                        let core = v.core.clone();
                                        v.spawn_bg(cx, async move { core.save_connection(record).await }, move |view, res, cx| {
                                            match res {
                                                Ok(saved) => {
                                                    view.toast(cx, format!("连接「{}」已保存", saved.name), Severity::Success);
                                                    view.reload_connections_and_topics(cx);
                                                }
                                                Err(e) => {
                                                    view.toast(cx, e, Severity::Danger);
                                                    view.editing_conn_id = prev_id;
                                                    view.modal = ModalState::ConnectionForm;
                                                }
                                            }
                                            cx.notify();
                                        });
                                    });
                                }
                                Err(e) => {
                                    view_save.update(cx, |v, cx| v.toast(cx, e, Severity::Warning));
                                }
                            }
                        })),
                );

            Some(
                Dialog::new("conn-form-dialog", if is_edit { tr("编辑连接") } else { tr("新建连接") }, move |_, cx| {
                    close_modal(&view_close, cx);
                })
                .width(px(720.0))
                .child(body)
                .into_any_element(),
            )
        }

        ModalState::CreateTopic => {
            let view_close = cx.entity();
            let view_cancel = cx.entity();
            let view_ok = cx.entity();

            let body = div()
                .flex()
                .flex_col()
                .gap_4()
                .child(topic_create_fields_wrap(app, cx))
                .child(
                    div()
                        .flex()
                        .justify_end()
                        .gap_2()
                        .child(Button::new("ct-cancel", tr("取消")).on_click(move |_, _, cx| close_modal(&view_cancel, cx)))
                        .child(Button::new("ct-ok", tr("创建 Topic")).primary().on_click(move |_, _, cx| {
                            let (name, parts, repl, cfg) = {
                                let v = view_ok.read(cx);
                                (
                                    read_text(&v.new_topic_name, cx).trim().to_string(),
                                    read_text(&v.new_topic_partitions, cx).trim().parse::<i32>().unwrap_or(0),
                                    read_text(&v.new_topic_replicas, cx).trim().parse::<i32>().unwrap_or(0),
                                    kv_lines(&read_text(&v.new_topic_config, cx)),
                                )
                            };
                            if name.is_empty() || parts < 1 || repl < 1 {
                                view_ok.update(cx, |v, cx| v.toast(cx, "请填写有效的 Topic 名称、分区数和副本因子", Severity::Warning));
                                return;
                            }
                            close_modal(&view_ok, cx);
                            view_ok.update(cx, |v, cx| {
                                let core = v.core.clone();
                                v.spawn_bg(cx, async move { core.create_topic(&name, parts, repl, cfg).await }, move |view, res, cx| {
                                    match res {
                                        Ok(()) => {
                                            view.toast(cx, "Topic 创建成功", Severity::Success);
                                            view.load_topics(cx);
                                        }
                                        Err(e) => view.toast(cx, e, Severity::Danger),
                                    }
                                    cx.notify();
                                });
                            });
                        })),
                );

            Some(
                Dialog::new("create-topic-dialog", tr("新建 Topic"), move |_, cx| {
                    close_modal(&view_close, cx);
                })
                .width(px(580.0))
                .child(body)
                .into_any_element(),
            )
        }

        ModalState::ConfirmDeleteTopic(name) => {
            let view_close = cx.entity();
            let view_confirm = cx.entity();
            let topic_for_closure = name.clone();
            Some(
                ConfirmDialog::new("confirm-del-topic", format!("删除 Topic「{name}」？"), "删除后该 Topic 的所有消息与 Offset 将被集群永久删除，不可恢复。确认删除？", move |_, cx| {
                    close_modal(&view_close, cx);
                })
                .confirm(tr("确认删除"))
                .destructive()
                .on_confirm(move |_, cx| {
                    let topic_call = topic_for_closure.clone();
                    view_confirm.update(cx, |v, cx| {
                        v.modal = ModalState::None;
                        let core = v.core.clone();
                        v.spawn_bg(cx, async move { core.delete_topic(&topic_call).await }, |view, res, cx| {
                            match res {
                                Ok(()) => {
                                    view.toast(cx, "Topic 已删除", Severity::Success);
                                    view.load_topics(cx);
                                }
                                Err(e) => view.toast(cx, e, Severity::Danger),
                            }
                            cx.notify();
                        });
                    });
                })
                .into_any_element(),
            )
        }

        ModalState::ConfirmDeleteConnection(id) => {
            let view_close = cx.entity();
            let view_confirm = cx.entity();
            let id_for_closure = id.clone();
            Some(
                ConfirmDialog::new("confirm-del-conn", "删除该连接配置？", "仅删除本地保存的连接配置，不影响远端 Kafka 集群。", move |_, cx| {
                    close_modal(&view_close, cx);
                })
                .confirm(tr("删除连接"))
                .destructive()
                .on_confirm(move |_, cx| {
                    let cid_call = id_for_closure.clone();
                    view_confirm.update(cx, |v, cx| {
                        v.modal = ModalState::None;
                        let core = v.core.clone();
                        v.spawn_bg(cx, async move { core.remove_connection(&cid_call).await }, move |view, res, cx| {
                            match res {
                                Ok(()) => {
                                    view.toast(cx, "连接已删除", Severity::Success);
                                    view.reload_connections_and_topics(cx);
                                }
                                Err(e) => view.toast(cx, e, Severity::Danger),
                            }
                            cx.notify();
                        });
                    });
                })
                .into_any_element(),
            )
        }

        ModalState::ConfirmDeleteGroup(gid) => {
            let view_close = cx.entity();
            let view_confirm = cx.entity();
            let gid_for_outer = gid.clone();
            Some(
                ConfirmDialog::new("confirm-del-group", format!("删除消费者组「{gid}」？"), "将删除该消费者组的元数据与已提交的 Offset。组内有活跃成员时 Kafka 会拒绝删除。", move |_, cx| {
                    close_modal(&view_close, cx);
                })
                .confirm(tr("确认删除组"))
                .destructive()
                .on_confirm(move |_, cx| {
                    let gid_call = gid_for_outer.clone();
                    view_confirm.update(cx, |v, cx| {
                        v.modal = ModalState::None;
                        let core = v.core.clone();
                        let gid_task = gid_call.clone();
                        let gid_label = gid_call.clone();
                        v.spawn_bg(cx, async move { core.delete_group(&gid_task).await }, move |view, res, cx| {
                            match res {
                                Ok(()) => {
                                    view.toast(cx, format!("消费者组「{gid_label}」已删除"), Severity::Success);
                                    if matches!(&view.page, crate::app::Page::GroupDetail(current) if *current == gid_label) {
                                        view.page = crate::app::Page::Groups;
                                    }
                                    view.load_groups(cx);
                                }
                                Err(e) => view.toast(cx, e, Severity::Danger),
                            }
                            cx.notify();
                        });
                    });
                })
                .into_any_element(),
            )
        }

        ModalState::ConfirmDeleteRecords { topic, partition, offset, label } => {
            let view_close = cx.entity();
            let view_confirm = cx.entity();
            let topic_for_closure = topic.clone();
            Some(
                ConfirmDialog::new("confirm-del-records", tr("确认清理 Topic 消息数据？"), label, move |_, cx| {
                    close_modal(&view_close, cx);
                })
                .confirm(tr("执行删除"))
                .destructive()
                .on_confirm(move |_, cx| {
                    let topic_call = topic_for_closure.clone();
                    view_confirm.update(cx, |v, cx| {
                        v.modal = ModalState::None;
                        let core = v.core.clone();
                        v.spawn_bg(cx, async move {
                            let offsets_vec = match partition {
                                Some(p) => vec![(p, offset)],
                                None => {
                                    let detail = core.describe_topic(&topic_call).await?;
                                    detail.partitions.into_iter().map(|p| (p.partition_id, offset)).collect()
                                }
                            };
                            core.delete_records(&topic_call, offsets_vec).await
                        }, |view, res, cx| {
                            match res {
                                Ok(results) => {
                                    let ok_count = results.iter().filter(|r| r.ok).count();
                                    let errs: Vec<String> = results.iter().filter_map(|r| r.error.clone()).take(3).collect();
                                    if errs.is_empty() {
                                        view.toast(cx, format!("数据清理完成：{ok_count} 个分区已截断"), Severity::Success);
                                    } else {
                                        view.toast(cx, format!("部分分区失败（{ok_count} 个成功）：{}", errs.join("; ")), Severity::Warning);
                                    }
                                }
                                Err(e) => view.toast(cx, e, Severity::Danger),
                            }
                            cx.notify();
                        });
                    });
                })
                .into_any_element(),
            )
        }

        ModalState::ConfirmResetGroup { group_id, summary, mode, topic, offset, ts_ms } => {
            let view_close = cx.entity();
            let view_confirm = cx.entity();
            let group_for_call = group_id.clone();
            Some(
                ConfirmDialog::new("confirm-reset-group", format!("重置消费者组「{group_id}」Offset？"), summary, move |_, cx| {
                    close_modal(&view_close, cx);
                })
                .confirm(tr("确认重置"))
                .destructive()
                .on_confirm(move |_, cx| {
                    let gid_call = group_for_call.clone();
                    let topic_call = topic.clone();
                    let mode_call = mode.clone();
                    view_confirm.update(cx, |v, cx| {
                        v.modal = ModalState::None;
                        let core = v.core.clone();
                        let gid_task = gid_call.clone();
                        let gid_after = gid_call.clone();
                        v.spawn_bg(cx, async move {
                            core.reset_group_offsets(&gid_task, topic_call, mode_call, offset, ts_ms).await
                        }, move |view, res, cx| {
                            match res {
                                Ok(count) => {
                                    view.toast(cx, format!("成功重置 {count} 个分区的已提交 Offset"), Severity::Success);
                                    if matches!(&view.page, crate::app::Page::GroupDetail(g) if g == &gid_after) {
                                        view.load_group_detail_inner(gid_after.clone(), None, cx);
                                    }
                                }
                                Err(e) => view.toast(cx, e, Severity::Danger),
                            }
                            cx.notify();
                        });
                    });
                })
                .into_any_element(),
            )
        }

        ModalState::MessageDetail(msg) => {
            let view_close = cx.entity();
            let view_close_btn = cx.entity();
            let view_copy = cx.entity();
            let view_forward = cx.entity();
            let colors = cx.theme().colors.clone();

            let copy_val = msg.value.clone();
            let msg_for_forward = msg.clone();
            let key_line = msg.key.clone().unwrap_or_else(|| "-".into());
            let headers_line = msg.headers.as_ref()
                .and_then(|h| serde_json::to_string_pretty(h).ok())
                .unwrap_or_else(|| "{}".to_string());

            let body = div()
                .flex()
                .flex_col()
                .gap_3()
                .w_full()
                .child(
                    div()
                        .flex()
                        .flex_wrap()
                        .items_center()
                        .gap_2()
                        .child(Badge::new(format!("Topic: {}", msg.topic)).tone(Tone::Info))
                        .child(Badge::new(format!("Partition: {}", msg.partition)).tone(Tone::Neutral))
                        .child(Badge::new(format!("Offset: {}", msg.offset)).tone(Tone::Accent))
                        .child(Badge::new(fmt_ts(msg.timestamp)).tone(Tone::Neutral))
                        .children(msg.value_base64.is_some().then(|| Badge::new("非 UTF-8 二进制（已附 Base64）").tone(Tone::Warning))),
                )
                .child(labeled_field("Key", div().text_size(px(13.0)).font_family(cx.theme().mono_family.clone()).child(short_text(&key_line, 400)), cx))
                .child(labeled_field("Headers", div().text_size(px(12.0)).font_family(cx.theme().mono_family.clone()).child(short_text(&headers_line, 500)), cx))
                .child(
                    div()
                        .flex()
                        .flex_col()
                        .gap_1()
                        .child(div().text_size(px(12.0)).text_color(colors.fg_muted).child("Value（支持选中复制与 JSON 高亮）"))
                        .child(
                            div()
                                .font_family(cx.theme().mono_family.clone())
                                .child(Input::new(&app.detail_text)),
                        ),
                )
                .child(
                    div()
                        .flex()
                        .justify_end()
                        .gap_2()
                        .child(
                            Button::new("md-copy", tr("复制 Value")).on_click(move |_, _, cx| {
                                view_copy.update(cx, |_, cx| {
                                    cx.write_to_clipboard(ClipboardItem::new_string(copy_val.clone()));
                                });
                            }),
                        )
                        .child(
                            Button::new("md-forward", tr("重发到 Producer")).primary().on_click(move |_, _, cx| {
                                let m = msg_for_forward.clone();
                                view_forward.update(cx, |v, cx| {
                                    v.modal = ModalState::None;
                                    v.go_produce(&m.topic, cx);
                                    v.set_input(&v.prod_value, &m.value, cx);
                                    if let Some(ref k) = m.key {
                                        v.set_input(&v.prod_key, k, cx);
                                    }
                                    if let Some(ref b64) = m.value_base64 {
                                        v.prod_b64 = true;
                                        v.set_input(&v.prod_value, b64, cx);
                                    }
                                    if let Some(ref h) = m.headers {
                                        let htext = h.iter().map(|(k, val)| format!("{k}={val}")).collect::<Vec<_>>().join("\n");
                                        v.set_input(&v.prod_headers, &htext, cx);
                                    }
                                    v.toast(cx, "消息内容已填入消息生产页，可直接发送", Severity::Success);
                                });
                            }),
                        )
                        .child(Button::new("md-close", tr("关闭")).on_click(move |_, _, cx| close_modal(&view_close_btn, cx))),
                );

            Some(
                Dialog::new("msg-detail-dialog", format!("消息详情 @ {}-{}", msg.partition, msg.offset), move |_, cx| {
                    close_modal(&view_close, cx);
                })
                .width(px(880.0))
                .child(body)
                .into_any_element(),
            )
        }

        ModalState::AboutProduct => {
            let view_close = cx.entity();
            let view_close_btn = cx.entity();
            let view_open_dir = cx.entity();
            let view_to_lic = cx.entity();
            let data_dir_str = app.core.data_dir.to_string_lossy().to_string();

            let body = div()
                .flex()
                .flex_col()
                .gap_4()
                .child(
                    div()
                        .flex()
                        .flex_col()
                        .gap_2()
                        .child(div().text_size(px(18.0)).font_weight(gpui::FontWeight::BOLD).child(format!("Kafka Client v{}", env!("CARGO_PKG_VERSION"))))
                        .child(muted_line(ch("简洁高效的原生桌面 Kafka 客户端，支持 Topic 管理、消息生产消费、消费者组监控与日常运维。", "A clean, native desktop client for everyday Kafka development and operations."), &cx.theme().colors.fg_muted)),
                )
                .child(labeled_field(ch("本地数据目录", "Local Data Directory"), div().text_size(px(12.5)).child(data_dir_str), cx))
                .child(muted_line(ch("连接配置保存于 data.json，运行日志记录在同目录 app.log 中。第三方组件许可证可在「开源许可声明」中查看。", "Connection profiles are stored in data.json and runtime logs in app.log. Third-party notices are available from the license viewer."), &cx.theme().colors.fg_muted))
                .child(
                    div()
                        .flex()
                        .justify_end()
                        .gap_2()
                        .child(Button::new("about-lic-btn", ch("开源许可声明", "Licenses")).on_click(move |_, _, cx| {
                            view_to_lic.update(cx, |v, cx| {
                                v.modal = ModalState::Licenses;
                                cx.notify();
                            });
                        }))
                        .child(Button::new("about-dir-btn", ch("打开数据目录", "Open Data Folder")).on_click(move |_, _, cx| {
                            let dir = view_open_dir.read(cx).core.data_dir.clone();
                            let _ = std::process::Command::new("explorer").arg(dir).spawn();
                        }))
                        .child(Button::new("about-close-btn", ch("关闭", "Close")).primary().on_click(move |_, _, cx| close_modal(&view_close_btn, cx))),
                );

            Some(
                Dialog::new("about-product-dialog", ch("关于 Kafka Client", "About Kafka Client"), move |_, cx| {
                    close_modal(&view_close, cx);
                })
                .width(px(600.0))
                .child(body)
                .into_any_element(),
            )
        }

        ModalState::Licenses => {
            let view_close = cx.entity();
            let view_close_btn = cx.entity();
            let view_select = cx.entity();

            let idx = app.license_pkg_idx.min(LICENSE_PACKAGES.len() - 1);
            let current = &LICENSE_PACKAGES[idx];
            let choices: Vec<Choice> = LICENSE_PACKAGES
                .iter()
                .map(|p| Choice::new(p.name, format!("{} ({})", p.name, p.license)))
                .collect();

            let selector = Select::new("lic-package-select", choices)
                .selected(current.name)
                .on_change(move |val, _, cx| {
                    let name = val.to_string();
                    view_select.update(cx, |v, cx| {
                        if let Some(pos) = LICENSE_PACKAGES.iter().position(|p| p.name == name) {
                            v.license_pkg_idx = pos;
                        }
                        cx.notify();
                    });
                });

            let colors = cx.theme().colors.clone();
            let mono_family = cx.theme().mono_family.clone();
            let body = div()
                .flex()
                .flex_col()
                .gap_3()
                .w_full()
                .child(
                    div()
                        .flex()
                        .flex_col()
                        .gap_1()
                        .child(muted_line("选择组件查看其版权声明与许可证原文（许可原文亦已内嵌在可执行文件及随包 third_party_licenses/ 目录中）：", &colors.fg_muted))
                        .child(div().w(px(560.0)).child(selector)),
                )
                .child(
                    div()
                        .flex()
                        .flex_col()
                        .gap_1()
                        .p_3()
                        .rounded_md()
                        .bg(colors.sunken)
                        .child(
                            div()
                                .text_size(px(13.0))
                                .font_weight(gpui::FontWeight::SEMIBOLD)
                                .child(format!("{} {}  ·  {}", current.name, current.version, current.license)),
                        )
                        .child(div().text_size(px(12.0)).text_color(colors.fg_muted).child(current.notice)),
                )
                .child(
                    div()
                        .id("lic-text-scroll")
                        .w_full()
                        .h(px(360.0))
                        .overflow_y_scroll()
                        .p_3()
                        .rounded_md()
                        .border_1()
                        .border_color(colors.border)
                        .bg(colors.surface)
                        .child(
                            div()
                                .font_family(mono_family)
                                .text_size(px(11.5))
                                .child(current.text),
                        ),
                )
                .child(
                    div()
                        .flex()
                        .justify_end()
                        .child(Button::new("lic-close-btn", tr("关闭")).on_click(move |_, _, cx| close_modal(&view_close_btn, cx))),
                );

            Some(
                Dialog::new("licenses-dialog", tr("第三方开源软件许可与版权声明"), move |_, cx| {
                    close_modal(&view_close, cx);
                })
                .width(px(960.0))
                .child(body)
                .into_any_element(),
            )
        }
    }
}

fn muted_line(text: &str, color: &gpui::Hsla) -> gpui::Div {
    div().text_size(px(12.0)).text_color(*color).child(text.to_string())
}
