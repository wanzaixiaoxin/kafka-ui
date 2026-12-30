use crate::i18n::{ch, tr};
use ely_core::theme::ActiveTheme;
use ely_core::buttons::{Button, ButtonVariant};
use ely_core::data_display::{Badge, Tone};
use ely_core::forms::Input;
use ely_core::primitives::{IconName, Severity};
use ely_core::theme::ControlSize;
use gpui::{AnyElement, Context, IntoElement, ParentElement, Styled, div};

use crate::app::{KafkaApp, ModalState};
use crate::datatable::{render_paged_table, ColWidth, Column};
use crate::ui_helpers::{cell_badge, labeled_field, muted_hint, section_card, short_text};
use super::{page_scroll, page_title};

pub fn open_new_form(app: &mut KafkaApp, cx: &mut Context<KafkaApp>) {
    app.editing_conn_id.clear();
    app.set_input(&app.conn_name, "", cx);
    app.set_input(&app.conn_brokers, "", cx);
    app.set_input(&app.conn_client_id, "kafka-client", cx);
    app.set_input(&app.conn_sasl_user, "", cx);
    app.set_input(&app.conn_sasl_pass, "", cx);
    app.set_input(&app.conn_ssl_ca, "", cx);
    app.set_input(&app.conn_description, "", cx);
    app.set_input(&app.conn_props, "", cx);
    app.conn_ssl = false;
    app.conn_sasl_mech = String::new();
    app.conn_verify_cert = true;
    app.conn_read_only = false;
    app.show_conn_advanced = false;
    app.modal = ModalState::ConnectionForm;
    cx.notify();
}

pub fn open_edit_form(app: &mut KafkaApp, conn: &kafka_core::store::connection_store::ConnectionRecord, cx: &mut Context<KafkaApp>) {
    app.editing_conn_id = conn.id.clone();
    app.set_input(&app.conn_name, &conn.name, cx);
    app.set_input(&app.conn_brokers, &conn.brokers.join("\n"), cx);
    app.set_input(&app.conn_client_id, &conn.client_id, cx);
    let sasl = conn.sasl.as_ref();
    app.set_input(&app.conn_sasl_user, sasl.map(|s| s.username.as_str()).unwrap_or(""), cx);
    app.set_input(&app.conn_sasl_pass, sasl.map(|s| s.password.as_str()).unwrap_or(""), cx);
    app.set_input(&app.conn_ssl_ca, conn.ssl_ca_location.as_deref().unwrap_or(""), cx);
    app.set_input(&app.conn_description, conn.description.as_deref().unwrap_or(""), cx);
    let props_text = conn.properties.iter().map(|(k, v)| format!("{k}={v}")).collect::<Vec<_>>().join("\n");
    app.set_input(&app.conn_props, &props_text, cx);
    app.conn_ssl = conn.ssl;
    app.conn_sasl_mech = sasl.map(|s| s.mechanism.clone()).unwrap_or_default();
    app.conn_verify_cert = conn.verify_certificate.unwrap_or(true);
    app.conn_read_only = conn.read_only;
    app.show_conn_advanced = !conn.properties.is_empty();
    app.modal = ModalState::ConnectionForm;
    cx.notify();
}

pub fn render(app: &KafkaApp, cx: &mut Context<KafkaApp>) -> AnyElement {
    let view = cx.entity();
    let mut header_actions = div().flex().items_center().gap_2();
    {
        let v = view.clone();
        header_actions = header_actions.child(
            Button::new("conn-new", tr("新建连接"))
                .icon(IconName::Plus)
                .primary()
                .on_click(move |_, _, cx| {
                    v.update(cx, |v, cx| open_new_form(v, cx));
                }),
        );
    }

    let mut root = div().flex().flex_col().gap_3();
    root = root.child(
        div()
            .flex()
            .items_center()
            .justify_between()
            .child(page_title(tr("连接管理")).child(muted_hint(ch("管理多套 Kafka 集群连接与安全认证配置", "Manage Kafka cluster connections and security"), cx)))
            .child(header_actions),
    );

    if app.connections.is_empty() {
        root = root.child(
            section_card(
                tr("暂无连接配置"),
                div()
                    .flex()
                    .flex_col()
                    .items_start()
                    .gap_3()
                    .child("点击右上角「新建连接」添加你的第一个 Kafka 集群。")
                    .child(Button::new("conn-empty-new", tr("立即新建")).primary().on_click(move |_, _, cx| {
                        view.update(cx, |v, cx| open_new_form(v, cx));
                    })),
                cx,
            ),
        );
        return page_scroll("conn-scroll", root).into_any_element();
    }

    let total = app.connections.len();
    let page_items = app.page_slice("conns", app.connections.clone());
    let mut rows: Vec<Vec<AnyElement>> = Vec::with_capacity(page_items.len());
    for (idx, c) in page_items.into_iter().enumerate() {
        let is_active = app.active_conn_id.as_deref() == Some(c.id.as_str());
        let mut sec_tags = div().flex().flex_wrap().items_center().gap_1().w_full().overflow_hidden();
        if c.ssl {
            sec_tags = sec_tags.child(Badge::new("SSL").tone(Tone::Success));
        }
        if let Some(ref sasl) = c.sasl {
            sec_tags = sec_tags.child(Badge::new(format!("SASL: {}", sasl.mechanism)).tone(Tone::Info));
        }
        if !c.ssl && c.sasl.is_none() {
            sec_tags = sec_tags.child(Badge::new("PLAINTEXT").tone(Tone::Neutral));
        }

        let id_use = c.id.clone();
        let id_test = c.id.clone();
        let conn_edit = c.clone();
        let id_del = c.id.clone();
        let cid_str = c.id.clone();

        let v_use = view.clone();
        let v_test = view.clone();
        let v_edit = view.clone();
        let v_del = view.clone();

        let id_for_tab = c.id.clone();
        let v_newtab = view.clone();
        let actions = div()
            .flex()
            .items_center()
            .gap_2()
            .w_full()
            .overflow_hidden()
            .child(
                div().flex_none().child(
                    Button::new(format!("cu-{idx}"), ch("在此页打开", "Open Here"))
                        .variant(ButtonVariant::Secondary)
                        .size(ControlSize::Sm)
                        .disabled(is_active)
                        .on_click(move |_, _, cx| {
                            let id = id_use.clone();
                            v_use.update(cx, |v, cx| v.retarget_current_tab(&id, cx));
                        }),
                ),
            )
            .child(
                div().flex_none().child(
                    Button::new(format!("ctab-{idx}"), ch("新页签打开", "New Tab"))
                        .variant(ButtonVariant::Link)
                        .size(ControlSize::Sm)
                        .on_click(move |_, _, cx| {
                            let id = id_for_tab.clone();
                            v_newtab.update(cx, |v, cx| v.open_cluster_tab(id, cx));
                        }),
                ),
            )
            .child(
                div().flex_none().child(
                    Button::new(format!("ct-{idx}"), tr("测试"))
                        .variant(ButtonVariant::Link)
                        .size(ControlSize::Sm)
                        .on_click(move |_, _, cx| {
                            v_test.update(cx, |v, cx| {
                                let core = v.core.clone();
                                let target = v.connections.iter().find(|x| x.id == id_test).cloned();
                                if let Some(conn_rec) = target {
                                    v.spawn_bg(cx, async move { core.test_connection(conn_rec).await }, |view, res, cx| {
                                        let (title, severity, message) = match res {
                                            Ok(r) if r.success => {
                                                let brokers = r.brokers.unwrap_or_default().into_iter()
                                                    .map(|b| format!("Node {}: {}:{}", b.id, b.host, b.port))
                                                    .collect::<Vec<_>>()
                                                    .join("\n");
                                                (tr("连接成功").to_string(), Severity::Success, format!("成功连接到 Kafka 集群！\nBroker 列表:\n{brokers}"))
                                            }
                                            Ok(r) => (tr("连接失败").to_string(), Severity::Danger, r.error.unwrap_or_else(|| "未知错误".into())),
                                            Err(e) => (tr("连接失败").to_string(), Severity::Danger, e),
                                        };
                                        view.modal = ModalState::Alert { title, message, severity };
                                        cx.notify();
                                    });
                                } else {
                                    let _ = cid_str;
                                }
                            });
                        }),
                ),
            )
            .child(
                div().flex_none().child(
                    Button::new(format!("ce-{idx}"), tr("编辑"))
                        .variant(ButtonVariant::Link)
                        .size(ControlSize::Sm)
                        .on_click(move |_, _, cx| {
                            v_edit.update(cx, |v, cx| {
                                if let Some(c) = v.connections.iter().find(|x| x.id == conn_edit.id).cloned() {
                                    open_edit_form(v, &c, cx);
                                }
                            });
                        }),
                ),
            )
            .child(
                div().flex_none().child(
                    Button::new(format!("cd-{idx}"), tr("删除"))
                        .variant(ButtonVariant::Danger)
                        .size(ControlSize::Sm)
                        .on_click(move |_, _, cx| {
                            v_del.update(cx, |v, cx| {
                                v.modal = ModalState::ConfirmDeleteConnection(id_del.clone());
                                cx.notify();
                            });
                        }),
                ),
            );

        if c.read_only { sec_tags = sec_tags.child(Badge::new(ch("只读", "RO")).tone(Tone::Warning)); }
        let tab_count = app.tabs.iter().filter(|t| t.conn_id.as_deref() == Some(c.id.as_str())).count();
        let status_badge = if is_active {
            cell_badge(ch("当前页签", "Current Tab"), Tone::Success)
        } else if tab_count > 0 {
            cell_badge(format!("{} {}", ch("已开", "Open"), tab_count), Tone::Info)
        } else {
            cell_badge(ch("未打开", "Not open"), Tone::Neutral)
        };
        rows.push(vec![
            div().font_weight(gpui::FontWeight::SEMIBOLD).child(c.name.clone()).into_any_element(),
            div().child(short_text(&c.brokers.join(", "), 40)).into_any_element(),
            div().child(c.client_id.clone()).into_any_element(),
            sec_tags.into_any_element(),
            status_badge.into_any_element(),
            actions.into_any_element(),
        ]);
    }

    let cols = vec![
        Column::new(tr("名称"), "", ColWidth::Fixed(130.0)),
        Column::new("Brokers", "", ColWidth::Flex),
        Column::new("Client ID", "", ColWidth::Fixed(135.0)),
        Column::new(tr("安全协议"), "", ColWidth::Fixed(170.0)),
        Column::new(tr("状态"), "", ColWidth::Fixed(105.0)),
        Column::new(tr("操作"), "", ColWidth::Fixed(300.0)),
    ];
    let table_el = render_paged_table(app, cx, "conns", cols, rows, total, "", false, ch("暂无已保存的连接", "No saved connections"));
    root = root.child(section_card(tr("已保存的连接"), table_el, cx));
    page_scroll("conn-scroll", root).into_any_element()
}

pub fn conn_form_fields(app: &KafkaApp, cx: &mut Context<KafkaApp>) -> gpui::Div {
    use ely_core::forms::{Choice, Select, Switch};

    let v_mech = cx.entity();
    let v_ssl = cx.entity();
    let v_verify = cx.entity();
    let v_adv = cx.entity();
    let v_sec = cx.entity();
    let v_ro = cx.entity();

    let sasl_choices = vec![
        Choice::new("none", ch("无 SASL 认证", "No SASL")),
        Choice::new("plain", "PLAIN"),
        Choice::new("scram-sha-256", "SCRAM-SHA-256"),
        Choice::new("scram-sha-512", "SCRAM-SHA-512"),
    ];
    let mech_selected = if app.conn_sasl_mech.is_empty() { "none".to_string() } else { app.conn_sasl_mech.clone() };
    let sasl_select = Select::new("conn-sasl-mech", sasl_choices)
        .selected(mech_selected)
        .on_change(move |val, _, cx| {
            let val_str = if val.as_ref() == "none" { String::new() } else { val.to_string() };
            v_mech.update(cx, |v, cx| {
                v.conn_sasl_mech = val_str;
                cx.notify();
            });
        });

    let sec_btn = {
        Button::new("conn-sec-toggle", if app.conn_sec_open { ch("收起安全认证 ▴", "Hide Security ▴") } else { ch("安全认证（SSL / SASL）▾", "Security (SSL / SASL) ▾") })
            .on_click(move |_, _, cx| {
                v_sec.update(cx, |v, cx| { v.conn_sec_open = !v.conn_sec_open; cx.notify(); });
            })
    };

    let adv_btn = {
        Button::new("conn-adv-toggle", if app.show_conn_advanced { ch("收起高级选项 ▴", "Hide Advanced ▴") } else { ch("高级选项（Client ID/备注/参数）▾", "Advanced Options ▾") })
            .on_click(move |_, _, cx| {
                v_adv.update(cx, |v, cx| { v.show_conn_advanced = !v.show_conn_advanced; cx.notify(); });
            })
    };

    let mut fields = div().flex().flex_col().gap_3().w_full();
    fields = fields
        .child(labeled_field(ch("连接名称 *", "Connection Name *"), Input::new(&app.conn_name), cx))
        .child(labeled_field(ch("Broker 地址 *（每行一个）", "Brokers * (one per line)"), Input::new(&app.conn_brokers), cx))
        .child(
            div()
                .p_3()
                .rounded_lg()
                .bg(cx.theme().colors.sunken)
                .child(
                    Switch::new("conn-read-only", app.conn_read_only)
                        .label(ch("只读保护：开启后禁止在此集群上新建 Topic", "Read-Only Guard: block creating topics in this cluster"))
                        .on_change(move |on, _, cx| {
                            v_ro.update(cx, |v, cx| { v.conn_read_only = on; cx.notify(); });
                        }),
                ),
        )
        .child(div().flex().child(sec_btn));

    if app.conn_sec_open {
        let mut sec = div()
            .flex()
            .flex_col()
            .gap_3()
            .p_3()
            .rounded_lg()
            .border_1()
            .border_color(cx.theme().colors.border)
            .child(Switch::new("conn-ssl-switch", app.conn_ssl).label(tr("启用 SSL/TLS 加密")).on_change(move |on, _, cx| {
                v_ssl.update(cx, |v, cx| {
                    v.conn_ssl = on;
                    cx.notify();
                });
            }))
            .child(labeled_field(tr("SASL 认证机制"), sasl_select, cx));

        if app.conn_ssl {
            sec = sec.child(
                Switch::new("conn-ssl-verify", app.conn_verify_cert).label(tr("校验服务端证书（自签证书可关闭）")).on_change(move |on, _, cx| {
                    v_verify.update(cx, |v, cx| { v.conn_verify_cert = on; cx.notify(); });
                }),
            );
            if app.conn_verify_cert {
                sec = sec.child(labeled_field(tr("CA 证书路径（可选，留空使用系统信任库）"), Input::new(&app.conn_ssl_ca), cx));
            }
        }

        if !app.conn_sasl_mech.is_empty() {
            sec = sec.child(
                div()
                    .flex()
                    .gap_3()
                    .child(div().flex_1().child(labeled_field(tr("SASL 用户名"), Input::new(&app.conn_sasl_user), cx)))
                    .child(div().flex_1().child(labeled_field(tr("SASL 密码（DPAPI 加密存储）"), Input::new(&app.conn_sasl_pass), cx))),
            );
        }
        fields = fields.child(sec);
    }

    fields = fields.child(div().flex().child(adv_btn));
    if app.show_conn_advanced {
        fields = fields.child(
            div()
                .flex()
                .flex_col()
                .gap_3()
                .p_3()
                .rounded_lg()
                .border_1()
                .border_color(cx.theme().colors.border)
                .child(labeled_field(tr("Client ID"), Input::new(&app.conn_client_id), cx))
                .child(labeled_field(tr("备注说明"), Input::new(&app.conn_description), cx))
                .child(labeled_field("自定义 librdkafka 参数（每行 key=value）", Input::new(&app.conn_props), cx)),
        );
    }

    fields
}
