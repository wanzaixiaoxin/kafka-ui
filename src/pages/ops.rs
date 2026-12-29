use ely_core::buttons::{Button, ButtonVariant};
use ely_core::data_display::{Badge, Tone};
use ely_core::forms::{Choice, Input, Select, Switch};
use ely_core::primitives::{IconName, Severity};
use ely_core::theme::ControlSize;
use gpui::{AnyElement, Context, FontWeight, IntoElement, ParentElement, Styled, div, px};

use kafka_core::kafka::ops_service::{self, AclEntryInfo};
use kafka_core::kafka::topic_service::ConfigEntryInfo;

use crate::app::KafkaApp;
use crate::datatable::{cmp_text, render_paged_table, ColWidth, Column};
use crate::i18n::ch;
use crate::ui_helpers::{labeled_field, muted_hint, section_card, short_text};
use super::{page_scroll, page_title};

impl KafkaApp {
    pub(crate) fn load_ops_brokers(&mut self, broker_id: Option<i32>, cx: &mut Context<Self>) {
        let Some(cid) = self.active_conn_id.clone() else {
            self.toast(cx, ch("请先选择集群页签对应的激活连接", "Select an active cluster tab connection first"), Severity::Warning);
            return;
        };
        let token = self.window_token.clone();
        let core = self.core.clone();
        let cached_brokers = self.ops_cluster_info.as_ref().map(|i| i.brokers.clone());
        let current_sel = self.ops_broker_sel.parse::<i32>().ok();
        let force_refresh = broker_id.is_none();
        self.ops_broker_loading = true;
        cx.notify();

        self.spawn_bg(
            cx,
            async move {
                let need_info = force_refresh || cached_brokers.as_ref().map(|b| b.is_empty()).unwrap_or(true);
                let info = if need_info {
                    Some(core.cluster_admin_info(&cid).await)
                } else {
                    None
                };
                let brokers = match info.as_ref() {
                    Some(Ok(ci)) => ci.brokers.clone(),
                    _ => cached_brokers.unwrap_or_default(),
                };
                let target = broker_id
                    .or(current_sel)
                    .filter(|id| brokers.is_empty() || brokers.iter().any(|b| b.id == *id))
                    .or_else(|| brokers.first().map(|b| b.id))
                    .unwrap_or(0);
                let cfgs = core.broker_configs(&cid, target).await;
                (info, target, cfgs)
            },
            move |view, (info, target, cfgs), cx| {
                if view.window_token != token {
                    return;
                }
                view.ops_broker_loading = false;
                if let Some(inf_res) = info {
                    match inf_res {
                        Ok(ci) => view.ops_cluster_info = Some(ci),
                        Err(e) => view.toast(cx, e, Severity::Danger),
                    }
                }
                view.ops_broker_sel = target.to_string();
                view.ops_broker_configs = match cfgs {
                    Ok(c) => c,
                    Err(e) => {
                        view.toast(cx, e, Severity::Danger);
                        Vec::new()
                    }
                };
                view.tv_reset_page("ops_broker_cfgs");
                cx.notify();
            },
        );
    }

    pub(crate) fn load_ops_acls(&mut self, cx: &mut Context<Self>) {
        let Some(cid) = self.active_conn_id.clone() else {
            self.toast(cx, ch("请先选择激活的集群连接", "Select an active cluster connection first"), Severity::Warning);
            return;
        };
        let token = self.window_token.clone();
        let core = self.core.clone();
        let rt = self.ops_acl_type.clone();
        self.ops_acl_loading = true;
        cx.notify();
        self.spawn_bg(
            cx,
            async move { core.describe_acls(&cid, &rt).await },
            move |view, res, cx| {
                if view.window_token != token {
                    return;
                }
                view.ops_acl_loading = false;
                match res {
                    Ok(acls) => {
                        view.ops_acls = acls;
                        view.ops_acl_loaded = true;
                    }
                    Err(e) => {
                        view.toast(cx, e, Severity::Danger);
                    }
                }
                view.tv_reset_page("ops_acls");
                cx.notify();
            },
        );
    }
}

fn cfg_source_label(src: &str) -> &'static str {
    match src {
        "DynamicTopicConfig" => "动态 Topic 配置",
        "DynamicBrokerConfig" => "动态 Broker 配置",
        "DynamicDefaultBrokerConfig" => "动态默认 Broker 配置",
        "StaticBrokerConfig" => "静态 Broker 配置",
        "DefaultConfig" => "系统默认值",
        "GroupConfig" => "消费组配置",
        "UnknownConfig" => "未知来源",
        _ => "其他来源",
    }
}

fn cfg_source_en_label(src: &str) -> &'static str {
    match src {
        "DynamicTopicConfig" => "Dynamic topic",
        "DynamicBrokerConfig" => "Dynamic broker",
        "DynamicDefaultBrokerConfig" => "Dynamic default broker",
        "StaticBrokerConfig" => "Static broker",
        "DefaultConfig" => "Default",
        "GroupConfig" => "Group",
        "UnknownConfig" => "Unknown",
        _ => "Other",
    }
}

fn acl_row_cells(a: &AclEntryInfo) -> Vec<AnyElement> {
    let pattern_label = match a.pattern_type.as_str() {
        "PREFIXED" => ch("前缀", "PREFIXED"),
        "LITERAL" => ch("精确", "LITERAL"),
        _ => ch("匹配", "MATCH"),
    };
    let perm_badge = if a.permission == "DENY" {
        Badge::new("DENY").tone(Tone::Danger)
    } else if a.permission == "ALLOW" {
        Badge::new("ALLOW").tone(Tone::Success)
    } else {
        Badge::new(a.permission.clone()).tone(Tone::Neutral)
    };
    vec![
        div().w_full().overflow_hidden().child(a.resource_type.clone()).into_any_element(),
        div().w_full().min_w_0().overflow_hidden().text_ellipsis().whitespace_nowrap().font_weight(FontWeight::MEDIUM).child(a.resource_name.clone()).into_any_element(),
        div().w_full().overflow_hidden().child(pattern_label).into_any_element(),
        div().w_full().min_w_0().overflow_hidden().text_ellipsis().whitespace_nowrap().child(a.principal.clone()).into_any_element(),
        div().w_full().min_w_0().overflow_hidden().text_ellipsis().whitespace_nowrap().child(a.host.clone()).into_any_element(),
        div().w_full().min_w_0().overflow_hidden().text_ellipsis().whitespace_nowrap().child(a.operation.clone()).into_any_element(),
        div().w_full().overflow_hidden().child(perm_badge).into_any_element(),
    ]
}

fn acl_columns() -> Vec<Column> {
    vec![
        Column::new(ch("资源类型", "Type"), "rtype", ColWidth::Fixed(92.0)),
        Column::new(ch("资源名称", "Resource Name"), "name", ColWidth::Flex),
        Column::new(ch("模式", "Pattern"), "pattern", ColWidth::Fixed(86.0)),
        Column::new("Principal", "principal", ColWidth::Fixed(180.0)),
        Column::new("Host", "host", ColWidth::Fixed(112.0)),
        Column::new(ch("操作", "Operation"), "op", ColWidth::Fixed(112.0)),
        Column::new(ch("权限", "Permission"), "perm", ColWidth::Fixed(86.0)),
    ]
}

fn sort_acls(mut items: Vec<AclEntryInfo>, sb: &str, sd: bool) -> Vec<AclEntryInfo> {
    items.sort_by(|a, b| {
        let ord = match sb {
            "name" => cmp_text(&a.resource_name, &b.resource_name, false),
            "pattern" => cmp_text(&a.pattern_type, &b.pattern_type, false),
            "principal" => cmp_text(&a.principal, &b.principal, false),
            "host" => cmp_text(&a.host, &b.host, false),
            "op" => cmp_text(&a.operation, &b.operation, false),
            "perm" => cmp_text(&a.permission, &b.permission, false),
            _ => cmp_text(&a.resource_type, &b.resource_type, false),
        };
        if sd { ord.reverse() } else { ord }
    });
    items
}

fn render_brokers_tab(app: &KafkaApp, cx: &mut Context<KafkaApp>, view: &gpui::Entity<KafkaApp>) -> AnyElement {
    let mut root = div().flex().flex_col().gap_3();

    if let Some(ref info) = app.ops_cluster_info {
        let ctrl_label = info
            .controller_id
            .map(|id| format!("#{id} {}", info.controller_endpoint))
            .unwrap_or_else(|| ch("未知", "Unknown").to_string());
        let mut ops_badges = div().flex().flex_wrap().items_center().gap_1p5();
        for op in &info.authorized_operations {
            ops_badges = ops_badges.child(Badge::new(op.clone()).tone(Tone::Neutral));
        }
        let info_card = div()
            .flex()
            .flex_col()
            .gap_2()
            .child(
                div()
                    .flex()
                    .flex_wrap()
                    .gap_4()
                    .child(muted_hint(format!("Cluster ID: {}", if info.cluster_id.is_empty() { "-" } else { &info.cluster_id }), cx))
                    .child(muted_hint(format!("Controller: {ctrl_label}"), cx))
                    .child(muted_hint(format!("{}: {}", ch("节点数", "Brokers"), info.brokers.len()), cx)),
            )
            .child(
                div()
                    .flex()
                    .flex_wrap()
                    .items_center()
                    .gap_2()
                    .child(muted_hint(ch("当前凭证集群授权操作:", "Authorized cluster operations:"), cx))
                    .child(ops_badges),
            );
        root = root.child(section_card(ch("集群运行身份", "Cluster Identity"), info_card, cx));

        let (sb, sd) = app.tv_sort("ops_nodes", "id", false);
        let mut brokers = info.brokers.clone();
        brokers.sort_by(|a, b| {
            let ord = match sb.as_str() {
                "host" => cmp_text(&a.host, &b.host, false),
                "port" => a.port.cmp(&b.port),
                "rack" => cmp_text(a.rack.as_deref().unwrap_or(""), b.rack.as_deref().unwrap_or(""), false),
                "parts" => a.partition_count.cmp(&b.partition_count),
                "leaders" => a.leader_count.cmp(&b.leader_count),
                _ => a.id.cmp(&b.id),
            };
            if sd { ord.reverse() } else { ord }
        });
        let total_nodes = brokers.len();
        let page_nodes = app.page_slice("ops_nodes", brokers);
        let rows: Vec<Vec<AnyElement>> = page_nodes
            .into_iter()
            .map(|b| {
                vec![
                    div().w_full().font_weight(FontWeight::MEDIUM).child(b.id.to_string()).into_any_element(),
                    div().w_full().overflow_hidden().text_ellipsis().whitespace_nowrap().child(b.host.clone()).into_any_element(),
                    div().w_full().child(b.port.to_string()).into_any_element(),
                    div().w_full().overflow_hidden().text_ellipsis().whitespace_nowrap().child(b.rack.unwrap_or_else(|| "-".into())).into_any_element(),
                    div().w_full().child(b.partition_count.to_string()).into_any_element(),
                    div().w_full().child(b.leader_count.to_string()).into_any_element(),
                ]
            })
            .collect();
        let node_cols = vec![
            Column::new("Broker ID", "id", ColWidth::Fixed(110.0)),
            Column::new("Host", "host", ColWidth::Flex),
            Column::new("Port", "port", ColWidth::Fixed(100.0)),
            Column::new(ch("机架 (Rack)", "Rack"), "rack", ColWidth::Fixed(150.0)),
            Column::new(ch("副本分区数", "Partitions"), "parts", ColWidth::Fixed(120.0)),
            Column::new("Leader 数", "leaders", ColWidth::Fixed(110.0)),
        ];
        root = root.child(section_card(
            ch("节点与机架分布", "Brokers & Rack Distribution"),
            render_paged_table(app, cx, "ops_nodes", node_cols, rows, total_nodes, &sb, sd, ch("暂无节点信息", "No broker info")),
            cx,
        ));
    }

    let broker_choices: Vec<Choice> = match app.ops_cluster_info {
        Some(ref info) if !info.brokers.is_empty() => info
            .brokers
            .iter()
            .map(|b| Choice::new(b.id.to_string(), format!("Broker #{} ({}:{})", b.id, b.host, b.port)))
            .collect(),
        _ => vec![Choice::new(app.ops_broker_sel.clone(), format!("Broker #{}", if app.ops_broker_sel.is_empty() { "0" } else { &app.ops_broker_sel }))],
    };
    let sel_val = if broker_choices.iter().any(|c| c.value.as_str() == app.ops_broker_sel) {
        app.ops_broker_sel.clone()
    } else {
        broker_choices.first().map(|c| c.value.to_string()).unwrap_or_else(|| "0".into())
    };
    let v_broker_sel = view.clone();
    let broker_sel = Select::new("ops-broker-select", broker_choices)
        .selected(sel_val)
        .size(ControlSize::Sm)
        .on_change(move |val, _, cx| {
            if let Ok(bid) = val.parse::<i32>() {
                v_broker_sel.update(cx, |v, cx| v.load_ops_brokers(Some(bid), cx));
            }
        });

    let v_nondefault = view.clone();
    let nondefault_sw = Switch::new("ops-only-nondefault", app.ops_only_nondefault)
        .label(ch("仅看非默认", "Non-default only"))
        .on_change(move |on, _, cx| {
            v_nondefault.update(cx, |v, cx| {
                v.ops_only_nondefault = on;
                v.tv_reset_page("ops_broker_cfgs");
                cx.notify();
            });
        });

    let v_refresh = view.clone();
    let toolbar = div()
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
                .gap_3()
                .child(div().w(px(280.0)).child(broker_sel))
                .child(div().w(px(240.0)).child(Input::new(&app.ops_broker_search)))
                .child(nondefault_sw),
        )
        .child(
            Button::new("ops-broker-refresh", ch("刷新配置", "Refresh"))
                .icon(IconName::RefreshCw)
                .size(ControlSize::Sm)
                .disabled(app.ops_broker_loading)
                .on_click(move |_, _, cx| {
                    v_refresh.update(cx, |v, cx| v.load_ops_brokers(None, cx));
                }),
        );

    let q = app.ops_broker_search_text.to_lowercase();
    let mut cfgs: Vec<ConfigEntryInfo> = app
        .ops_broker_configs
        .iter()
        .filter(|c| !app.ops_only_nondefault || !c.is_default)
        .filter(|c| {
            q.is_empty()
                || c.name.to_lowercase().contains(&q)
                || c.value.as_deref().unwrap_or("").to_lowercase().contains(&q)
        })
        .cloned()
        .collect();
    let (sb, sd) = app.tv_sort("ops_broker_cfgs", "name", false);
    cfgs.sort_by(|a, b| {
        let ord = match sb.as_str() {
            "value" => cmp_text(a.value.as_deref().unwrap_or(""), b.value.as_deref().unwrap_or(""), false),
            "source" => cmp_text(&a.source, &b.source, false),
            _ => cmp_text(&a.name, &b.name, false),
        };
        if sd { ord.reverse() } else { ord }
    });
    let total_cfg = cfgs.len();
    let page_cfgs = app.page_slice("ops_broker_cfgs", cfgs);

    let log_dirs = app
        .ops_broker_configs
        .iter()
        .find(|c| c.name == "log.dirs")
        .and_then(|c| c.value.clone())
        .unwrap_or_else(|| "-".to_string());

    let rows: Vec<Vec<AnyElement>> = page_cfgs
        .into_iter()
        .map(|c| {
            let val_str = if c.is_sensitive {
                ch("[敏感值已隐藏]", "[Sensitive value hidden]").to_string()
            } else {
                c.value.clone().unwrap_or_else(|| "null".into())
            };
            let mut flags = div().flex().flex_wrap().items_center().gap_1();
            if c.is_default {
                flags = flags.child(Badge::new(ch("默认", "Default")).tone(Tone::Neutral));
            } else {
                flags = flags.child(Badge::new(ch("自定义", "Custom")).tone(Tone::Accent));
            }
            if c.is_read_only {
                flags = flags.child(Badge::new(ch("只读", "RO")).tone(Tone::Warning));
            }
            vec![
                div().w_full().min_w_0().overflow_hidden().text_ellipsis().whitespace_nowrap().font_weight(FontWeight::MEDIUM).child(c.name).into_any_element(),
                div().w_full().min_w_0().overflow_hidden().text_ellipsis().whitespace_nowrap().child(short_text(&val_str, 200)).into_any_element(),
                div().w_full().min_w_0().overflow_hidden().text_ellipsis().whitespace_nowrap().child(if app_lang_en() { cfg_source_en_label(&c.source) } else { cfg_source_label(&c.source) }).into_any_element(),
                div().w_full().overflow_hidden().child(flags).into_any_element(),
            ]
        })
        .collect();

    let cfg_cols = vec![
        Column::new(ch("配置项", "Config"), "name", ColWidth::Fixed(260.0)),
        Column::new(ch("当前值", "Value"), "value", ColWidth::Flex),
        Column::new(ch("来源", "Source"), "source", ColWidth::Fixed(180.0)),
        Column::new(ch("属性", "Flags"), "", ColWidth::Fixed(160.0)),
    ];

    let cfg_body = div()
        .flex()
        .flex_col()
        .gap_3()
        .child(toolbar)
        .child(muted_hint(format!("log.dirs: {log_dirs}  ·  {} {total_cfg} {}", ch("筛选后配置项", "Filtered configs"), ch("项", "items")), cx))
        .child(render_paged_table(app, cx, "ops_broker_cfgs", cfg_cols, rows, total_cfg, &sb, sd, ch("无匹配配置项", "No matching configs")));

    let title = if app.ops_broker_loading {
        ch("Broker 配置（加载中…）", "Broker Configs (loading...)")
    } else {
        ch("Broker 配置", "Broker Configs")
    };
    root.child(section_card(title, cfg_body, cx)).into_any_element()
}

fn app_lang_en() -> bool {
    crate::i18n::is_en()
}

fn render_acl_tab(app: &KafkaApp, cx: &mut Context<KafkaApp>, view: &gpui::Entity<KafkaApp>) -> AnyElement {
    let type_choices = vec![
        Choice::new("any", ch("全部类型", "All types")),
        Choice::new("topic", "Topic"),
        Choice::new("group", ch("消费组 (Group)", "Consumer Group")),
        Choice::new("cluster", ch("集群 (Cluster)", "Cluster")),
        Choice::new("transactional_id", "Transactional ID"),
    ];
    let v_type = view.clone();
    let type_sel = Select::new("ops-acl-type-sel", type_choices)
        .selected(app.ops_acl_type.clone())
        .size(ControlSize::Sm)
        .on_change(move |val, _, cx| {
            v_type.update(cx, |v, cx| {
                v.ops_acl_type = val.to_string();
                cx.notify();
            });
        });

    let v_fetch = view.clone();
    let fetch_btn = Button::new("ops-acl-fetch", if app.ops_acl_loading { ch("查询中…", "Loading...") } else { ch("拉取 ACL", "Fetch ACLs") })
        .primary()
        .size(ControlSize::Sm)
        .disabled(app.ops_acl_loading)
        .on_click(move |_, _, cx| {
            v_fetch.update(cx, |v, cx| v.load_ops_acls(cx));
        });

    let perm_choices = vec![
        Choice::new("all", ch("全部权限", "All permissions")),
        Choice::new("ALLOW", "ALLOW"),
        Choice::new("DENY", "DENY"),
    ];
    let v_perm = view.clone();
    let perm_sel = Select::new("ops-acl-perm-sel", perm_choices)
        .selected(app.ops_acl_perm.clone())
        .size(ControlSize::Sm)
        .on_change(move |val, _, cx| {
            v_perm.update(cx, |v, cx| {
                v.ops_acl_perm = val.to_string();
                v.tv_reset_page("ops_acls");
                cx.notify();
            });
        });

    let q = app.ops_acl_search_text.to_lowercase();
    let mut filtered: Vec<AclEntryInfo> = app
        .ops_acls
        .iter()
        .filter(|a| app.ops_acl_perm == "all" || a.permission == app.ops_acl_perm)
        .filter(|a| {
            q.is_empty()
                || a.resource_name.to_lowercase().contains(&q)
                || a.principal.to_lowercase().contains(&q)
                || a.host.to_lowercase().contains(&q)
                || a.operation.to_lowercase().contains(&q)
                || a.resource_type.to_lowercase().contains(&q)
        })
        .cloned()
        .collect();

    let total_allow = filtered.iter().filter(|a| a.permission == "ALLOW").count();
    let total_deny = filtered.iter().filter(|a| a.permission == "DENY").count();

    let (sb, sd) = app.tv_sort("ops_acls", "name", false);
    filtered = sort_acls(filtered, &sb, sd);
    let total = filtered.len();
    let page_items = app.page_slice("ops_acls", filtered);
    let rows: Vec<Vec<AnyElement>> = page_items.into_iter().map(|a| acl_row_cells(&a)).collect();

    let toolbar = div()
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
                .child(div().w(px(200.0)).child(labeled_field(ch("拉取类型（远端）", "Fetch type (remote)"), type_sel, cx)))
                .child(fetch_btn),
        )
        .child(
            div()
                .flex()
                .flex_wrap()
                .items_end()
                .gap_3()
                .child(div().w(px(280.0)).child(labeled_field(ch("本地即时筛选（不重查）", "Local filter (no re-query)"), Input::new(&app.ops_acl_search), cx)))
                .child(div().w(px(150.0)).child(labeled_field(ch("权限", "Permission"), perm_sel, cx))),
        );

    let summary = div()
        .flex()
        .flex_wrap()
        .items_center()
        .gap_3()
        .child(muted_hint(
            format!(
                "{} {} · {} {} 条（ALLOW {} / DENY {}）",
                ch("已拉取", "Loaded"),
                app.ops_acls.len(),
                ch("本地匹配", "Matched"),
                total,
                total_allow,
                total_deny
            ),
            cx,
        ))
        .children(if !app.ops_acl_loaded {
            Some(muted_hint(ch("提示：尚未拉取 ACL。若集群未开启授权器或账号无 Describe 权限，查询会提示权限不足。", "Not loaded yet. Requires cluster authorization enabled and Describe permission."), cx))
        } else {
            None
        });

    let body = div()
        .flex()
        .flex_col()
        .gap_3()
        .child(toolbar)
        .child(summary)
        .child(render_paged_table(app, cx, "ops_acls", acl_columns(), rows, total, &sb, sd, ch("无匹配的 ACL 记录（可先点击「拉取 ACL」）", "No matching ACLs (click Fetch ACLs first)")));

    section_card(ch("ACL 权限列表", "ACL Bindings"), body, cx).into_any_element()
}

fn render_access_tab(app: &KafkaApp, cx: &mut Context<KafkaApp>, view: &gpui::Entity<KafkaApp>) -> AnyElement {
    let rt_choices = vec![
        Choice::new("Topic", "Topic"),
        Choice::new("Group", ch("消费组 (Group)", "Consumer Group")),
        Choice::new("Cluster", ch("集群 (Cluster)", "Cluster")),
        Choice::new("TransactionalId", "TransactionalId"),
    ];
    let v_rt = view.clone();
    let rt_sel = Select::new("ops-acc-rt", rt_choices)
        .selected(app.ops_acc_rt.clone())
        .size(ControlSize::Sm)
        .on_change(move |val, _, cx| {
            v_rt.update(cx, |v, cx| {
                v.ops_acc_rt = val.to_string();
                cx.notify();
            });
        });

    let op_choices = vec![
        Choice::new("READ", "READ"),
        Choice::new("WRITE", "WRITE"),
        Choice::new("CREATE", "CREATE"),
        Choice::new("DELETE", "DELETE"),
        Choice::new("ALTER", "ALTER"),
        Choice::new("DESCRIBE", "DESCRIBE"),
        Choice::new("ALTER_CONFIGS", "ALTER_CONFIGS"),
        Choice::new("DESCRIBE_CONFIGS", "DESCRIBE_CONFIGS"),
        Choice::new("ALL", "ALL"),
    ];
    let v_op = view.clone();
    let op_sel = Select::new("ops-acc-op", op_choices)
        .selected(app.ops_acc_op.clone())
        .size(ControlSize::Sm)
        .on_change(move |val, _, cx| {
            v_op.update(cx, |v, cx| {
                v.ops_acc_op = val.to_string();
                cx.notify();
            });
        });

    let v_fetch = view.clone();
    let fetch_btn = Button::new("ops-acc-fetch", if app.ops_acl_loading { ch("拉取中…", "Loading...") } else { ch("拉取全部 ACL", "Fetch all ACLs") })
        .primary()
        .size(ControlSize::Sm)
        .disabled(app.ops_acl_loading)
        .on_click(move |_, _, cx| {
            v_fetch.update(cx, |v, cx| {
                v.ops_acl_type = "any".to_string();
                v.load_ops_acls(cx);
            });
        });

    let form = div()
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
                .child(div().w(px(150.0)).child(labeled_field(ch("资源类型", "Resource Type"), rt_sel, cx)))
                .child(div().w(px(200.0)).child(labeled_field(ch("目标资源名", "Resource Name"), Input::new(&app.ops_acc_name), cx)))
                .child(div().w(px(210.0)).child(labeled_field("Principal", Input::new(&app.ops_acc_principal), cx)))
                .child(div().w(px(175.0)).child(labeled_field(ch("操作", "Operation"), op_sel, cx))),
        )
        .child(fetch_btn);

    let mut body = div().flex().flex_col().gap_3().child(form);

    if !app.ops_acl_loaded {
        body = body.child(muted_hint(
            ch("请先点击右上角「拉取全部 ACL」获取当前集群的权限规则，随后输入 Principal 与资源即可实时判定。", "Click Fetch all ACLs first, then type a Principal and resource to evaluate access live."),
            cx,
        ));
        return section_card(ch("有效权限诊断", "Effective Access Diagnosis"), body, cx).into_any_element();
    }

    if app.ops_acc_name_text.trim().is_empty() || app.ops_acc_principal_text.trim().is_empty() {
        body = body.child(muted_hint(
            ch("输入目标资源名与 Principal 后，下方即时给出判定结论（无需重复请求集群）。", "Enter resource name and principal to get a live verdict."),
            cx,
        ));
        return section_card(ch("有效权限诊断", "Effective Access Diagnosis"), body, cx).into_any_element();
    }

    let verdict = ops_service::evaluate_access(
        &app.ops_acls,
        &app.ops_acc_rt,
        app.ops_acc_name_text.trim(),
        app.ops_acc_principal_text.trim(),
        &app.ops_acc_op,
    );

    let (badge, desc) = match verdict.decision.as_str() {
        "allow" => (
            Badge::new(ch("允许 ALLOW", "ALLOW")).tone(Tone::Success),
            format!(
                "{}（DENY 0 条），{} {} 条 ALLOW 规则。",
                ch("未命中拒绝规则", "No DENY matched"),
                ch("命中", "matched"),
                verdict.allow_count
            ),
        ),
        "deny" => (
            Badge::new(ch("拒绝 DENY", "DENY")).tone(Tone::Danger),
            format!(
                "{} {} 条 DENY 规则（Kafka Authorizer 规则为 DENY 优先于 ALLOW）。",
                ch("命中明确拒绝规则", "Matched explicit DENY rules:"),
                verdict.deny_count
            ),
        ),
        _ => (
            Badge::new(ch("无匹配规则 · 默认拒绝", "No match · Denied by default")).tone(Tone::Warning),
            ch("未命中任何匹配的 ALLOW 规则。开启 ACL 授权的集群默认拒绝未显式授权的操作。", "No matching ALLOW rule. Brokers with an authorizer deny ungranted access by default.").to_string(),
        ),
    };

    let result_bar = div()
        .flex()
        .flex_wrap()
        .items_center()
        .gap_3()
        .child(badge)
        .child(muted_hint(desc, cx));

    let hint_line = muted_hint(
        format!(
            "{}: {}  ·  {}: {}  ·  {}: {}  ·  {}: {}",
            ch("判定 Principal", "Principal"),
            app.ops_acc_principal_text.trim(),
            ch("操作", "Op"),
            app.ops_acc_op,
            ch("资源", "Resource"),
            format!("{}/{}", app.ops_acc_rt, app.ops_acc_name_text.trim()),
            ch("规则依据", "Basis"),
            ch("精确或前缀匹配 + 通配 Principal（如 User:*）+ ALL 操作已纳入匹配", "Exact/prefix match, wildcard principals and ALL ops included"),
        ),
        cx,
    );

    body = body.child(result_bar).child(hint_line);

    if !verdict.matched.is_empty() {
        let (sb, sd) = app.tv_sort("ops_acc_matches", "perm", false);
        let matched_sorted = sort_acls(verdict.matched, &sb, sd);
        let total = matched_sorted.len();
        let page_items = app.page_slice("ops_acc_matches", matched_sorted);
        let rows: Vec<Vec<AnyElement>> = page_items.into_iter().map(|a| acl_row_cells(&a)).collect();
        body = body.child(muted_hint(format!("{} {} 条", ch("命中规则明细", "Matched rules:"), total), cx));
        body = body.child(render_paged_table(app, cx, "ops_acc_matches", acl_columns(), rows, total, &sb, sd, ch("无命中规则", "No matching rules")));
    }

    section_card(ch("有效权限诊断", "Effective Access Diagnosis"), body, cx).into_any_element()
}

pub fn render(app: &KafkaApp, cx: &mut Context<KafkaApp>) -> AnyElement {
    let view = cx.entity();

    let header = div()
        .flex()
        .items_center()
        .justify_between()
        .child(page_title(ch("集群运维（只读）", "Cluster Ops (Read-only)")))
        .child(muted_hint(ch("仅查询集群配置、权限与拓扑信息，不修改集群状态", "Inspects configs, ACLs and topology without changing cluster state"), cx));

    let tab_btn = |id: &'static str, key: &str, label: &str| {
        let v = view.clone();
        let key_s = key.to_string();
        let active = app.ops_tab == key;
        Button::new(id, label.to_string())
            .variant(if active { ButtonVariant::Primary } else { ButtonVariant::Secondary })
            .size(ControlSize::Sm)
            .on_click(move |_, _, cx| {
                let key_c = key_s.clone();
                v.update(cx, |v, cx| {
                    v.ops_tab = key_c.clone();
                    if v.ops_cluster_info.is_none() && key_c == "brokers" {
                        v.load_ops_brokers(None, cx);
                    }
                    cx.notify();
                });
            })
    };

    let tabs = div()
        .flex()
        .flex_wrap()
        .gap_2()
        .child(tab_btn("ops-tab-brokers", "brokers", ch("节点与 Broker 配置", "Brokers & Configs")))
        .child(tab_btn("ops-tab-acl", "acl", ch("ACL 权限查询", "ACL Browser")))
        .child(tab_btn("ops-tab-access", "access", ch("有效权限诊断", "Effective Access")));

    let body = match app.ops_tab.as_str() {
        "acl" => render_acl_tab(app, cx, &view),
        "access" => render_access_tab(app, cx, &view),
        _ => render_brokers_tab(app, cx, &view),
    };

    let root = div().flex().flex_col().gap_3().child(header).child(tabs).child(body);
    page_scroll("ops-scroll", root).into_any_element()
}
