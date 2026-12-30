use crate::i18n::{ch, tr};
use std::future::Future;
use std::sync::atomic::{AtomicU64, Ordering};
static WINDOW_SEQ: AtomicU64 = AtomicU64::new(1);
use std::sync::Arc;
use std::time::Duration;

use ely_core::buttons::{Button, ButtonVariant, IconButton};
use ely_core::data_display::{Badge, Tone};
use ely_core::feedback::{Toast, ToastViewport, Toaster};
use ely_core::forms::{InputEvent, TextInput, json_highlights};
use ely_core::navigation::NavItem;
use ely_core::primitives::{FocusScope, Icon, IconName, Severity};
use ely_core::theme::{ActiveTheme, ControlSize, IconSize, Mode, Theme};
use gpui::{StatefulInteractiveElement, WindowControlArea,
    AppContext as _, Context, Entity, FocusHandle, InteractiveElement, IntoElement, ParentElement,
    Render, SharedString, Styled, Subscription, Window, div, px,
};
use kafka_core::kafka::cluster_service::ClusterOverview;
use kafka_core::kafka::consumer_service::ConsumedMessage;
use kafka_core::kafka::group_service::{ConsumerGroupDetail, ConsumerGroupInfo};
use kafka_core::kafka::ops_service::{AclEntryInfo, ClusterAdminInfo};
use kafka_core::kafka::export_service::ExportProgress;
use kafka_core::kafka::topic_service::{ConfigEntryInfo, PartitionOffset, TopicDetail, TopicInfo};
use kafka_core::logging::LogEntry;
use kafka_core::service::KafkaCore;
use kafka_core::store::AppSettings;
use kafka_core::store::connection_store::ConnectionRecord;
use kafka_core::CoreEvent;
use tokio::runtime::Runtime;

use crate::pages;
use crate::ui_helpers::short_text;

#[derive(Clone, PartialEq, Eq)]
pub enum Page {
    Dashboard,
    Connections,
    Topics,
    TopicDetail(String),
    Groups,
    GroupDetail(String),
    Export,
    Ops,
    Settings,
    Feedback,
    Logs,
}

impl Page {
    pub fn nav_key(&self) -> &'static str {
        match self {
            Self::Dashboard => "dashboard",
            Self::Connections => "connections",
            Self::Topics | Self::TopicDetail(_) => "topics",
            Self::Groups | Self::GroupDetail(_) => "groups",
            Self::Export => "export",
            Self::Ops => "ops",
            Self::Settings => "settings",
            Self::Feedback => "feedback",
            Self::Logs => "logs",
        }
    }
}

#[derive(Clone)]
pub enum ModalState {
    None,
    ConnectionForm,
    Alert { title: String, message: String, severity: Severity },
    CreateTopic,
    ConfirmDeleteConnection(String),
    MessageDetail(ConsumedMessage),
    Licenses,
    AboutProduct,
    Update,
}

#[derive(Clone)]
pub struct ClusterTab {
    pub token: String,
    pub conn_id: Option<String>,
    pub ws_page: Page,
    pub overview: Option<ClusterOverview>,
    pub topics: Vec<TopicInfo>,
    pub topic_search_text: String,
    pub show_internal_topics: bool,
    pub topic_detail: Option<TopicDetail>,
    pub topic_offsets: Vec<PartitionOffset>,
    pub topic_configs: Vec<ConfigEntryInfo>,
    pub topic_detail_tab: String,
    pub td_part_sel: String,
    pub td_messages: Vec<ConsumedMessage>,
    pub groups: Vec<ConsumerGroupInfo>,
    pub group_search_text: String,
    pub group_detail: Option<ConsumerGroupDetail>,
    pub group_detail_tab: String,
    pub ex_topic_text: String,
    pub ex_start_mode: String,
    pub ex_offset_text: String,
    pub ex_progress: Option<ExportProgress>,
    pub ex_running: bool,
    pub gd_lag_filter: String,
    pub msg_local_text: String,
    pub groups_hide_empty: bool,
    pub ops_tab: String,
    pub ops_cluster_info: Option<ClusterAdminInfo>,
    pub ops_broker_sel: String,
    pub ops_broker_configs: Vec<ConfigEntryInfo>,
    pub ops_broker_search_text: String,
    pub ops_only_nondefault: bool,
    pub ops_acl_type: String,
    pub ops_acls: Vec<AclEntryInfo>,
    pub ops_acl_loaded: bool,
    pub ops_acl_search_text: String,
    pub ops_acl_perm: String,
    pub ops_acc_rt: String,
    pub ops_acc_name_text: String,
    pub ops_acc_principal_text: String,
    pub ops_acc_op: String,
}

fn is_workspace_page(p: &Page) -> bool {
    matches!(p, Page::Dashboard | Page::Topics | Page::TopicDetail(_) | Page::Groups | Page::GroupDetail(_) | Page::Export | Page::Ops)
}

impl ClusterTab {
    fn blank(conn_id: Option<String>, token: String) -> Self {
        Self {
            token,
            conn_id,
            ws_page: Page::Topics,
            overview: None,
            topics: Vec::new(),
            topic_search_text: String::new(),
            show_internal_topics: false,
            topic_detail: None,
            topic_offsets: Vec::new(),
            topic_configs: Vec::new(),
            topic_detail_tab: "messages".to_string(),
            td_part_sel: "all".to_string(),
            td_messages: Vec::new(),
            groups: Vec::new(),
            group_search_text: String::new(),
            group_detail: None,
            group_detail_tab: "offsets".to_string(),
            ex_topic_text: String::new(),
            ex_start_mode: "latest".to_string(),
            ex_offset_text: String::new(),
            ex_progress: None,
            ex_running: false,
            gd_lag_filter: "all".to_string(),
            msg_local_text: String::new(),
            groups_hide_empty: false,
            ops_tab: "brokers".to_string(),
            ops_cluster_info: None,
            ops_broker_sel: String::new(),
            ops_broker_configs: Vec::new(),
            ops_broker_search_text: String::new(),
            ops_only_nondefault: false,
            ops_acl_type: "any".to_string(),
            ops_acls: Vec::new(),
            ops_acl_loaded: false,
            ops_acl_search_text: String::new(),
            ops_acl_perm: "all".to_string(),
            ops_acc_rt: "Topic".to_string(),
            ops_acc_name_text: String::new(),
            ops_acc_principal_text: String::new(),
            ops_acc_op: "READ".to_string(),
        }
    }
}

pub struct KafkaApp {
    pub(crate) _rt: Arc<Runtime>,
    pub(crate) rt: tokio::runtime::Handle,
    pub(crate) core: Arc<KafkaCore>,
    pub(crate) root_focus: FocusHandle,
    pub(crate) app_icon: std::sync::Arc<gpui::Image>,
    pub(crate) toaster: Entity<Toaster>,
    pub(crate) page: Page,
    pub(crate) return_page: Option<Page>,
    pub(crate) window_token: String,
    pub(crate) table_states: std::collections::HashMap<String, crate::datatable::TableViewState>,
    pub(crate) viewport_width: f32,
    pub(crate) viewport_height: f32,
    pub(crate) tabs: Vec<ClusterTab>,
    pub(crate) active_tab_idx: usize,
    pub(crate) last_set_window_title: Option<String>,
    pub(crate) topic_detail_tab: String,
    pub(crate) group_detail_tab: String,
    pub(crate) conn_read_only: bool,
    pub(crate) conn_sec_open: bool,
    pub(crate) td_adv_filter_open: bool,
    pub(crate) td_part_sel: String,
    pub(crate) modal: ModalState,
    pub(crate) about_open: bool,
    pub(crate) conn_menu_open: bool,
    pub(crate) notice: Option<(bool, String)>,
    pub(crate) license_pkg_idx: usize,
    pub(crate) pending_modal: Option<ModalState>,

    pub(crate) connections: Vec<ConnectionRecord>,
    pub(crate) active_conn_id: Option<String>,
    pub(crate) overview: Option<ClusterOverview>,
    pub(crate) topics: Vec<TopicInfo>,
    pub(crate) groups: Vec<ConsumerGroupInfo>,
    pub(crate) settings: AppSettings,
    pub(crate) logs: Vec<LogEntry>,
    pub(crate) pending_logs: Vec<LogEntry>,

    pub(crate) editing_conn_id: String,
    pub(crate) conn_ssl: bool,
    pub(crate) conn_sasl_mech: String,
    pub(crate) conn_verify_cert: bool,
    pub(crate) show_conn_advanced: bool,
    pub(crate) conn_name: Entity<TextInput>,
    pub(crate) conn_brokers: Entity<TextInput>,
    pub(crate) conn_client_id: Entity<TextInput>,
    pub(crate) conn_sasl_user: Entity<TextInput>,
    pub(crate) conn_sasl_pass: Entity<TextInput>,
    pub(crate) conn_ssl_ca: Entity<TextInput>,
    pub(crate) conn_description: Entity<TextInput>,
    pub(crate) conn_props: Entity<TextInput>,

    pub(crate) topic_search: Entity<TextInput>,
    pub(crate) topic_search_text: String,
    pub(crate) show_internal_topics: bool,
    pub(crate) group_search: Entity<TextInput>,
    pub(crate) group_search_text: String,

    pub(crate) new_topic_name: Entity<TextInput>,
    pub(crate) new_topic_partitions: Entity<TextInput>,
    pub(crate) new_topic_replicas: Entity<TextInput>,
    pub(crate) new_topic_config: Entity<TextInput>,

    pub(crate) topic_detail: Option<TopicDetail>,
    pub(crate) topic_offsets: Vec<PartitionOffset>,
    pub(crate) topic_configs: Vec<ConfigEntryInfo>,
    pub(crate) td_cfg_search: Entity<TextInput>,
    pub(crate) td_cfg_search_text: String,
    pub(crate) td_fetch_offset: Entity<TextInput>,
    pub(crate) td_fetch_end: Entity<TextInput>,
    pub(crate) td_fetch_limit: Entity<TextInput>,
    pub(crate) td_fetch_key: Entity<TextInput>,
    pub(crate) td_fetch_val: Entity<TextInput>,
    pub(crate) td_fetch_ts: Entity<TextInput>,
    pub(crate) td_from_beginning: bool,
    pub(crate) td_regex: bool,
    pub(crate) td_read_committed: bool,
    pub(crate) td_loading_msgs: bool,
    pub(crate) td_messages: Vec<ConsumedMessage>,
    pub(crate) msg_local_search: Entity<TextInput>,
    pub(crate) msg_local_search_text: String,
    pub(crate) td_query_seq: u64,
    pub(crate) td_meta_seq: u64,
    pub(crate) gd_lag_filter: String,



    pub(crate) group_detail: Option<ConsumerGroupDetail>,
    pub(crate) gd_topic_filter: Entity<TextInput>,
    pub(crate) groups_hide_empty: bool,

    pub(crate) ops_tab: String,
    pub(crate) ops_cluster_info: Option<ClusterAdminInfo>,
    pub(crate) ops_broker_sel: String,
    pub(crate) ops_broker_configs: Vec<ConfigEntryInfo>,
    pub(crate) ops_broker_loading: bool,
    pub(crate) ops_broker_search: Entity<TextInput>,
    pub(crate) ops_broker_search_text: String,
    pub(crate) ops_only_nondefault: bool,
    pub(crate) ops_acl_type: String,
    pub(crate) ops_acls: Vec<AclEntryInfo>,
    pub(crate) ops_acl_loaded: bool,
    pub(crate) ops_acl_loading: bool,
    pub(crate) ops_acl_search: Entity<TextInput>,
    pub(crate) ops_acl_search_text: String,
    pub(crate) ops_acl_perm: String,
    pub(crate) ops_acc_rt: String,
    pub(crate) ops_acc_name: Entity<TextInput>,
    pub(crate) ops_acc_name_text: String,
    pub(crate) ops_acc_principal: Entity<TextInput>,
    pub(crate) ops_acc_principal_text: String,
    pub(crate) ops_acc_op: String,

    pub(crate) ex_topic: Entity<TextInput>,
    pub(crate) ex_max: Entity<TextInput>,
    pub(crate) ex_path: Entity<TextInput>,
    pub(crate) ex_start_offset: Entity<TextInput>,
    pub(crate) ex_start_mode: String,
    pub(crate) ex_format: String,
    pub(crate) ex_progress: Option<ExportProgress>,
    pub(crate) ex_running: bool,

    pub(crate) fb_kind: String,
    pub(crate) fb_title: Entity<TextInput>,
    pub(crate) fb_desc: Entity<TextInput>,
    pub(crate) fb_repo: Entity<TextInput>,
    pub(crate) fb_token: Entity<TextInput>,
    pub(crate) fb_include_logs: bool,
    pub(crate) fb_log_level: String,
    pub(crate) fb_log_max_lines: Entity<TextInput>,
    pub(crate) fb_sending: bool,
    pub(crate) fb_last_issue_url: Option<String>,
    pub(crate) fb_saved_log_path: Option<String>,

    pub(crate) log_level_filter: String,
    pub(crate) log_keyword: Entity<TextInput>,
    pub(crate) log_keyword_text: String,
    pub(crate) error_badge_count: usize,

    pub(crate) detail_text: Entity<TextInput>,
    pub(crate) detail_scroll: gpui::ScrollHandle,
    pub(crate) upd_checking: bool,
    pub(crate) upd_downloading: bool,
    pub(crate) upd_info: Option<crate::updater::ReleaseInfo>,
    pub(crate) upd_message: String,
    pub(crate) upd_downloaded: std::sync::Arc<std::sync::atomic::AtomicU64>,
    pub(crate) upd_expected: std::sync::Arc<std::sync::atomic::AtomicU64>,
    pub(crate) upd_cancel: std::sync::Arc<std::sync::atomic::AtomicBool>,
    pub(crate) upd_staged_dir: Option<std::path::PathBuf>,
    pub(crate) upd_notes_scroll: gpui::ScrollHandle,

    pub(crate) _subscriptions: Vec<Subscription>,
}

fn make_input(window: &mut Window, cx: &mut Context<KafkaApp>, placeholder: &str, multi: Option<(usize, usize)>) -> Entity<TextInput> {
    let p = placeholder.to_string();
    cx.new(move |cx| {
        let mut t = TextInput::new(window, cx).placeholder(p);
        if let Some((min, max)) = multi {
            t = t.multi_line(min, max);
        }
        t
    })
}

impl KafkaApp {
    pub fn new(rt: Arc<Runtime>, core: Arc<KafkaCore>, initial_conn_id: Option<String>, window: &mut Window, cx: &mut Context<Self>) -> Self {
        let settings = core.store.blocking_read().get_settings();
        let connections: Vec<ConnectionRecord> = core.store.blocking_read().list().into_iter().cloned().collect();
        let active_conn_id = initial_conn_id.or_else(|| core.store.blocking_read().get_active().map(|s| s.to_string()));
        let logs = core.log_service.get_logs();

        let topic_search = make_input(window, cx, tr("搜索 Topic 名称…"), None);
        let group_search = make_input(window, cx, tr("搜索 Group ID…"), None);
        let mut subscriptions = Vec::new();
        subscriptions.push(cx.subscribe(&topic_search, |this, input, _evt: &InputEvent, cx| {
            this.topic_search_text = input.read(cx).text().to_string();
            this.tv_reset_page("topics");
            cx.notify();
        }));
        subscriptions.push(cx.subscribe(&group_search, |this, input, _evt: &InputEvent, cx| {
            this.group_search_text = input.read(cx).text().to_string();
            this.tv_reset_page("groups");
            cx.notify();
        }));
        let td_cfg_search = make_input(window, cx, "按配置名过滤…", None);
        subscriptions.push(cx.subscribe(&td_cfg_search, |this, input, _evt: &InputEvent, cx| {
            this.td_cfg_search_text = input.read(cx).text().to_string();
            this.tv_reset_page("td_configs");
            cx.notify();
        }));

        let log_keyword = make_input(window, cx, tr("搜索日志内容…"), None);
        subscriptions.push(cx.subscribe(&log_keyword, |this, input, _evt: &InputEvent, cx| {
            this.log_keyword_text = input.read(cx).text().to_string();
            cx.notify();
        }));

        let msg_local_search = make_input(window, cx, ch("在当前结果中搜索 Key / Value…", "Filter loaded Key / Value..."), None);
        subscriptions.push(cx.subscribe(&msg_local_search, |this, input, _evt: &InputEvent, cx| {
            this.msg_local_search_text = input.read(cx).text().to_string();
            this.tv_reset_page("td_msgs");
            cx.notify();
        }));

        let ops_broker_search = make_input(window, cx, ch("搜索 Broker 配置项或值…", "Search broker config key or value..."), None);
        subscriptions.push(cx.subscribe(&ops_broker_search, |this, input, _evt: &InputEvent, cx| {
            this.ops_broker_search_text = input.read(cx).text().to_string();
            this.tv_reset_page("ops_broker_cfgs");
            cx.notify();
        }));
        let ops_acl_search = make_input(window, cx, ch("本地筛选资源名 / Principal / Host / 操作…", "Filter loaded resource / principal / host / operation..."), None);
        subscriptions.push(cx.subscribe(&ops_acl_search, |this, input, _evt: &InputEvent, cx| {
            this.ops_acl_search_text = input.read(cx).text().to_string();
            this.tv_reset_page("ops_acls");
            cx.notify();
        }));
        let ops_acc_name = make_input(window, cx, ch("目标资源名，如 orders-topic", "Target resource name, e.g. orders-topic"), None);
        subscriptions.push(cx.subscribe(&ops_acc_name, |this, input, _evt: &InputEvent, cx| {
            this.ops_acc_name_text = input.read(cx).text().to_string();
            cx.notify();
        }));
        let ops_acc_principal = make_input(window, cx, ch("Principal，如 User:app-prod（可省 User:）", "Principal, e.g. User:app-prod (User: optional)"), None);
        subscriptions.push(cx.subscribe(&ops_acc_principal, |this, input, _evt: &InputEvent, cx| {
            this.ops_acc_principal_text = input.read(cx).text().to_string();
            cx.notify();
        }));

        let root_focus = cx.focus_handle();
        crate::i18n::set_language(&settings.language);

        let seq = WINDOW_SEQ.fetch_add(1, Ordering::Relaxed);
        let token = format!("win-{}-{}", chrono::Local::now().timestamp_millis(), seq);
        let mut app = Self {
            _rt: rt.clone(),
            rt: rt.handle().clone(),
            core: core.clone(),
            root_focus: root_focus.clone(),
            app_icon: std::sync::Arc::new(gpui::Image::from_bytes(gpui::ImageFormat::Png, include_bytes!("../assets/icon.png").to_vec())),
            toaster: cx.new(|_| Toaster::default()),
            page: Page::Dashboard,
            return_page: None,
            window_token: token,
            table_states: std::collections::HashMap::new(),
            viewport_width: 1280.0,
            viewport_height: 800.0,
            tabs: Vec::new(),
            active_tab_idx: 0,
            last_set_window_title: None,
            topic_detail_tab: "messages".to_string(),
            group_detail_tab: "offsets".to_string(),
            conn_read_only: false,
            conn_sec_open: false,
            td_adv_filter_open: false,
            td_part_sel: "all".to_string(),
            modal: ModalState::None,
            about_open: false,
            conn_menu_open: false,
            notice: None,
            license_pkg_idx: 0,
            pending_modal: None,
            connections,
            active_conn_id,
            overview: None,
            topics: Vec::new(),
            groups: Vec::new(),
            settings,
            logs,
            pending_logs: Vec::new(),

            editing_conn_id: String::new(),
            conn_ssl: false,
            conn_sasl_mech: String::new(),
            conn_verify_cert: true,
            show_conn_advanced: false,
            conn_name: make_input(window, cx, "例如：本地开发集群", None),
            conn_brokers: make_input(window, cx, "每行一个地址，例如：\n127.0.0.1:9092", Some((2, 4))),
            conn_client_id: {
                let e = make_input(window, cx, "kafka-client", None);
                e.update(cx, |t, cx| t.set_text("kafka-client", cx));
                e
            },
            conn_sasl_user: make_input(window, cx, tr("SASL 用户名"), None),
            conn_sasl_pass: cx.new(|cx| TextInput::new(window, cx).placeholder("SASL 密码").masked()),
            conn_ssl_ca: make_input(window, cx, "可选：CA 证书文件路径（pem/crt）", None),
            conn_description: make_input(window, cx, "可选备注说明", None),
            conn_props: make_input(window, cx, "可选高级 librdkafka 参数，每行一个 key=value\n例如：\nssl.endpoint.identification.algorithm=none\nsession.timeout.ms=45000", Some((3, 7))),

            topic_search,
            topic_search_text: String::new(),
            show_internal_topics: false,
            group_search,
            group_search_text: String::new(),

            new_topic_name: make_input(window, cx, tr("Topic 名称"), None),
            new_topic_partitions: {
                let e = make_input(window, cx, tr("分区数"), None);
                e.update(cx, |t, cx| t.set_text("3", cx));
                e
            },
            new_topic_replicas: {
                let e = make_input(window, cx, tr("副本因子"), None);
                e.update(cx, |t, cx| t.set_text("1", cx));
                e
            },
            new_topic_config: make_input(window, cx, "可选 Topic 配置，每行 key=value\n例如：retention.ms=86400000\ncleanup.policy=delete", Some((3, 6))),

            topic_detail: None,
            topic_offsets: Vec::new(),
            topic_configs: Vec::new(),
            td_cfg_search,
            td_cfg_search_text: String::new(),
            td_fetch_offset: make_input(window, cx, "起始 Offset（可选）", None),
            td_fetch_end: make_input(window, cx, "结束 Offset（可选）", None),
            td_fetch_limit: {
                let e = make_input(window, cx, "条数", None);
                e.update(cx, |t, cx| t.set_text("50", cx));
                e
            },
            td_fetch_key: make_input(window, cx, "Key 过滤（子串或正则）", None),
            td_fetch_val: make_input(window, cx, "Value 过滤（子串或正则）", None),
            td_fetch_ts: make_input(window, cx, "起始时间戳 ms 或 2026-01-01 12:00:00", None),
            td_from_beginning: false,
            td_regex: false,
            td_read_committed: false,
            td_loading_msgs: false,
            td_messages: Vec::new(),
            msg_local_search: msg_local_search.clone(),
            msg_local_search_text: String::new(),
            td_query_seq: 0,
            td_meta_seq: 0,
            gd_lag_filter: "all".to_string(),



            group_detail: None,
            gd_topic_filter: make_input(window, cx, "Topic 过滤关键词（缩小 Lag 查询范围，可选）", None),
            groups_hide_empty: false,

            ops_tab: "brokers".to_string(),
            ops_cluster_info: None,
            ops_broker_sel: String::new(),
            ops_broker_configs: Vec::new(),
            ops_broker_loading: false,
            ops_broker_search,
            ops_broker_search_text: String::new(),
            ops_only_nondefault: false,
            ops_acl_type: "any".to_string(),
            ops_acls: Vec::new(),
            ops_acl_loaded: false,
            ops_acl_loading: false,
            ops_acl_search,
            ops_acl_search_text: String::new(),
            ops_acl_perm: "all".to_string(),
            ops_acc_rt: "Topic".to_string(),
            ops_acc_name,
            ops_acc_name_text: String::new(),
            ops_acc_principal,
            ops_acc_principal_text: String::new(),
            ops_acc_op: "READ".to_string(),

            ex_topic: make_input(window, cx, tr("导出 Topic"), None),
            ex_max: {
                let e = make_input(window, cx, "最大导出条数", None);
                e.update(cx, |t, cx| t.set_text("5000", cx));
                e
            },
            ex_path: make_input(window, cx, "保存路径，如 C:\\export.jsonl", None),
            ex_start_offset: make_input(window, cx, "起始 Offset 数值", None),
            ex_start_mode: "latest".to_string(),
            ex_format: "jsonl".to_string(),
            ex_progress: None,
            ex_running: false,

            fb_kind: "bug".to_string(),
            fb_title: make_input(window, cx, ch("简要描述问题或建议", "Briefly describe the issue or idea"), None),
            fb_desc: make_input(window, cx, ch("详细说明现象、复现步骤、期望行为…", "Describe symptoms, reproduction steps, expected behavior..."), Some((5, 12))),
            fb_repo: {
                let e = make_input(window, cx, "owner/repo", None);
                e.update(cx, |t, cx| t.set_text(crate::feedback::DEFAULT_GITHUB_REPO.to_string(), cx));
                e
            },
            fb_token: cx.new(|cx| TextInput::new(window, cx).placeholder("ghp_... / github_pat_...").masked()),
            fb_include_logs: true,
            fb_log_level: "info".to_string(),
            fb_log_max_lines: {
                let e = make_input(window, cx, "最大日志行数", None);
                e.update(cx, |t, cx| t.set_text("500".to_string(), cx));
                e
            },
            fb_sending: false,
            fb_last_issue_url: None,
            fb_saved_log_path: None,

            log_level_filter: "all".to_string(),
            log_keyword,
            log_keyword_text: String::new(),
            error_badge_count: 0,

            detail_text: cx.new(|cx| TextInput::new(window, cx).multi_line(10, 20_000).placeholder("消息内容").highlighter(json_highlights)),
            detail_scroll: gpui::ScrollHandle::new(),
            upd_checking: false,
            upd_downloading: false,
            upd_info: None,
            upd_message: String::new(),
            upd_downloaded: std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0)),
            upd_expected: std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0)),
            upd_cancel: std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false)),
            upd_staged_dir: None,
            upd_notes_scroll: gpui::ScrollHandle::new(),

            _subscriptions: subscriptions,
        };

        let mut event_rx = core.events_tx.subscribe();
        cx.spawn(async move |this, cx| {
            loop {
                match event_rx.recv().await {
                    Ok(event) => {
                        if this.update(cx, |view, cx| view.on_core_event(event, cx)).is_err() {
                            break;
                        }
                    }
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => continue,
                    Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
                }
            }
        })
        .detach();

        cx.spawn(async move |this, cx| {
            loop {
                cx.background_executor().timer(Duration::from_millis(150)).await;
                if this.update(cx, |view, cx| view.flush_pending(cx)).is_err() {
                    break;
                }
            }
        })
        .detach();

        cx.spawn(async move |this, cx| {
            cx.background_executor().timer(Duration::from_millis(200)).await;
            let _ = this.update(cx, |view, cx| {
                if let Some(modal) = view.pending_modal.take() {
                    view.modal = modal;
                }
                cx.notify();
            });
        })
        .detach();

        window.focus(&app.root_focus, cx);
        app.refresh_connections_list(cx);
        if app.settings.auto_check_update {
            cx.spawn(async move |this, cx| {
                cx.background_executor().timer(Duration::from_secs(3)).await;
                let _ = this.update(cx, |view, cx| view.check_for_update(false, cx));
            })
            .detach();
        }
        if let Some(cid) = app.active_conn_id.clone() {
            let seq = WINDOW_SEQ.fetch_add(1, Ordering::Relaxed);
            let tab_token = format!("tab-init-{}-{}", chrono::Local::now().timestamp_millis(), seq);
            let mut first = ClusterTab::blank(Some(cid), tab_token);
            first.ws_page = Page::Topics;
            app.window_token = first.token.clone();
            app.tabs.push(first);
            app.page = Page::Topics;
            app.restore_active_tab_snapshot(cx);
            app.load_topics(cx);
        } else {
            app.page = Page::Dashboard;
        }

        app
    }

    pub(crate) fn spawn_bg<T, Fut, Done>(&self, cx: &mut Context<Self>, fut: Fut, on_done: Done)
    where
        T: Send + 'static,
        Fut: Future<Output = T> + Send + 'static,
        Done: FnOnce(&mut Self, T, &mut Context<Self>) + 'static,
    {
        let handle = self.rt.clone();
        let (tx, rx) = tokio::sync::oneshot::channel::<T>();
        handle.spawn(async move {
            let out = fut.await;
            let _ = tx.send(out);
        });
        cx.spawn(async move |this, cx| {
            if let Ok(out) = rx.await {
                let _ = this.update(cx, |view, cx| {
                    on_done(view, out, cx);
                    cx.notify();
                });
            }
        })
        .detach();
    }

    pub(crate) fn toast(&self, cx: &mut Context<Self>, msg: impl Into<SharedString>, severity: Severity) {
        let text = msg.into();
        let toaster = self.toaster.clone();
        toaster.update(cx, |t, cx| {
            t.push(Toast::new(text).severity(severity), cx);
        });
    }

    pub(crate) fn prompt_save_path<F>(&mut self, cx: &mut Context<Self>, default_name: &str, on_selected: F)
    where
        F: FnOnce(&mut Self, String, &mut Context<Self>) + 'static,
    {
        let dir = std::env::var_os("USERPROFILE")
            .map(std::path::PathBuf::from)
            .map(|h| h.join("Downloads"))
            .filter(|d| d.exists())
            .or_else(|| std::env::current_dir().ok())
            .unwrap_or_else(std::env::temp_dir);
        let rx = cx.prompt_for_new_path(&dir, Some(default_name));
        self.spawn_bg(
            cx,
            async move {
                match rx.await {
                    Ok(Ok(Some(path))) => {
                        let s = path.to_string_lossy().to_string();
                        if s.trim().is_empty() { None } else { Some(s) }
                    }
                    _ => None,
                }
            },
            move |view, path_opt, cx| {
                if let Some(p) = path_opt {
                    on_selected(view, p, cx);
                }
            },
        );
    }

    pub(crate) fn set_input(&self, entity: &Entity<TextInput>, text: &str, cx: &mut Context<Self>) {
        entity.update(cx, |t, cx| t.set_text(text.to_string(), cx));
    }

    fn on_core_event(&mut self, event: CoreEvent, cx: &mut Context<Self>) {
        match event {
            CoreEvent::ConnectionChanged(_) => {
                self.refresh_connections_list(cx);
            }
            CoreEvent::ExportProgress(p) => {
                if p.tag != self.window_token {
                    if let Some(tab) = self.tabs.iter_mut().find(|t| t.token == p.tag) {
                        tab.ex_running = p.status == "running";
                        tab.ex_progress = Some(p);
                    }
                    return;
                }
                let done = p.status != "running";
                if done && self.ex_running {
                    match p.status.as_str() {
                        "completed" => self.toast(cx, format!("导出完成：共写入 {} 条消息", p.current), Severity::Success),
                        "cancelled" => self.toast(cx, "导出已取消", Severity::Warning),
                        _ => self.toast(cx, p.error.clone().unwrap_or_else(|| "导出失败".into()), Severity::Danger),
                    }
                }
                self.ex_running = p.status == "running";
                self.ex_progress = Some(p);
                if let Some(tab) = self.tabs.get_mut(self.active_tab_idx) {
                    tab.ex_running = self.ex_running;
                    tab.ex_progress = self.ex_progress.clone();
                }
                cx.notify();
            }
            CoreEvent::Log(entry) => {
                if entry.level == "error" {
                    self.error_badge_count += 1;
                    cx.notify();
                }
                self.pending_logs.push(entry);
                if self.pending_logs.len() > 5000 {
                    self.pending_logs.clear();
                }
            }
        }
    }

    fn flush_pending(&mut self, cx: &mut Context<Self>) {
        if !self.pending_logs.is_empty() {
            self.logs.extend(std::mem::take(&mut self.pending_logs));
            if self.logs.len() > 5000 {
                let drop_n = self.logs.len() - 5000;
                self.logs.drain(..drop_n);
            }
            if self.page == Page::Logs {
                cx.notify();
            }
        }
    }

    pub(crate) fn refresh_connections_list(&self, cx: &mut Context<Self>) {
        let core = self.core.clone();
        self.spawn_bg(cx, async move { core.list_connections().await }, |view, conns: Vec<ConnectionRecord>, cx| {
            view.connections = conns;
            let still_exists = view.active_conn_id.as_ref().map(|id| view.connections.iter().any(|c| &c.id == id)).unwrap_or(false);
            if view.active_conn_id.is_some() && !still_exists {
                view.active_conn_id = None;
                view.topic_detail = None;
                view.group_detail = None;
                view.overview = None;
                view.topics.clear();
                view.page = Page::Dashboard;
            }
            cx.notify();
        });
    }

    pub(crate) fn reload_overview(&mut self, cx: &mut Context<Self>) {
        let core = self.core.clone();
        match self.active_conn_id.clone() {
            Some(cid) => {
                self.spawn_bg(cx, async move { core.cluster_overview(&cid).await }, |view, res, cx| {
                    match res {
                        Ok(o) => view.overview = Some(o),
                        Err(e) => view.toast(cx, e, Severity::Danger),
                    }
                    cx.notify();
                });
            }
            None => {
                self.overview = None;
                cx.notify();
            }
        }
    }

    pub(crate) fn load_topics(&mut self, cx: &mut Context<Self>) {
        let Some(cid) = self.active_conn_id.clone() else {
            self.topics.clear();
            cx.notify();
            return;
        };
        let core = self.core.clone();
        let show_internal = self.show_internal_topics;
        let cid_check = cid.clone();
        self.spawn_bg(cx, async move { core.list_topics(&cid, show_internal).await }, move |view, res, cx| {
            if view.active_conn_id.as_deref() != Some(cid_check.as_str()) {
                return;
            }
            match res {
                Ok(topics) => view.topics = topics,
                Err(e) => view.notice = Some((true, e)),
            }
            cx.notify();
        });
    }

    pub(crate) fn open_topic_detail(&mut self, topic: &str, cx: &mut Context<Self>) {
        self.about_open = false;
        self.conn_menu_open = false;
        self.topic_detail_tab = "messages".to_string();
        self.td_part_sel = "all".to_string();
        self.td_messages = Vec::new();
        self.td_loading_msgs = false;
        self.notice = None;
        self.tv_reset_page("td_msgs");
        self.set_input(&self.msg_local_search, "", cx);
        self.msg_local_search_text = String::new();
        for input in [
            &self.td_fetch_offset, &self.td_fetch_end, &self.td_fetch_key,
            &self.td_fetch_val, &self.td_fetch_ts,
        ] {
            self.set_input(input, "", cx);
        }
        self.set_input(&self.td_fetch_limit, "50", cx);
        self.td_from_beginning = false;
        self.td_regex = false;
        self.td_read_committed = false;
        self.td_adv_filter_open = false;
        let t = topic.to_string();
        self.page = Page::TopicDetail(t.clone());
        self.topic_detail = None;
        self.topic_offsets = Vec::new();
        self.topic_configs = Vec::new();
        self.load_topic_meta(&t, cx);
        self.start_message_fetch(cx, &t);
    }

    pub(crate) fn load_topic_meta(&mut self, topic: &str, cx: &mut Context<Self>) {
        let Some(cid) = self.active_conn_id.clone() else {
            return;
        };
        self.td_meta_seq = self.td_meta_seq.wrapping_add(1);
        let meta_seq = self.td_meta_seq;
        let token = self.window_token.clone();
        let core = self.core.clone();
        let t1 = topic.to_string();
        let t_meta_check = topic.to_string();
        let cid_check = cid.clone();
        self.spawn_bg(cx, async move {
            let detail = core.describe_topic(&cid, &t1).await;
            let offsets = core.topic_offsets(&cid, &t1).await;
            let configs = core.topic_configs(&cid, &t1).await;
            (detail, offsets, configs)
        }, move |view, (detail, offsets, configs), cx| {
            if view.td_meta_seq != meta_seq
                || view.window_token != token
                || view.active_conn_id.as_deref() != Some(cid_check.as_str())
                || !matches!(&view.page, Page::TopicDetail(name) if name == &t_meta_check)
            {
                return;
            }
            if let Err(ref e) = detail {
                view.notice = Some((true, e.clone()));
            }
            view.topic_detail = detail.ok();
            view.topic_offsets = offsets.unwrap_or_default();
            view.topic_configs = configs.unwrap_or_default();
            cx.notify();
        });
    }

    pub(crate) fn open_group_detail(&mut self, group_id: &str, cx: &mut Context<Self>) {
        self.about_open = false;
        self.conn_menu_open = false;
        self.group_detail_tab = "offsets".to_string();
        let gid = group_id.to_string();
        self.page = Page::GroupDetail(gid.clone());
        self.group_detail = None;
        let filter = {
            let text = self.gd_topic_filter.read(cx).text().to_string();
            if text.trim().is_empty() { None } else { Some(text) }
        };
        self.load_group_detail_inner(gid, filter, cx);
    }

    pub(crate) fn load_group_detail_inner(&self, gid: String, filter: Option<String>, cx: &mut Context<Self>) {
        let Some(cid) = self.active_conn_id.clone() else { return; };
        let cid_check = cid.clone();
        let token = self.window_token.clone();
        let gid_cb = gid.clone();
        let core = self.core.clone();
        self.spawn_bg(cx, async move { core.describe_group(&cid, &gid, filter).await }, move |view, res, cx| {
            if view.active_conn_id.as_deref() != Some(cid_check.as_str()) || view.window_token != token || !matches!(&view.page, Page::GroupDetail(g) if g == &gid_cb) { return; }
            match res {
                Ok(d) => view.group_detail = Some(d),
                Err(e) => {
                    view.notice = Some((true, e.clone()));
                    view.toast(cx, e, Severity::Danger);
                }
            }
            cx.notify();
        });
    }

    pub(crate) fn load_groups(&mut self, cx: &mut Context<Self>) {
        let Some(cid) = self.active_conn_id.clone() else {
            self.groups.clear();
            cx.notify();
            return;
        };
        let cid_check = cid.clone();
        let core = self.core.clone();
        self.spawn_bg(cx, async move { core.list_groups(&cid).await }, move |view, res, cx| {
            if view.active_conn_id.as_deref() != Some(cid_check.as_str()) { return; }
            match res {
                Ok(g) => view.groups = g,
                Err(e) => {
                    view.notice = Some((true, e.clone()));
                    view.toast(cx, e, Severity::Danger);
                }
            }
            cx.notify();
        });
    }

    pub(crate) fn is_active_read_only(&self) -> bool {
        self.active_conn_id.as_ref().and_then(|id| {
            self.connections.iter().find(|c| &c.id == id).map(|c| c.read_only)
        }).unwrap_or(false)
    }

    pub(crate) fn go_back(&mut self, cx: &mut Context<Self>) {
        self.about_open = false;
        self.conn_menu_open = false;
        self.page = self.return_page.clone().unwrap_or(Page::Dashboard);
        cx.notify();
    }

    pub(crate) fn open_message_detail(&mut self, msg: &ConsumedMessage, cx: &mut Context<Self>) {
        let content = if let Some(ref b64) = msg.value_base64 {
            format!("[二进制消息，Base64 编码如下]\n{b64}\n\n[UTF-8 近似预览]\n{}", msg.value)
        } else {
            crate::ui_helpers::pretty_json(&msg.value)
        };
        self.detail_text.update(cx, |t, cx| {
            t.set_text(content, cx);
            t.select(0..0, cx);
            cx.notify();
        });
        self.detail_scroll.set_offset(gpui::point(px(0.0), px(0.0)));
        self.modal = ModalState::MessageDetail(msg.clone());
        cx.notify();
    }

    fn save_current_tab_snapshot(&mut self, cx: &Context<Self>) {
        if self.active_tab_idx >= self.tabs.len() {
            return;
        }
        let ts_text = self.topic_search.read(cx).text().to_string();
        let gs_text = self.group_search.read(cx).text().to_string();
        let ex_text = self.ex_topic.read(cx).text().to_string();
        let tab = &mut self.tabs[self.active_tab_idx];
        tab.conn_id = self.active_conn_id.clone();
        if is_workspace_page(&self.page) {
            tab.ws_page = self.page.clone();
        }
        tab.overview = self.overview.clone();
        tab.topics = self.topics.clone();
        tab.topic_search_text = ts_text;
        tab.show_internal_topics = self.show_internal_topics;
        tab.topic_detail = self.topic_detail.clone();
        tab.topic_offsets = self.topic_offsets.clone();
        tab.topic_configs = self.topic_configs.clone();
        tab.topic_detail_tab = self.topic_detail_tab.clone();
        tab.td_part_sel = self.td_part_sel.clone();
        tab.td_messages = self.td_messages.clone();
        tab.groups = self.groups.clone();
        tab.group_search_text = gs_text;
        tab.group_detail = self.group_detail.clone();
        tab.group_detail_tab = self.group_detail_tab.clone();
        tab.ex_topic_text = ex_text;
        tab.ex_start_mode = self.ex_start_mode.clone();
        tab.ex_offset_text = self.ex_start_offset.read(cx).text().to_string();
        tab.ex_progress = self.ex_progress.clone();
        tab.ex_running = self.ex_running;
        tab.gd_lag_filter = self.gd_lag_filter.clone();
        tab.msg_local_text = self.msg_local_search.read(cx).text().to_string();
        tab.groups_hide_empty = self.groups_hide_empty;
        tab.ops_tab = self.ops_tab.clone();
        tab.ops_cluster_info = self.ops_cluster_info.clone();
        tab.ops_broker_sel = self.ops_broker_sel.clone();
        tab.ops_broker_configs = self.ops_broker_configs.clone();
        tab.ops_broker_search_text = self.ops_broker_search.read(cx).text().to_string();
        tab.ops_only_nondefault = self.ops_only_nondefault;
        tab.ops_acl_type = self.ops_acl_type.clone();
        tab.ops_acls = self.ops_acls.clone();
        tab.ops_acl_loaded = self.ops_acl_loaded;
        tab.ops_acl_search_text = self.ops_acl_search.read(cx).text().to_string();
        tab.ops_acl_perm = self.ops_acl_perm.clone();
        tab.ops_acc_rt = self.ops_acc_rt.clone();
        tab.ops_acc_name_text = self.ops_acc_name.read(cx).text().to_string();
        tab.ops_acc_principal_text = self.ops_acc_principal.read(cx).text().to_string();
        tab.ops_acc_op = self.ops_acc_op.clone();
    }

    fn restore_active_tab_snapshot(&mut self, cx: &mut Context<Self>) {
        if self.active_tab_idx >= self.tabs.len() {
            return;
        }
        let t = self.tabs[self.active_tab_idx].clone();
        self.active_conn_id = t.conn_id;
        self.page = t.ws_page;
        self.overview = t.overview;
        self.topics = t.topics;
        self.topic_search_text = t.topic_search_text.clone();
        self.show_internal_topics = t.show_internal_topics;
        self.topic_detail = t.topic_detail;
        self.topic_offsets = t.topic_offsets;
        self.topic_configs = t.topic_configs;
        self.topic_detail_tab = t.topic_detail_tab;
        self.td_part_sel = t.td_part_sel;
        self.td_messages = t.td_messages;
        self.groups = t.groups;
        self.td_query_seq = self.td_query_seq.wrapping_add(1);
        self.td_meta_seq = self.td_meta_seq.wrapping_add(1);
        if let Page::TopicDetail(ref tn) = self.page {
            let tn = tn.clone();
            self.td_messages.retain(|m| m.topic == tn);
        }
        self.group_search_text = t.group_search_text.clone();
        self.group_detail = t.group_detail;
        self.group_detail_tab = t.group_detail_tab;
        self.ex_progress = t.ex_progress;
        self.ex_running = t.ex_running;
        self.gd_lag_filter = t.gd_lag_filter.clone();
        self.msg_local_search_text = t.msg_local_text.clone();
        self.groups_hide_empty = t.groups_hide_empty;
        self.ops_tab = t.ops_tab;
        self.ops_cluster_info = t.ops_cluster_info;
        self.ops_broker_sel = t.ops_broker_sel;
        self.ops_broker_configs = t.ops_broker_configs;
        self.ops_broker_loading = false;
        self.ops_broker_search_text = t.ops_broker_search_text.clone();
        self.ops_only_nondefault = t.ops_only_nondefault;
        self.ops_acl_type = t.ops_acl_type;
        self.ops_acls = t.ops_acls;
        self.ops_acl_loaded = t.ops_acl_loaded;
        self.ops_acl_loading = false;
        self.ops_acl_search_text = t.ops_acl_search_text.clone();
        self.ops_acl_perm = t.ops_acl_perm;
        self.ops_acc_rt = t.ops_acc_rt;
        self.ops_acc_name_text = t.ops_acc_name_text.clone();
        self.ops_acc_principal_text = t.ops_acc_principal_text.clone();
        self.ops_acc_op = t.ops_acc_op;
        self.td_loading_msgs = false;
        self.window_token = t.token;
        self.return_page = None;
        self.modal = ModalState::None;
        self.about_open = false;
        self.conn_menu_open = false;

        self.set_input(&self.topic_search, &t.topic_search_text, cx);
        self.set_input(&self.group_search, &t.group_search_text, cx);
        self.set_input(&self.ex_topic, &t.ex_topic_text, cx);
        self.ex_start_mode = t.ex_start_mode.clone();
        self.set_input(&self.ex_start_offset, &t.ex_offset_text, cx);
        self.set_input(&self.msg_local_search, &t.msg_local_text, cx);
        self.set_input(&self.ops_broker_search, &t.ops_broker_search_text, cx);
        self.set_input(&self.ops_acl_search, &t.ops_acl_search_text, cx);
        self.set_input(&self.ops_acc_name, &t.ops_acc_name_text, cx);
        self.set_input(&self.ops_acc_principal, &t.ops_acc_principal_text, cx);
    }

    pub(crate) fn switch_cluster_tab(&mut self, idx: usize, cx: &mut Context<Self>) {
        if idx >= self.tabs.len() || idx == self.active_tab_idx {
            return;
        }
        self.save_current_tab_snapshot(cx);
        self.active_tab_idx = idx;
        self.restore_active_tab_snapshot(cx);
        cx.notify();
    }

    pub(crate) fn open_cluster_tab(&mut self, conn_id: String, cx: &mut Context<Self>) {
        self.save_current_tab_snapshot(cx);
        let seq = WINDOW_SEQ.fetch_add(1, Ordering::Relaxed);
        let token = format!("tab-{}-{}", chrono::Local::now().timestamp_millis(), seq);
        let mut tab = ClusterTab::blank(Some(conn_id.clone()), token);
        tab.ws_page = Page::Topics;
        self.tabs.push(tab);
        self.active_tab_idx = self.tabs.len() - 1;
        self.restore_active_tab_snapshot(cx);

        // Warm up this connection in background; never blocks or affects other tabs
        let core = self.core.clone();
        let cid_warm = conn_id.clone();
        self.spawn_bg(cx, async move { core.prepare_connection(&cid_warm).await }, |_, _, _| {});
        let core_def = self.core.clone();
        self.spawn_bg(cx, async move { core_def.set_default_connection(&conn_id).await }, |_, _, _| {});

        self.load_topics(cx);
        cx.notify();
    }

    pub(crate) fn retarget_current_tab(&mut self, conn_id: &str, cx: &mut Context<Self>) {
        if self.tabs.is_empty() {
            self.open_cluster_tab(conn_id.to_string(), cx);
            return;
        }
        self.save_current_tab_snapshot(cx);
        let token = self.tabs[self.active_tab_idx].token.clone();
        let mut fresh = ClusterTab::blank(Some(conn_id.to_string()), token);
        fresh.ws_page = Page::Topics;
        self.tabs[self.active_tab_idx] = fresh;
        self.restore_active_tab_snapshot(cx);
        self.load_topics(cx);
        let core = self.core.clone();
        let cid = conn_id.to_string();
        self.spawn_bg(cx, async move { core.set_default_connection(&cid).await }, |_, _, _| {});
        cx.notify();
    }

    pub(crate) fn select_or_open_cluster_tab(&mut self, conn_id: &str, cx: &mut Context<Self>) {
        if let Some(pos) = self.tabs.iter().position(|t| t.conn_id.as_deref() == Some(conn_id)) {
            self.switch_cluster_tab(pos, cx);
        } else {
            self.open_cluster_tab(conn_id.to_string(), cx);
        }
    }

    pub(crate) fn close_cluster_tab(&mut self, idx: usize, cx: &mut Context<Self>) {
        if idx >= self.tabs.len() {
            return;
        }
        self.tabs.remove(idx);
        if self.tabs.is_empty() {
            self.active_tab_idx = 0;
            self.active_conn_id = None;
            self.window_token.clear();
            self.page = Page::Dashboard;
            self.overview = None;
            self.topics.clear();
            self.topic_detail = None;
            self.group_detail = None;
            self.td_messages.clear();
            self.ops_cluster_info = None;
            self.ops_broker_configs.clear();
            self.ops_acls.clear();
            self.ops_acl_loaded = false;
            self.modal = ModalState::None;
            cx.notify();
            return;
        }
        if idx < self.active_tab_idx {
            self.active_tab_idx -= 1;
            cx.notify();
        } else if idx == self.active_tab_idx {
            self.active_tab_idx = idx.min(self.tabs.len() - 1);
            self.restore_active_tab_snapshot(cx);
            cx.notify();
        } else {
            cx.notify();
        }
    }

    fn render_titlebar(&self, window: &Window, cx: &mut Context<Self>) -> gpui::AnyElement {
        let colors = cx.theme().colors.clone();
        let root_entity = cx.entity();

        let mut conn_menu_panel = div()
            .id("conn-menu-panel")
            .absolute()
            .top(px(34.0))
            .left_0()
            .w(px(248.0))
            .p_2()
            .flex()
            .flex_col()
            .gap_1()
            .rounded_lg()
            .border_1()
            .border_color(colors.border)
            .bg(colors.overlay)
            .shadow_md()
            .occlude();

        if self.connections.is_empty() {
            conn_menu_panel = conn_menu_panel.child(
                div().px_2().py_1().text_size(px(12.0)).text_color(colors.fg_muted).child(ch("暂无已保存连接", "No saved connections")),
            );
        } else {
            for c in &self.connections {
                let cid = c.id.clone();
                let v_pick = root_entity.clone();
                conn_menu_panel = conn_menu_panel.child(
                    Button::new(format!("conn-pick-{}", c.id), c.name.clone())
                        .variant(ButtonVariant::Ghost)
                        .full_width()
                        .size(ControlSize::Sm)
                        .icon(IconName::Database)
                        .on_click(move |_, _, cx| {
                            v_pick.update(cx, |v, cx| {
                                v.conn_menu_open = false;
                                v.select_or_open_cluster_tab(&cid, cx);
                            });
                        }),
                );
            }
        }

        let v_manage = root_entity.clone();
        conn_menu_panel = conn_menu_panel
            .child(div().h(px(1.0)).w_full().bg(colors.border))
            .child(
                Button::new("conn-menu-manage", ch("连接管理…", "Manage connections..."))
                    .variant(ButtonVariant::Ghost)
                    .full_width()
                    .size(ControlSize::Sm)
                    .icon(IconName::Settings)
                    .on_click(move |_, _, cx| {
                        v_manage.update(cx, |v, cx| {
                            v.conn_menu_open = false;
                            v.about_open = false;
                            v.return_page = None;
                            v.page = Page::Connections;
                            v.refresh_connections_list(cx);
                            cx.notify();
                        });
                    }),
            );

        let v_conn_toggle = root_entity.clone();
        let conn_menu = div()
            .relative()
            .flex_none()
            .child(
                Button::new("titlebar-open-cluster", ch("打开集群", "Open Cluster"))
                    .icon(IconName::FolderOpen)
                    .trailing_icon(IconName::ChevronDown)
                    .size(ControlSize::Sm)
                    .variant(ButtonVariant::Ghost)
                    .on_click(move |_, _, cx| {
                        v_conn_toggle.update(cx, |v, cx| {
                            v.conn_menu_open = !v.conn_menu_open;
                            v.about_open = false;
                            cx.notify();
                        });
                    }),
            )
            .children(if self.conn_menu_open {
                Some(gpui::deferred(conn_menu_panel).with_priority(20))
            } else {
                None
            });

        let logs_label = if self.error_badge_count > 0 {
            format!("{} ({})", ch("运行日志", "Runtime Logs"), self.error_badge_count)
        } else {
            ch("运行日志", "Runtime Logs").to_string()
        };

        let menu_panel = div()
            .id("about-menu-panel")
            .absolute()
            .top(px(34.0))
            .left_0()
            .w(px(224.0))
            .p_2()
            .flex()
            .flex_col()
            .gap_1()
            .rounded_lg()
            .border_1()
            .border_color(colors.border)
            .bg(colors.overlay)
            .shadow_md()
            .occlude()
            .child(
                Button::new("menu-check-update", if self.upd_has_new_version() { ch("有新版本可用", "Update available") } else { ch("检查更新", "Check for Updates") })
                    .variant(if self.upd_has_new_version() { ButtonVariant::Subtle } else { ButtonVariant::Ghost })
                    .full_width()
                    .icon(IconName::Download)
                    .on_click({
                        let v_upd = root_entity.clone();
                        move |_, _, cx| {
                            v_upd.update(cx, |v, cx| v.check_for_update(true, cx));
                        }
                    }),
            )
            .child({
                let item_btn = |id: &str, label: String, icon: IconName, on_act: Box<dyn Fn(&mut Self, &mut Context<Self>) + 'static>| {
                    let v_item = root_entity.clone();
                    Button::new(id.to_string(), label)
                        .variant(ButtonVariant::Ghost)
                        .full_width()
                        .icon(icon)
                        .on_click(move |_, _, cx| {
                            v_item.update(cx, |v, cx| {
                                v.about_open = false;
                                on_act(v, cx);
                                cx.notify();
                            });
                        })
                };
                div()
                    .flex()
                    .flex_col()
                    .gap_1()
                    .child(item_btn("menu-runtime-logs", logs_label, IconName::Bug, Box::new(|v, _cx| {
                        v.return_page = Some(v.page.clone());
                        v.page = Page::Logs;
                        v.logs = v.core.log_service.get_logs();
                        v.error_badge_count = 0;
                    })))
                    .child(item_btn("menu-feedback", tr("意见反馈").to_string(), IconName::MessageSquare, Box::new(|v, _cx| {
                        v.return_page = Some(v.page.clone());
                        v.page = Page::Feedback;
                    })))
                    .child(div().h(px(1.0)).w_full().bg(colors.border))
                    .child(item_btn("menu-licenses", ch("开源许可声明", "Open Source Licenses").to_string(), IconName::FileJson, Box::new(|v, _cx| {
                        v.modal = ModalState::Licenses;
                    })))
                    .child(item_btn("menu-about-product", ch("关于产品", "About Kafka Client").to_string(), IconName::Info, Box::new(|v, _cx| {
                        v.modal = ModalState::AboutProduct;
                    })))
            });

        let is_dark = cx.theme().is_dark();
        let theme_btn = IconButton::new("titlebar-theme", if is_dark { IconName::Sun } else { IconName::Moon })
            .tooltip(if is_dark { tr("浅色") } else { tr("深色") })
            .size(ControlSize::Sm)
            .on_click({
                let v_theme = root_entity.clone();
                move |_, _, cx| {
                    let next_dark = !cx.theme().is_dark();
                    Theme::set_mode(if next_dark { Mode::Dark } else { Mode::Light }, cx);
                    v_theme.update(cx, |v, cx| {
                        v.settings.theme = if next_dark { "dark".into() } else { "light".into() };
                        let core = v.core.clone();
                        let s = v.settings.clone();
                        v.spawn_bg(cx, async move { core.set_settings(s).await }, |_, _, _| {});
                        v.about_open = false;
                    });
                }
            });

        let v_about_toggle = root_entity.clone();
        let about_dropdown = div()
            .relative()
            .flex_none()
            .child(
                Button::new("titlebar-about-btn", ch("关于", "About"))
                    .icon(IconName::Info)
                    .trailing_icon(IconName::ChevronDown)
                    .variant(ButtonVariant::Ghost)
                    .size(ControlSize::Sm)
                    .on_click(move |_, _, cx| {
                        v_about_toggle.update(cx, |v, cx| {
                            v.about_open = !v.about_open;
                            v.conn_menu_open = false;
                            cx.notify();
                        });
                    }),
            )
            .children(if self.about_open {
                Some(gpui::deferred(menu_panel).with_priority(20))
            } else {
                None
            });

        let v_settings = root_entity.clone();
        let settings_btn = Button::new("titlebar-settings-btn", ch("设置", "Settings"))
            .icon(IconName::Settings)
            .size(ControlSize::Sm)
            .variant(if self.page.nav_key() == "settings" { ButtonVariant::Subtle } else { ButtonVariant::Ghost })
            .on_click(move |_, _, cx| {
                v_settings.update(cx, |v, cx| {
                    v.conn_menu_open = false;
                    v.about_open = false;
                    if v.page.nav_key() != "settings" {
                        v.return_page = Some(v.page.clone());
                    }
                    v.page = Page::Settings;
                    cx.notify();
                });
            });

        let min_btn = div()
            .id("win-min-btn")
            .w(px(46.0))
            .h_full()
            .flex()
            .items_center()
            .justify_center()
            .window_control_area(WindowControlArea::Min)
            .hover(|s| s.bg(colors.hover))
            .child(Icon::new(IconName::Minus).size(IconSize::Xs).color(colors.fg));

        let max_btn = div()
            .id("win-max-btn")
            .w(px(46.0))
            .h_full()
            .flex()
            .items_center()
            .justify_center()
            .window_control_area(WindowControlArea::Max)
            .hover(|s| s.bg(colors.hover))
            .child(Icon::new(if window.is_maximized() { IconName::Copy } else { IconName::Square }).size(IconSize::Xs).color(colors.fg));

        let close_btn = div()
            .id("win-close-btn")
            .w(px(46.0))
            .h_full()
            .flex()
            .items_center()
            .justify_center()
            .window_control_area(WindowControlArea::Close)
            .hover(|s| s.bg(colors.danger_subtle))
            .child(Icon::new(IconName::X).size(IconSize::Xs).color(colors.fg));

        div()
            .id("app-titlebar")
            .flex()
            .items_center()
            .w_full()
            .h(px(36.0))
            .flex_none()
            .bg(colors.surface)
            .border_b_1()
            .border_color(colors.border)
            .child(
                div()
                    .id("titlebar-brand")
                    .flex()
                    .items_center()
                    .gap_2()
                    .h_full()
                    .pl_3()
                    .pr_3()
                    .flex_none()
                    .window_control_area(WindowControlArea::Drag)
                    .child(gpui::img(self.app_icon.clone()).w(px(20.0)).h(px(20.0)))
                    .child(
                        div()
                            .text_size(px(13.0))
                            .font_weight(gpui::FontWeight::SEMIBOLD)
                            .text_color(colors.fg)
                            .child("Kafka Client"),
                    ),
            )
            .child(
                div()
                    .flex()
                    .items_center()
                    .gap_1p5()
                    .h_full()
                    .flex_none()
                    .child(conn_menu)
                    .child(settings_btn)
                    .child(about_dropdown)
                    .child(theme_btn),
            )
            .child(
                div()
                    .id("titlebar-drag-space")
                    .flex_1()
                    .h_full()
                    .min_w_0()
                    .window_control_area(WindowControlArea::Drag),
            )
            .child(div().flex().items_center().h_full().flex_none().child(min_btn).child(max_btn).child(close_btn))
            .into_any_element()
    }

    fn render_cluster_bar(&self, cx: &mut Context<Self>) -> gpui::AnyElement {
        let colors = cx.theme().colors.clone();
        let root_entity = cx.entity();

        let mut strip = div()
            .id("cluster-tabs-strip")
            .flex()
            .items_center()
            .gap_1p5()
            .flex_1()
            .min_w_0()
            .overflow_x_scroll();

        for (idx, tab) in self.tabs.iter().enumerate() {
            let base_name = tab.conn_id.as_ref()
                .and_then(|cid| self.connections.iter().find(|c| &c.id == cid).map(|c| c.name.clone()))
                .unwrap_or_else(|| ch("未命名连接", "Unnamed").to_string());

            let same_count = self.tabs.iter().filter(|t| t.conn_id == tab.conn_id).count();
            let label = if same_count > 1 {
                let ordinal = self.tabs[..idx].iter().filter(|t| t.conn_id == tab.conn_id).count() + 1;
                format!("{base_name} #{ordinal}")
            } else {
                base_name
            };

            let is_active = idx == self.active_tab_idx;
            let v_go = root_entity.clone();
            let v_close = root_entity.clone();

            strip = strip.child(
                div()
                    .flex()
                    .items_center()
                    .flex_none()
                    .rounded_md()
                    .border_1()
                    .border_color(if is_active { colors.border } else { gpui::transparent_black() })
                    .bg(if is_active { colors.bg } else { gpui::transparent_black() })
                    .child(
                        Button::new(format!("ctab-go-{idx}"), short_text(&label, 20))
                            .size(ControlSize::Sm)
                            .variant(if is_active { ButtonVariant::Subtle } else { ButtonVariant::Ghost })
                            .on_click(move |_, _, cx| {
                                v_go.update(cx, |v, cx| v.switch_cluster_tab(idx, cx));
                            }),
                    )
                    .child(
                        Button::new(format!("ctab-close-{idx}"), "×")
                            .size(ControlSize::Sm)
                            .variant(ButtonVariant::Ghost)
                            .on_click(move |_, _, cx| {
                                v_close.update(cx, |v, cx| v.close_cluster_tab(idx, cx));
                            }),
                    ),
            );
        }

        let add_tab_btn = div()
            .flex_none()
            .child(
                IconButton::new("ctab-add-btn", IconName::Plus)
                    .tooltip(ch("打开或切换集群页签", "Open or switch cluster tab"))
                    .size(ControlSize::Sm)
                    .on_click(move |_, _, cx| {
                        root_entity.update(cx, |v, cx| {
                            v.conn_menu_open = !v.conn_menu_open;
                            v.about_open = false;
                            cx.notify();
                        });
                    }),
            );

        let mut right_meta = div().flex().items_center().gap_2().flex_none();
        if self.is_active_read_only() {
            right_meta = right_meta.child(Badge::new(ch("只读保护", "Read-Only")).tone(Tone::Warning));
        }
        if let Some(cid) = &self.active_conn_id {
            if let Some(conn) = self.connections.iter().find(|c| &c.id == cid) {
                right_meta = right_meta.child(
                    div()
                        .text_size(px(12.0))
                        .text_color(colors.fg_subtle)
                        .child(short_text(&conn.brokers.join(", "), 42)),
                );
            }
        }

        div()
            .flex()
            .flex_none()
            .w_full()
            .h(px(42.0))
            .items_center()
            .justify_between()
            .gap_3()
            .px_3()
            .bg(colors.surface)
            .border_b_1()
            .border_color(colors.border)
            .child(
                div()
                    .flex()
                    .items_center()
                    .gap_1()
                    .flex_1()
                    .min_w_0()
                    .child(strip)
                    .child(add_tab_btn),
            )
            .child(right_meta)
            .into_any_element()
    }

    fn nav_button(&self, id: &'static str, icon: IconName, label: &str, cx: &mut Context<Self>) -> impl IntoElement {
        let active = self.page.nav_key() == id;
        let view = cx.entity();
        NavItem::new(id, icon, label)
            .active(active)
            .on_click(move |_, cx| {
                view.update(cx, |view, cx| {
                    view.about_open = false;
                    view.conn_menu_open = false;
                    view.return_page = None;
                    match id {
                        "dashboard" => {
                            view.page = Page::Dashboard;
                            view.reload_overview(cx);
                        }
                        "topics" => {
                            view.page = Page::Topics;
                            view.load_topics(cx);
                        }
                        "groups" => {
                            view.page = Page::Groups;
                            view.load_groups(cx);
                        }
                        "export" => {
                            view.page = Page::Export;
                            if view.topics.is_empty() { view.load_topics(cx); }
                        }
                        "ops" => {
                            view.page = Page::Ops;
                            if view.ops_cluster_info.is_none() {
                                view.load_ops_brokers(None, cx);
                            }
                        }
                        _ => {}
                    }
                    cx.notify();
                });
            })
    }

    fn render_sidebar(&self, cx: &mut Context<Self>) -> impl IntoElement {
        let colors = cx.theme().colors.clone();
        div()
            .flex()
            .flex_col()
            .flex_none()
            .w(px(168.0))
            .h_full()
            .p_2()
            .border_r_1()
            .border_color(colors.border)
            .bg(colors.surface)
            .child(
                div()
                    .flex()
                    .flex_col()
                    .gap_1()
                    .child(self.nav_button("dashboard", IconName::Activity, tr("集群概览"), cx))
                    .child(self.nav_button("topics", IconName::Layers, tr("Topic 管理"), cx))
                    .child(self.nav_button("groups", IconName::Users, tr("消费者组"), cx)),
            )
            .child(div().h(px(14.0)))
            .child(
                div()
                    .flex()
                    .flex_col()
                    .gap_1()
                    .child(div().px_2().pb_1().text_size(px(11.0)).text_color(colors.fg_subtle).child(ch("当前集群工具", "Cluster Tools")))
                    .child(self.nav_button("export", IconName::Download, ch("消息导出", "Message Export"), cx))
                    .child(self.nav_button("ops", IconName::Server, ch("集群运维", "Cluster Ops"), cx)),
            )
    }

    fn render_notice_banner(&self, cx: &mut Context<Self>) -> Option<gpui::AnyElement> {
        let (is_err, text) = self.notice.clone()?;
        let colors = cx.theme().colors.clone();
        let view = cx.entity();
        let v_dismiss = view.clone();
        Some(
            div()
                .flex()
                .items_center()
                .justify_between()
                .px_4()
                .py_2()
                .border_b_1()
                .border_color(if is_err { colors.danger } else { colors.success })
                .bg(if is_err { colors.danger_subtle } else { colors.success_subtle })
                .child(div().flex_1().text_size(px(12.0)).child(short_text(&text, 300)))
                .child(
                    Button::new("dismiss-notice", tr("关闭"))
                        .variant(ButtonVariant::Ghost)
                        .on_click(move |_, _, cx| {
                            v_dismiss.update(cx, |v, cx| {
                                v.notice = None;
                                cx.notify();
                            });
                        }),
                )
                .into_any_element(),
        )
    }
}

impl Render for KafkaApp {
    fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let vp = window.viewport_size();
        self.viewport_width = vp.width.into();
        self.viewport_height = vp.height.into();
        let title_now = "Kafka Client".to_string();
        if self.last_set_window_title.as_deref() != Some(title_now.as_str()) {
            window.set_window_title(&title_now);
            self.last_set_window_title = Some(title_now);
        }
        if let Some(modal) = self.pending_modal.take() {
            self.modal = modal;
        }
        let colors = cx.theme().colors.clone();

        let modal = pages::modals::render_modal(self.modal.clone(), self, window, cx);

        let content: gpui::AnyElement = match self.page.clone() {
            Page::Dashboard => pages::dashboard::render(self, cx),
            Page::Connections => pages::connections::render(self, cx),
            Page::Topics => pages::topics::render(self, cx),
            Page::TopicDetail(ref name) => pages::topic_detail::render(name, self, cx),
            Page::Groups => pages::groups::render(self, cx),
            Page::GroupDetail(ref gid) => pages::groups::render_detail(gid, self, cx),
            Page::Export => pages::export::render(self, cx),
            Page::Ops => pages::ops::render(self, cx),
            Page::Settings => pages::settings::render(self, cx),
            Page::Feedback => pages::feedback::render(self, cx),
            Page::Logs => pages::logs::render(self, cx),
        };

        let body = FocusScope::new(&self.root_focus).root().size_full().bg(colors.bg).child(
            div()
                .flex()
                .flex_col()
                .size_full()
                .bg(colors.bg)
                .text_color(colors.fg)
                .child(self.render_titlebar(window, cx))
                .child(self.render_cluster_bar(cx))
                .child(
                    div()
                        .flex()
                        .flex_1()
                        .min_h_0()
                        .w_full()
                        .child(self.render_sidebar(cx))
                        .child(
                            div()
                                .flex()
                                .flex_col()
                                .flex_1()
                                .min_w_0()
                                .min_h_0()
                                .h_full()
                                .children(self.render_notice_banner(cx))
                                .child(content),
                        ),
                )
                .children(modal)
                .child(ToastViewport::new("app-toasts", &self.toaster)),
        );

        body
    }
}
