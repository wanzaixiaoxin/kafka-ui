use crate::i18n::{ch, tr};
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use ely_core::buttons::{Button, ButtonVariant};
use ely_core::data_display::{Badge, Tone};
use ely_core::feedback::{Toast, ToastViewport, Toaster};
use ely_core::forms::{InputEvent, TextInput, json_highlights};
use ely_core::navigation::NavItem;
use ely_core::primitives::{FocusScope, IconName, Severity};
use ely_core::theme::{ActiveTheme, Mode, Theme};
use ely_core::forms::Choice;
use ely_core::forms::Select;
use gpui::{
    AppContext as _, Context, Entity, FocusHandle, FontWeight, InteractiveElement, IntoElement, ParentElement,
    Render, SharedString, Styled, Subscription, Window, div, px,
};
use kafka_core::kafka::cluster_service::ClusterOverview;
use kafka_core::kafka::consumer_service::ConsumedMessage;
use kafka_core::kafka::group_service::{ConsumerGroupDetail, ConsumerGroupInfo};
use kafka_core::kafka::import_export_service::ImportExportProgress;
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
    Producer,
    Consumer,
    Groups,
    GroupDetail(String),
    ImportExport,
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
            Self::Producer => "producer",
            Self::Consumer => "consumer",
            Self::Groups | Self::GroupDetail(_) => "groups",
            Self::ImportExport => "import_export",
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
    ConfirmDeleteTopic(String),
    ConfirmDeleteConnection(String),
    ConfirmDeleteGroup(String),
    ConfirmDeleteRecords { topic: String, partition: Option<i32>, offset: Option<i64>, label: String },
    ConfirmResetGroup { group_id: String, summary: String, mode: String, topic: Option<String>, offset: Option<i64>, ts_ms: Option<i64> },
    MessageDetail(ConsumedMessage),
    Licenses,
    AboutProduct,
}

pub struct KafkaApp {
    pub(crate) _rt: Arc<Runtime>,
    pub(crate) rt: tokio::runtime::Handle,
    pub(crate) core: Arc<KafkaCore>,
    pub(crate) root_focus: FocusHandle,
    pub(crate) toaster: Entity<Toaster>,
    pub(crate) page: Page,
    pub(crate) modal: ModalState,
    pub(crate) about_open: bool,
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
    pub(crate) td_new_partitions: Entity<TextInput>,
    pub(crate) td_cfg_key: Entity<TextInput>,
    pub(crate) td_cfg_val: Entity<TextInput>,
    pub(crate) td_cfg_search: Entity<TextInput>,
    pub(crate) td_cfg_search_text: String,
    pub(crate) td_del_partition: Entity<TextInput>,
    pub(crate) td_del_offset: Entity<TextInput>,
    pub(crate) td_fetch_partition: Entity<TextInput>,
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

    pub(crate) prod_topic: Entity<TextInput>,
    pub(crate) prod_key: Entity<TextInput>,
    pub(crate) prod_partition: Entity<TextInput>,
    pub(crate) prod_headers: Entity<TextInput>,
    pub(crate) prod_value: Entity<TextInput>,
    pub(crate) prod_compression: String,
    pub(crate) prod_batch: bool,
    pub(crate) prod_b64: bool,
    pub(crate) prod_sending: bool,
    pub(crate) prod_results: Vec<String>,

    pub(crate) cons_topic: Entity<TextInput>,
    pub(crate) cons_partition: Entity<TextInput>,
    pub(crate) cons_group: Entity<TextInput>,
    pub(crate) cons_offset: Entity<TextInput>,
    pub(crate) cons_start_mode: String,
    pub(crate) cons_read_committed: bool,
    pub(crate) cons_consumer_id: Option<String>,
    pub(crate) cons_messages: Vec<ConsumedMessage>,
    pub(crate) cons_total: u64,
    pub(crate) pending_live: Vec<ConsumedMessage>,

    pub(crate) group_detail: Option<ConsumerGroupDetail>,
    pub(crate) gd_topic_filter: Entity<TextInput>,
    pub(crate) gd_reset_topic: Entity<TextInput>,
    pub(crate) gd_reset_mode: String,
    pub(crate) gd_reset_offset: Entity<TextInput>,
    pub(crate) gd_reset_ts: Entity<TextInput>,

    pub(crate) ex_topic: Entity<TextInput>,
    pub(crate) ex_partition: Entity<TextInput>,
    pub(crate) ex_start: Entity<TextInput>,
    pub(crate) ex_end: Entity<TextInput>,
    pub(crate) ex_max: Entity<TextInput>,
    pub(crate) ex_path: Entity<TextInput>,
    pub(crate) ex_format: String,
    pub(crate) ex_progress: Option<ImportExportProgress>,
    pub(crate) ex_running: bool,
    pub(crate) im_topic: Entity<TextInput>,
    pub(crate) im_path: Entity<TextInput>,
    pub(crate) im_key_field: Entity<TextInput>,
    pub(crate) im_format: String,
    pub(crate) im_progress: Option<ImportExportProgress>,
    pub(crate) im_running: bool,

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

    pub(crate) set_max_msgs: Entity<TextInput>,
    pub(crate) set_refresh: Entity<TextInput>,
    pub(crate) detail_text: Entity<TextInput>,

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
    pub fn new(rt: Arc<Runtime>, core: Arc<KafkaCore>, window: &mut Window, cx: &mut Context<Self>) -> Self {
        let settings = core.store.blocking_read().get_settings();
        let connections: Vec<ConnectionRecord> = core.store.blocking_read().list().into_iter().cloned().collect();
        let active_conn_id = core.store.blocking_read().get_active().map(|s| s.to_string());
        let logs = core.log_service.get_logs();
        let max_msgs_text = settings.max_messages.to_string();
        let refresh_text = settings.auto_refresh_interval.to_string();

        let topic_search = make_input(window, cx, tr("搜索 Topic 名称…"), None);
        let group_search = make_input(window, cx, "搜索 Group ID…", None);
        let mut subscriptions = Vec::new();
        subscriptions.push(cx.subscribe(&topic_search, |this, input, _evt: &InputEvent, cx| {
            this.topic_search_text = input.read(cx).text().to_string();
            cx.notify();
        }));
        subscriptions.push(cx.subscribe(&group_search, |this, input, _evt: &InputEvent, cx| {
            this.group_search_text = input.read(cx).text().to_string();
            cx.notify();
        }));
        let td_cfg_search = make_input(window, cx, "按配置名过滤…", None);
        subscriptions.push(cx.subscribe(&td_cfg_search, |this, input, _evt: &InputEvent, cx| {
            this.td_cfg_search_text = input.read(cx).text().to_string();
            cx.notify();
        }));

        let log_keyword = make_input(window, cx, tr("搜索日志内容…"), None);
        subscriptions.push(cx.subscribe(&log_keyword, |this, input, _evt: &InputEvent, cx| {
            this.log_keyword_text = input.read(cx).text().to_string();
            cx.notify();
        }));

        let root_focus = cx.focus_handle();
        crate::i18n::set_language(&settings.language);

        let app = Self {
            _rt: rt.clone(),
            rt: rt.handle().clone(),
            core: core.clone(),
            root_focus: root_focus.clone(),
            toaster: cx.new(|_| Toaster::default()),
            page: Page::Connections,
            modal: ModalState::None,
            about_open: false,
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
            td_new_partitions: make_input(window, cx, "新的分区总数", None),
            td_cfg_key: make_input(window, cx, "配置名，如 retention.ms", None),
            td_cfg_val: make_input(window, cx, tr("配置值，如 604800000"), None),
            td_cfg_search,
            td_cfg_search_text: String::new(),
            td_del_partition: make_input(window, cx, "分区号（留空=全部）", None),
            td_del_offset: make_input(window, cx, "删除小于此 Offset 的消息（留空=清空全部）", None),
            td_fetch_partition: make_input(window, cx, "分区（留空=全部）", None),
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

            prod_topic: make_input(window, cx, tr("目标 Topic"), None),
            prod_key: make_input(window, cx, "可选消息 Key", None),
            prod_partition: make_input(window, cx, "可选分区号（不填自动分区）", None),
            prod_headers: make_input(window, cx, "可选消息头，每行 key=value", Some((2, 5))),
            prod_value: cx.new(|cx| TextInput::new(window, cx).multi_line(8, 20).placeholder("消息内容（支持 JSON 语法高亮）").highlighter(json_highlights)),
            prod_compression: "default".to_string(),
            prod_batch: false,
            prod_b64: false,
            prod_sending: false,
            prod_results: Vec::new(),

            cons_topic: make_input(window, cx, "要消费的 Topic", None),
            cons_partition: make_input(window, cx, "可选分区号（默认全部分区）", None),
            cons_group: make_input(window, cx, "可选 group.id（仅记录标识，不自动提交）", None),
            cons_offset: make_input(window, cx, "起始 Offset 数值", None),
            cons_start_mode: "latest".to_string(),
            cons_read_committed: false,
            cons_consumer_id: None,
            cons_messages: Vec::new(),
            cons_total: 0,
            pending_live: Vec::new(),

            group_detail: None,
            gd_topic_filter: make_input(window, cx, "Topic 过滤关键词（缩小 Lag 查询范围，可选）", None),
            gd_reset_topic: make_input(window, cx, "限定重置的 Topic（强烈建议指定，留空按已提交分区）", None),
            gd_reset_mode: "earliest".to_string(),
            gd_reset_offset: make_input(window, cx, "目标 Offset 数值", None),
            gd_reset_ts: make_input(window, cx, "时间戳 ms 或 2026-01-01 12:00:00", None),

            ex_topic: make_input(window, cx, tr("导出 Topic"), None),
            ex_partition: make_input(window, cx, "可选分区号", None),
            ex_start: make_input(window, cx, "起始 Offset（默认从最早开始）", None),
            ex_end: make_input(window, cx, "结束 Offset（不含）", None),
            ex_max: {
                let e = make_input(window, cx, "最大导出条数", None);
                e.update(cx, |t, cx| t.set_text("5000", cx));
                e
            },
            ex_path: make_input(window, cx, "保存路径，如 C:\\export.jsonl", None),
            ex_format: "jsonl".to_string(),
            ex_progress: None,
            ex_running: false,
            im_topic: make_input(window, cx, "导入目标 Topic", None),
            im_path: make_input(window, cx, "JSONL / CSV 文件路径", None),
            im_key_field: make_input(window, cx, "可选：CSV 哪一列作为 Key", None),
            im_format: "jsonl".to_string(),
            im_progress: None,
            im_running: false,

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

            set_max_msgs: {
                let e = make_input(window, cx, "最大保留消息数", None);
                e.update(cx, |t, cx| t.set_text(max_msgs_text, cx));
                e
            },
            set_refresh: {
                let e = make_input(window, cx, "自动刷新秒数（0 表示关闭）", None);
                e.update(cx, |t, cx| t.set_text(refresh_text, cx));
                e
            },
            detail_text: cx.new(|cx| TextInput::new(window, cx).multi_line(12, 28).placeholder("消息内容").highlighter(json_highlights)),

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
        app.reload_connections_and_topics(cx);

        // Optional initial view override (e.g. for launch shortcuts / automated checks)
        let mut app = app;
        if let Ok(view) = std::env::var("KAFKA_CLIENT_INITIAL_PAGE") {
            app.page = match view.as_str() {
                "dashboard" => Page::Dashboard,
                "topics" => Page::Topics,
                "producer" => Page::Producer,
                "consumer" => Page::Consumer,
                "groups" => Page::Groups,
                "import_export" => Page::ImportExport,
                "settings" => Page::Settings,
                "logs" => Page::Logs,
                "feedback" => Page::Feedback,
                _ => app.page.clone(),
            };
        }
        if let Ok(m) = std::env::var("KAFKA_CLIENT_INITIAL_MODAL") {
            app.modal = match m.as_str() {
                "about" => ModalState::AboutProduct,
                "licenses" => ModalState::Licenses,
                "connection_form" => ModalState::ConnectionForm,
                "create_topic" => ModalState::CreateTopic,
                _ => app.modal.clone(),
            };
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

    pub(crate) fn set_input(&self, entity: &Entity<TextInput>, text: &str, cx: &mut Context<Self>) {
        entity.update(cx, |t, cx| t.set_text(text.to_string(), cx));
    }

    fn on_core_event(&mut self, event: CoreEvent, cx: &mut Context<Self>) {
        match event {
            CoreEvent::ConnectionChanged(_) => {
                self.pending_live.clear();
                self.pending_live.shrink_to_fit();
                self.reload_connections_and_topics(cx);
            }
            CoreEvent::LiveMessage { consumer_id, message } => {
                if self.cons_consumer_id.as_deref() == Some(consumer_id.as_str()) {
                    self.pending_live.push(message);
                    if self.pending_live.len() > 50000 {
                        let drain = self.pending_live.len() - 20000;
                        self.pending_live.drain(..drain);
                    }
                }
            }
            CoreEvent::LiveError { consumer_id, error } => {
                if self.cons_consumer_id.as_deref() == Some(consumer_id.as_str()) {
                    self.notice = Some((true, format!("消费错误: {error}")));
                }
            }
            CoreEvent::ImportProgress(p) => {
                let done = p.status != "running";
                if done && self.im_running {
                    match p.status.as_str() {
                        "completed" => self.toast(cx, format!("导入完成：成功 {} 条，失败 {} 条", p.success_count.unwrap_or(0), p.error_count.unwrap_or(0)), Severity::Success),
                        "cancelled" => self.toast(cx, "导入已取消", Severity::Warning),
                        _ => self.toast(cx, p.error.clone().unwrap_or_else(|| "导入失败".into()), Severity::Danger),
                    }
                }
                self.im_running = p.status == "running";
                self.im_progress = Some(p);
                cx.notify();
            }
            CoreEvent::ExportProgress(p) => {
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
        if !self.pending_live.is_empty() {
            let max_msgs = self.settings.max_messages.max(1) as usize;
            let mut batch = std::mem::take(&mut self.pending_live);
            self.cons_total += batch.len() as u64;
            batch.reverse();
            batch.extend(std::mem::take(&mut self.cons_messages));
            batch.truncate(max_msgs);
            self.cons_messages = batch;
            cx.notify();
        }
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

    pub(crate) fn reload_connections_and_topics(&self, cx: &mut Context<Self>) {
        let core = self.core.clone();
        self.spawn_bg(cx, async move {
            let conns = core.list_connections().await;
            let active = core.active_connection().await;
            (conns, active)
        }, |view, (conns, active), cx| {
            view.connections = conns;
            view.active_conn_id = active.map(|c| c.id);
            cx.notify();
        });
    }

    pub(crate) fn load_topics(&self, cx: &mut Context<Self>) {
        let core = self.core.clone();
        let show_internal = self.show_internal_topics;
        self.spawn_bg(cx, async move { core.list_topics(show_internal).await }, |view, res, cx| {
            match res {
                Ok(topics) => view.topics = topics,
                Err(e) => view.notice = Some((true, e)),
            }
            cx.notify();
        });
    }

    pub(crate) fn open_topic_detail(&mut self, topic: &str, cx: &mut Context<Self>) {
        let t = topic.to_string();
        self.page = Page::TopicDetail(t.clone());
        self.topic_detail = None;
        self.topic_offsets = Vec::new();
        self.topic_configs = Vec::new();
        let core = self.core.clone();
        let t1 = t.clone();
        self.spawn_bg(cx, async move {
            let detail = core.describe_topic(&t1).await;
            let offsets = core.topic_offsets(&t1).await;
            let configs = core.topic_configs(&t1).await;
            (detail, offsets, configs)
        }, move |view, (detail, offsets, configs), cx| {
            if let Err(ref e) = detail {
                view.notice = Some((true, e.clone()));
            }
            view.topic_detail = detail.ok();
            view.topic_offsets = offsets.unwrap_or_default();
            view.topic_configs = configs.unwrap_or_default();
            cx.notify();
        });
    }

    pub(crate) fn reload_topic_configs(&self, topic: &str, cx: &mut Context<Self>) {
        let core = self.core.clone();
        let t = topic.to_string();
        self.spawn_bg(cx, async move { core.topic_configs(&t).await }, |view, res, cx| {
            match res {
                Ok(c) => view.topic_configs = c,
                Err(e) => view.toast(cx, e, Severity::Danger),
            }
            cx.notify();
        });
    }

    pub(crate) fn open_group_detail(&mut self, group_id: &str, cx: &mut Context<Self>) {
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
        let core = self.core.clone();
        self.spawn_bg(cx, async move { core.describe_group(&gid, filter).await }, |view, res, cx| {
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

    pub(crate) fn load_groups(&self, cx: &mut Context<Self>) {
        let core = self.core.clone();
        self.spawn_bg(cx, async move { core.list_groups().await }, |view, res, cx| {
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

    pub(crate) fn go_produce(&mut self, topic: &str, cx: &mut Context<Self>) {
        self.set_input(&self.prod_topic, topic, cx);
        self.page = Page::Producer;
        cx.notify();
    }

    pub(crate) fn go_consume(&mut self, topic: &str, cx: &mut Context<Self>) {
        self.set_input(&self.cons_topic, topic, cx);
        self.page = Page::Consumer;
        cx.notify();
    }

    pub(crate) fn open_message_detail(&mut self, msg: &ConsumedMessage, cx: &mut Context<Self>) {
        let content = if let Some(ref b64) = msg.value_base64 {
            format!("[二进制消息，Base64 编码如下]\n{b64}\n\n[UTF-8 近似预览]\n{}", msg.value)
        } else {
            crate::ui_helpers::pretty_json(&msg.value)
        };
        self.set_input(&self.detail_text, &content, cx);
        self.modal = ModalState::MessageDetail(msg.clone());
        cx.notify();
    }

    fn nav_button(&self, id: &'static str, icon: IconName, label: &str, cx: &mut Context<Self>) -> impl IntoElement {
        let active = self.page.nav_key() == id;
        let view = cx.entity();
        NavItem::new(id, icon, label)
            .active(active)
            .on_click(move |_, cx| {
                view.update(cx, |view, cx| {
                    view.about_open = false;
                    match id {
                        "dashboard" => {
                            view.page = Page::Dashboard;
                            if view.overview.is_none() {
                                let core = view.core.clone();
                                view.spawn_bg(cx, async move { core.cluster_overview().await }, |v, res, _cx| {
                                    match res {
                                        Ok(o) => v.overview = Some(o),
                                        Err(e) => v.notice = Some((true, e)),
                                    }
                                });
                            }
                        }
                        "connections" => {
                            view.page = Page::Connections;
                            view.reload_connections_and_topics(cx);
                        }
                        "topics" => {
                            view.page = Page::Topics;
                            view.load_topics(cx);
                        }
                        "producer" => {
                            view.page = Page::Producer;
                            if view.topics.is_empty() { view.load_topics(cx); }
                        }
                        "consumer" => {
                            view.page = Page::Consumer;
                            if view.topics.is_empty() { view.load_topics(cx); }
                        }
                        "groups" => {
                            view.page = Page::Groups;
                            view.load_groups(cx);
                        }
                        "import_export" => {
                            view.page = Page::ImportExport;
                            if view.topics.is_empty() { view.load_topics(cx); }
                        }
                        "settings" => {
                            view.page = Page::Settings;
                        }
                        "feedback" => {
                            view.page = Page::Feedback;
                        }
                        _ => {}
                    }
                    cx.notify();
                });
            })
    }

    fn render_header(&self, _window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let colors = cx.theme().colors.clone();
        let active_name = self.active_conn_id.as_ref().and_then(|id| {
            self.connections.iter().find(|c| &c.id == id).map(|c| c.name.clone())
        });
        let root_entity = cx.entity();

        let switcher = if self.connections.is_empty() {
            let v_go = root_entity.clone();
            Button::new("hdr-go-conn", tr("连接管理"))
                .on_click(move |_, _, cx| {
                    v_go.update(cx, |v, cx| {
                        v.page = Page::Connections;
                        cx.notify();
                    });
                })
                .into_any_element()
        } else {
            let choices: Vec<Choice> = self.connections.iter().map(|c| Choice::new(c.id.clone(), c.name.clone())).collect();
            let v_switch = root_entity.clone();
            let mut sel = Select::new("header-conn-select", choices)
                .placeholder(ch("选择连接", "Select connection"))
                .on_change(move |val: &SharedString, _window, cx| {
                    let id = val.to_string();
                    v_switch.update(cx, |v, cx| {
                        let core = v.core.clone();
                        v.spawn_bg(cx, async move { core.use_connection(&id).await }, |v, res, cx| {
                            match res {
                                Ok(()) => {
                                    v.notice = None;
                                    v.topics.clear();
                                    v.overview = None;
                                    v.reload_connections_and_topics(cx);
                                }
                                Err(e) => {
                                    v.notice = Some((true, e.clone()));
                                    v.toast(cx, e, Severity::Danger);
                                }
                            }
                            cx.notify();
                        });
                    });
                });
            if let Some(ref id) = self.active_conn_id {
                sel = sel.selected(id.clone());
            }
            sel.into_any_element()
        };

        // Controlled lightweight About dropdown panel
        let v_about_toggle = root_entity.clone();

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

        let logs_label = if self.error_badge_count > 0 {
            format!("{} ({})", ch("运行日志", "Runtime Logs"), self.error_badge_count)
        } else {
            ch("运行日志", "Runtime Logs").to_string()
        };

        let menu_panel = div()
            .id("about-menu-panel")
            .absolute()
            .top(px(46.0))
            .right_0()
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
            .child(item_btn("menu-about-product", ch("关于产品", "About Kafka Client").to_string(), IconName::Info, Box::new(|v, _cx| {
                v.modal = ModalState::AboutProduct;
            })))
            .child(item_btn("menu-preferences", ch("偏好设置", "Preferences").to_string(), IconName::Settings, Box::new(|v, _cx| {
                v.page = Page::Settings;
            })))
            .child(item_btn("menu-runtime-logs", logs_label, IconName::Bug, Box::new(|v, _cx| {
                v.page = Page::Logs;
                v.logs = v.core.log_service.get_logs();
                v.error_badge_count = 0;
            })))
            .child(item_btn("menu-feedback", tr("意见反馈").to_string(), IconName::MessageSquare, Box::new(|v, _cx| {
                v.page = Page::Feedback;
            })))
            .child(div().h(px(1.0)).w_full().bg(colors.border))
            .child(item_btn("menu-licenses", ch("开源许可声明", "Open Source Licenses").to_string(), IconName::FileJson, Box::new(|v, _cx| {
                v.modal = ModalState::Licenses;
            })));

        let about_dropdown = div()
            .relative()
            .flex_none()
            .child(
                Button::new("hdr-about-btn", ch("关于", "About"))
                    .icon(IconName::Info)
                    .trailing_icon(IconName::ChevronDown)
                    .variant(ButtonVariant::Secondary)
                    .on_click(move |_, _, cx| {
                        v_about_toggle.update(cx, |v, cx| {
                            v.about_open = !v.about_open;
                            cx.notify();
                        });
                    }),
            )
            .children(if self.about_open {
                Some(gpui::deferred(menu_panel).with_priority(20))
            } else {
                None
            });

        let is_dark = cx.theme().is_dark();

        div()
            .flex()
            .flex_none()
            .w_full()
            .min_h(px(56.0))
            .items_center()
            .justify_between()
            .px_4()
            .border_b_1()
            .border_color(colors.border)
            .bg(colors.surface)
            .child(
                div()
                    .flex()
                    .items_center()
                    .gap_3()
                    .child(
                        div()
                            .text_size(px(17.0))
                            .font_weight(FontWeight::BOLD)
                            .text_color(colors.fg)
                            .child("Kafka Client"),
                    )
                    .child(match active_name {
                        Some(name) => Badge::new(format!("{}: {}", ch("已连接", "Connected"), short_text(&name, 24))).tone(Tone::Success).dot().into_any_element(),
                        None => Badge::new(tr("未激活连接")).tone(Tone::Neutral).dot().into_any_element(),
                    }),
            )
            .child(
                div()
                    .flex()
                    .items_center()
                    .gap_2()
                    .child(div().w(px(210.0)).child(switcher))
                    .child(
                        Button::new("hdr-theme", if is_dark { tr("浅色") } else { tr("深色") })
                            .icon(if is_dark { IconName::Sun } else { IconName::Moon })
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
                            }),
                    )
                    .child(about_dropdown),
            )
    }

    fn render_sidebar(&self, cx: &mut Context<Self>) -> impl IntoElement {
        let colors = cx.theme().colors.clone();
        div()
            .flex()
            .flex_col()
            .flex_none()
            .w(px(188.0))
            .h_full()
            .gap_1()
            .p_2()
            .border_r_1()
            .border_color(colors.border)
            .bg(colors.surface)
            .child(self.nav_button("dashboard", IconName::Activity, tr("集群概览"), cx))
            .child(self.nav_button("connections", IconName::Database, tr("连接管理"), cx))
            .child(self.nav_button("topics", IconName::Layers, tr("Topic 管理"), cx))
            .child(self.nav_button("producer", IconName::Send, tr("消息生产"), cx))
            .child(self.nav_button("consumer", IconName::Play, tr("实时消费"), cx))
            .child(self.nav_button("groups", IconName::Users, tr("消费者组"), cx))
            .child(self.nav_button("import_export", IconName::Download, tr("导入导出"), cx))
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
            Page::Producer => pages::producer::render(self, cx),
            Page::Consumer => pages::consumer::render(self, cx),
            Page::Groups => pages::groups::render(self, cx),
            Page::GroupDetail(ref gid) => pages::groups::render_detail(gid, self, cx),
            Page::ImportExport => pages::import_export::render(self, cx),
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
                .child(self.render_header(window, cx))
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
