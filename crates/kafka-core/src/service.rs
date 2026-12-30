use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use rdkafka::admin::AdminClient;
use rdkafka::client::DefaultClientContext;
use tokio::sync::{broadcast, RwLock};

use crate::kafka::cluster_service::{self, ClusterOverview};
use crate::kafka::connection_manager::{ConnectionManager, ConnectionTestResult};
use crate::kafka::consumer_service::{self, ConsumedMessage, FetchMessagesOptions};
use crate::kafka::export_service::{self, ExportOptions, ExportProgress};
use crate::kafka::group_service::{self, ConsumerGroupDetail, ConsumerGroupInfo};
use crate::kafka::ops_service::{self, AclEntryInfo, ClusterAdminInfo};
use crate::kafka::topic_service::{self, ConfigEntryInfo, PartitionOffset, TopicDetail, TopicInfo};
use crate::logging::log_service::LogService;
use crate::store::connection_store::{ConnectionRecord, ConnectionStore};
use crate::store::AppSettings;
use crate::CoreEvent;

pub struct KafkaCore {
    pub store: RwLock<ConnectionStore>,
    pub log_service: LogService,
    pub conn_mgr: Arc<RwLock<ConnectionManager>>,
    pub cancel_flags: Arc<RwLock<HashMap<String, Arc<AtomicBool>>>>,
    pub events_tx: broadcast::Sender<CoreEvent>,
    pub data_dir: PathBuf,
}

impl KafkaCore {
    pub fn new(data_dir: PathBuf, log_service: LogService, events_tx: broadcast::Sender<CoreEvent>) -> Self {
        let mut store = ConnectionStore::new();
        store.init(data_dir.clone());
        Self {
            store: RwLock::new(store),
            log_service,
            conn_mgr: Arc::new(RwLock::new(ConnectionManager::new())),
            cancel_flags: Arc::new(RwLock::new(HashMap::new())),
            events_tx,
            data_dir,
        }
    }

    pub fn default_connection_id(&self) -> Option<String> {
        self.store.blocking_read().get_active().map(|s| s.to_string())
    }

    async fn conn_by_id(&self, conn_id: &str) -> Result<ConnectionRecord, String> {
        let store = self.store.read().await;
        store
            .list()
            .into_iter()
            .find(|c| c.id == conn_id)
            .cloned()
            .ok_or_else(|| "指定的连接不存在（可能已在其他窗口删除），请重新选择连接".to_string())
    }

    async fn ensure_writable(&self, conn_id: &str) -> Result<ConnectionRecord, String> {
        let conn = self.conn_by_id(conn_id).await?;
        if conn.read_only {
            tracing::warn!(conn = %conn.name, "Blocked write operation because connection is in read-only mode");
            return Err(format!("连接「{}」已开启只读保护，已禁止新建 Topic。", conn.name));
        }
        Ok(conn)
    }

    async fn admin_for(&self, conn_id: &str) -> Result<(ConnectionRecord, Arc<AdminClient<DefaultClientContext>>), String> {
        let conn = self.conn_by_id(conn_id).await?;
        let admin = {
            let mut mgr = self.conn_mgr.write().await;
            mgr.get_admin(&conn.id, &conn)?
        };
        Ok((conn, admin))
    }

    pub async fn shutdown(&self) {
        self.conn_mgr.write().await.close_all();
    }

    // ---- 连接（列表全局共享；激活状态由各窗口独立持有） ----

    pub async fn list_connections(&self) -> Vec<ConnectionRecord> {
        self.store.read().await.list().into_iter().cloned().collect()
    }

    pub async fn save_connection(&self, conn: ConnectionRecord) -> Result<ConnectionRecord, String> {
        {
            let mut mgr = self.conn_mgr.write().await;
            if !conn.id.is_empty() {
                mgr.disconnect(&conn.id);
            }
        }
        tracing::info!(name = %conn.name, brokers = conn.brokers.len(), "Saving connection profile");
        let saved = self.store.write().await.save_connection(conn);
        let _ = self.events_tx.send(CoreEvent::ConnectionChanged(saved.id.clone()));
        Ok(saved)
    }

    pub async fn remove_connection(&self, id: &str) -> Result<(), String> {
        self.conn_mgr.write().await.disconnect(id);
        self.store.write().await.remove(id);
        let _ = self.events_tx.send(CoreEvent::ConnectionChanged(id.to_string()));
        Ok(())
    }

    pub async fn test_connection(&self, conn: ConnectionRecord) -> Result<ConnectionTestResult, String> {
        tracing::info!(brokers = ?conn.brokers, ssl = conn.ssl, "Testing Kafka connection");
        tokio::task::spawn_blocking(move || ConnectionManager::test_connection_sync(&conn))
            .await
            .map_err(|e| format!("Join error: {e}"))?
    }

    /// 预热指定连接但不改变任何窗口的激活状态（仅用于当前窗口内部切换或预热校验）
    pub async fn prepare_connection(&self, id: &str) -> Result<ConnectionRecord, String> {
        let conn = self.conn_by_id(id).await?;
        {
            let conn_mgr = Arc::clone(&self.conn_mgr);
            let conn_clone = conn.clone();
            tokio::task::spawn_blocking(move || {
                let mut mgr = conn_mgr.blocking_write();
                mgr.warmup(&conn_clone.id, &conn_clone)
            })
            .await
            .map_err(|e| format!("Join error: {e}"))??;
        }
        Ok(conn)
    }

    /// 仅持久化「下次新开窗口的默认连接」，不影响任何已打开窗口
    pub async fn set_default_connection(&self, id: &str) {
        self.store.write().await.set_active(id);
    }

    // ---- 集群 / Topic（按 conn_id 隔离） ----

    pub async fn cluster_overview(&self, conn_id: &str) -> Result<ClusterOverview, String> {
        let (_, admin) = self.admin_for(conn_id).await?;
        tokio::task::spawn_blocking(move || cluster_service::overview(&admin))
            .await
            .map_err(|e| format!("Join error: {e}"))?
    }

    pub async fn list_topics(&self, conn_id: &str, show_internal: bool) -> Result<Vec<TopicInfo>, String> {
        let (_, admin) = self.admin_for(conn_id).await?;
        tokio::task::spawn_blocking(move || topic_service::list_topics(&admin, show_internal))
            .await
            .map_err(|e| format!("Join error: {e}"))?
    }

    pub async fn describe_topic(&self, conn_id: &str, topic: &str) -> Result<TopicDetail, String> {
        let (_, admin) = self.admin_for(conn_id).await?;
        let topic = topic.to_string();
        tokio::task::spawn_blocking(move || topic_service::describe_topic(&admin, &topic))
            .await
            .map_err(|e| format!("Join error: {e}"))?
    }

    pub async fn topic_offsets(&self, conn_id: &str, topic: &str) -> Result<Vec<PartitionOffset>, String> {
        let (_, admin) = self.admin_for(conn_id).await?;
        let topic = topic.to_string();
        tokio::task::spawn_blocking(move || topic_service::get_topic_offsets(&admin, &topic))
            .await
            .map_err(|e| format!("Join error: {e}"))?
    }

    pub async fn topic_configs(&self, conn_id: &str, topic: &str) -> Result<Vec<ConfigEntryInfo>, String> {
        self.get_configs(conn_id, "topic", topic).await
    }

    pub async fn get_configs(&self, conn_id: &str, resource_type: &str, target: &str) -> Result<Vec<ConfigEntryInfo>, String> {
        let (_, admin) = self.admin_for(conn_id).await?;
        let rt = resource_type.to_string();
        let target = target.to_string();
        tokio::task::spawn_blocking(move || topic_service::describe_configs(&admin, &rt, &target))
            .await
            .map_err(|e| format!("Join error: {e}"))?
    }

    pub async fn create_topic(
        &self,
        conn_id: &str,
        topic: &str,
        partitions: i32,
        replication: i32,
        config: Vec<(String, String)>,
    ) -> Result<(), String> {
        if topic.trim().is_empty() {
            return Err("Topic 名称不能为空".into());
        }
        if partitions < 1 || replication < 1 {
            return Err("分区数和副本因子必须大于 0".into());
        }
        self.ensure_writable(conn_id).await?;
        let (_, admin) = self.admin_for(conn_id).await?;
        let topic = topic.to_string();
        tracing::info!(topic = %topic, partitions, replication, "Creating topic");
        tokio::task::spawn_blocking(move || {
            topic_service::create_topic(&admin, &topic, partitions, replication, config).map(|_| ())
        })
        .await
        .map_err(|e| format!("Join error: {e}"))?
    }

    // ---- 消息拉取 ----

    pub async fn fetch_messages(&self, conn_id: &str, opts: FetchMessagesOptions) -> Result<Vec<ConsumedMessage>, String> {
        let (conn, admin) = self.admin_for(conn_id).await?;
        tokio::task::spawn_blocking(move || consumer_service::fetch_messages(&conn, &admin, &opts))
            .await
            .map_err(|e| format!("Join error: {e}"))?
    }

    pub async fn list_groups(&self, conn_id: &str) -> Result<Vec<ConsumerGroupInfo>, String> {
        let (_, admin) = self.admin_for(conn_id).await?;
        tokio::task::spawn_blocking(move || group_service::list_groups(&admin))
            .await
            .map_err(|e| format!("Join error: {e}"))?
    }

    pub async fn describe_group(&self, conn_id: &str, group_id: &str, topic_filter: Option<String>) -> Result<ConsumerGroupDetail, String> {
        let (conn, admin) = self.admin_for(conn_id).await?;
        let gid = group_id.to_string();
        tokio::task::spawn_blocking(move || group_service::describe_group(&admin, &conn, &gid, topic_filter.as_deref()))
            .await
            .map_err(|e| format!("Join error: {e}"))?
    }

    // ---- 集群只读运维查询（按 conn_id 隔离） ----

    pub async fn cluster_admin_info(&self, conn_id: &str) -> Result<ClusterAdminInfo, String> {
        let (_, admin) = self.admin_for(conn_id).await?;
        tokio::task::spawn_blocking(move || ops_service::cluster_admin_info(&admin))
            .await
            .map_err(|e| format!("Join error: {e}"))?
    }

    pub async fn broker_configs(&self, conn_id: &str, broker_id: i32) -> Result<Vec<ConfigEntryInfo>, String> {
        self.get_configs(conn_id, "broker", &broker_id.to_string()).await
    }

    pub async fn describe_acls(&self, conn_id: &str, resource_type: &str) -> Result<Vec<AclEntryInfo>, String> {
        let (_, admin) = self.admin_for(conn_id).await?;
        let rt = resource_type.to_string();
        tokio::task::spawn_blocking(move || ops_service::describe_acls(&admin, &rt))
            .await
            .map_err(|e| format!("Join error: {e}"))?
    }

    // ---- 消息导出（按导出任务 tag 隔离进度与取消） ----

    pub async fn start_export(&self, conn_id: &str, tag: &str, opts: ExportOptions) -> Result<(), String> {
        if opts.topic.trim().is_empty() {
            return Err("Topic 名称不能为空".into());
        }
        if opts.save_path.trim().is_empty() {
            return Err("保存路径不能为空".into());
        }
        if opts.max_count == 0 {
            return Err("导出条数必须大于 0".into());
        }
        tracing::info!(topic = %opts.topic, max_count = opts.max_count, format = %opts.format, "Starting export");
        let (conn, admin) = self.admin_for(conn_id).await?;
        let cancel = Arc::new(AtomicBool::new(false));
        self.cancel_flags.write().await.insert(tag.to_string(), Arc::clone(&cancel));

        let events_tx = self.events_tx.clone();
        let cancel_flags = Arc::clone(&self.cancel_flags);
        let tag_key = tag.to_string();
        let tag_for_events = tag.to_string();
        tokio::task::spawn_blocking(move || {
            let run = |events_tx: &broadcast::Sender<CoreEvent>| {
            let fetch_opts = Self::make_export_fetch_opts(&opts);
            let fetch_result = consumer_service::fetch_messages(&conn, &admin, &fetch_opts);
            match fetch_result {
                Ok(messages) if messages.is_empty() => {
                    let msg = format!(
                        "目标 Topic「{}」在所选位点范围内没有可导出的日志记录（未写入文件、未改动已有文件）。请确认 Topic 是否有数据，或调整起始位置方式。",
                        opts.topic
                    );
                    tracing::warn!(topic = %opts.topic, path = %opts.save_path, "Export aborted: zero records in selected log range");
                    let _ = events_tx.send(CoreEvent::ExportProgress(ExportProgress {
                        tag: tag_for_events.clone(),
                        status: "error".into(),
                        current: 0,
                        total: 0,
                        percent: 0.0,
                        error: Some(msg),
                    }));
                }
                Ok(messages) => {
                    match export_service::write_export_file(
                        &events_tx,
                        &messages,
                        &opts.format,
                        &opts.save_path,
                        &tag_for_events,
                        Arc::clone(&cancel),
                    ) {
                        Ok(count) => {
                            let _ = events_tx.send(CoreEvent::ExportProgress(ExportProgress {
                                tag: tag_for_events.clone(),
                                status: "completed".into(),
                                current: count,
                                total: count,
                                percent: 100.0,
                                error: None,
                            }));
                        }
                        Err(e) => {
                            let _ = events_tx.send(CoreEvent::ExportProgress(ExportProgress {
                                tag: tag_for_events.clone(),
                                status: "error".into(),
                                current: 0,
                                total: 0,
                                percent: 0.0,
                                error: Some(e),
                            }));
                        }
                    }
                }
                Err(e) => {
                    let _ = events_tx.send(CoreEvent::ExportProgress(ExportProgress {
                        tag: tag_for_events.clone(),
                        status: "error".into(),
                        current: 0,
                        total: 0,
                        percent: 0.0,
                        error: Some(e),
                    }));
                }
            }
            };
            let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| run(&events_tx)));
            if outcome.is_err() {
                let _ = events_tx.send(CoreEvent::ExportProgress(ExportProgress {
                    tag: tag_for_events.clone(),
                    status: "error".into(),
                    current: 0,
                    total: 0,
                    percent: 0.0,
                    error: Some("导出任务内部异常终止".into()),
                }));
            }
            cancel_flags.blocking_write().remove(&tag_key);
        });
        Ok(())
    }

    pub async fn cancel_export(&self, tag: &str) {
        if let Some(flag) = self.cancel_flags.read().await.get(tag) {
            flag.store(true, Ordering::Relaxed);
        }
    }

    // ---- 设置 ----

    pub async fn get_settings(&self) -> AppSettings {
        self.store.read().await.get_settings()
    }

    pub async fn set_settings(&self, settings: AppSettings) -> AppSettings {
        self.store.write().await.set_settings(settings)
    }

    pub fn make_export_fetch_opts(opts: &ExportOptions) -> FetchMessagesOptions {
        let from_beginning = opts.from_beginning.unwrap_or(opts.offset_start.is_none());
        FetchMessagesOptions {
            topic: opts.topic.clone(),
            partition: opts.partition,
            offset: opts.offset_start.clone(),
            from_beginning: Some(from_beginning),
            limit: Some(opts.max_count.clamp(1, 200_000)),
            offset_end: opts.offset_end.clone(),
            key_filter: None,
            value_filter: None,
            regex_filter: None,
            start_timestamp: None,
            read_committed: None,
        }
    }
}
