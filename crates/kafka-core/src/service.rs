use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use rdkafka::admin::AdminClient;
use rdkafka::client::DefaultClientContext;
use tokio::sync::{broadcast, RwLock};

use crate::kafka::cluster_service::{self, ClusterOverview};
use crate::kafka::connection_manager::{ConnectionManager, ConnectionTestResult};
use crate::kafka::consumer_service::{ConsumerService, ConsumedMessage, FetchMessagesOptions};
use crate::kafka::group_service::{self, ConsumerGroupDetail, ConsumerGroupInfo};
use crate::kafka::export_service::{self, ExportOptions, ExportProgress};
use crate::kafka::topic_service::{self, ConfigEntryInfo, PartitionOffset, TopicDetail, TopicInfo};
use crate::logging::log_service::LogService;
use crate::store::connection_store::{ConnectionRecord, ConnectionStore};
use crate::store::AppSettings;
use crate::CoreEvent;

pub struct KafkaCore {
    pub store: RwLock<ConnectionStore>,
    pub log_service: LogService,
    pub conn_mgr: Arc<RwLock<ConnectionManager>>,
    pub consumer_svc: Arc<RwLock<ConsumerService>>,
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
            consumer_svc: Arc::new(RwLock::new(ConsumerService::new())),
            cancel_flags: Arc::new(RwLock::new(HashMap::new())),
            events_tx,
            data_dir,
        }
    }

    async fn active_conn(&self) -> Result<ConnectionRecord, String> {
        let store = self.store.read().await;
        let active_id = store.get_active().ok_or("没有激活的连接，请先选择或激活一个连接")?;
        store
            .list()
            .into_iter()
            .find(|c| c.id == active_id)
            .cloned()
            .ok_or_else(|| "激活的连接配置不存在".to_string())
    }

    async fn ensure_writable(&self) -> Result<ConnectionRecord, String> {
        let conn = self.active_conn().await?;
        if conn.read_only {
            tracing::warn!(conn = %conn.name, "Blocked write operation because connection is in read-only mode");
            return Err(format!("连接「{}」已开启只读保护，已禁止写入操作（新建 Topic）。", conn.name));
        }
        Ok(conn)
    }

    async fn active_admin(&self) -> Result<(ConnectionRecord, Arc<AdminClient<DefaultClientContext>>), String> {
        let conn = self.active_conn().await?;
        let admin = {
            let mut mgr = self.conn_mgr.write().await;
            mgr.get_admin(&conn.id, &conn)?
        };
        Ok((conn, admin))
    }

    pub async fn shutdown(&self) {
        self.consumer_svc.write().await.clear_fetch_cache();
        self.conn_mgr.write().await.close_all();
    }

    // ---- 连接 ----

    pub async fn list_connections(&self) -> Vec<ConnectionRecord> {
        self.store.read().await.list().into_iter().cloned().collect()
    }

    pub async fn active_connection(&self) -> Option<ConnectionRecord> {
        let store = self.store.read().await;
        let id = store.get_active()?;
        store.list().into_iter().find(|c| c.id == id).cloned()
    }

    pub async fn save_connection(&self, conn: ConnectionRecord) -> Result<ConnectionRecord, String> {
        tracing::info!(name = %conn.name, brokers = conn.brokers.len(), ssl = conn.ssl, sasl = conn.sasl.is_some(), "Saving connection profile");
        {
            let mut mgr = self.conn_mgr.write().await;
            if !conn.id.is_empty() {
                mgr.disconnect(&conn.id);
            }
        }
        self.consumer_svc.write().await.clear_fetch_cache();
        let saved = self.store.write().await.save_connection(conn);
        tracing::info!(id = %saved.id, name = %saved.name, "Connection profile saved");
        Ok(saved)
    }

    pub async fn remove_connection(&self, id: &str) -> Result<(), String> {
        self.conn_mgr.write().await.disconnect(id);
        self.store.write().await.remove(id);
        Ok(())
    }

    pub async fn test_connection(&self, conn: ConnectionRecord) -> Result<ConnectionTestResult, String> {
        tracing::info!(brokers = ?conn.brokers, ssl = conn.ssl, "Testing Kafka connection");
        tokio::task::spawn_blocking(move || ConnectionManager::test_connection_sync(&conn))
            .await
            .map_err(|e| format!("Join error: {e}"))?
    }

    pub async fn use_connection(&self, id: &str) -> Result<(), String> {
        let conn = {
            let store = self.store.read().await;
            store.list().into_iter().find(|c| c.id == id).cloned()
        };
        let conn = conn.ok_or("连接不存在")?;
        tracing::info!(conn_id = %id, "Activating connection");
        self.consumer_svc.write().await.clear_fetch_cache();
        {
            let conn_mgr = Arc::clone(&self.conn_mgr);
            let conn_clone = conn.clone();
            let id_clone = id.to_string();
            tokio::task::spawn_blocking(move || {
                let mut mgr = conn_mgr.blocking_write();
                mgr.warmup(&id_clone, &conn_clone)
            })
            .await
            .map_err(|e| format!("Join error: {e}"))??;
        }
        self.store.write().await.set_active(id);
        tracing::info!(conn_id = %id, name = %conn.name, "Active connection switched successfully");
        let _ = self.events_tx.send(CoreEvent::ConnectionChanged(id.to_string()));
        Ok(())
    }

    pub async fn cluster_overview(&self) -> Result<ClusterOverview, String> {
        let (_, admin) = self.active_admin().await?;
        tokio::task::spawn_blocking(move || cluster_service::overview(&admin))
            .await
            .map_err(|e| format!("Join error: {e}"))?
    }

    // ---- Topic ----

    pub async fn list_topics(&self, show_internal: bool) -> Result<Vec<TopicInfo>, String> {
        let (_, admin) = self.active_admin().await?;
        tokio::task::spawn_blocking(move || topic_service::list_topics(&admin, show_internal))
            .await
            .map_err(|e| format!("Join error: {e}"))?
    }

    pub async fn describe_topic(&self, topic: &str) -> Result<TopicDetail, String> {
        let (_, admin) = self.active_admin().await?;
        let topic = topic.to_string();
        tokio::task::spawn_blocking(move || topic_service::describe_topic(&admin, &topic))
            .await
            .map_err(|e| format!("Join error: {e}"))?
    }

    pub async fn topic_offsets(&self, topic: &str) -> Result<Vec<PartitionOffset>, String> {
        let (_, admin) = self.active_admin().await?;
        let topic = topic.to_string();
        tokio::task::spawn_blocking(move || topic_service::get_topic_offsets(&admin, &topic))
            .await
            .map_err(|e| format!("Join error: {e}"))?
    }

    pub async fn topic_configs(&self, topic: &str) -> Result<Vec<ConfigEntryInfo>, String> {
        self.get_configs("topic", topic).await
    }

    pub async fn get_configs(&self, resource_type: &str, target: &str) -> Result<Vec<ConfigEntryInfo>, String> {
        let (_, admin) = self.active_admin().await?;
        let rt = resource_type.to_string();
        let target = target.to_string();
        tokio::task::spawn_blocking(move || topic_service::describe_configs(&admin, &rt, &target))
            .await
            .map_err(|e| format!("Join error: {e}"))?
    }

    pub async fn create_topic(
        &self,
        topic: &str,
        partitions: i32,
        replication: i32,
        config: Vec<(String, String)>,
    ) -> Result<(), String> {
tracing::info!(topic = %topic, partitions, replication, "Creating topic");
                if topic.trim().is_empty() {
            return Err("Topic 名称不能为空".into());
        }
        if partitions < 1 || replication < 1 {
            return Err("分区数和副本因子必须大于 0".into());
        }
        self.ensure_writable().await?;
        let (_, admin) = self.active_admin().await?;
        let topic = topic.to_string();
        tokio::task::spawn_blocking(move || {
            topic_service::create_topic(&admin, &topic, partitions, replication, config).map(|_| ())
        })
        .await
        .map_err(|e| format!("Join error: {e}"))?
    }

    // ---- 消息 ----

    pub async fn fetch_messages(&self, opts: FetchMessagesOptions) -> Result<Vec<ConsumedMessage>, String> {
        let (conn, admin) = self.active_admin().await?;
        let svc = Arc::clone(&self.consumer_svc);
        tokio::task::spawn_blocking(move || {
            let mut svc = svc.blocking_write();
            svc.fetch_messages(&conn, &admin, &opts)
        })
        .await
        .map_err(|e| format!("Join error: {e}"))?
    }

    pub async fn list_groups(&self) -> Result<Vec<ConsumerGroupInfo>, String> {
        let (_, admin) = self.active_admin().await?;
        tokio::task::spawn_blocking(move || group_service::list_groups(&admin))
            .await
            .map_err(|e| format!("Join error: {e}"))?
    }

    pub async fn describe_group(&self, group_id: &str, topic_filter: Option<String>) -> Result<ConsumerGroupDetail, String> {
        let (conn, admin) = self.active_admin().await?;
        let gid = group_id.to_string();
        tokio::task::spawn_blocking(move || group_service::describe_group(&admin, &conn, &gid, topic_filter.as_deref()))
            .await
            .map_err(|e| format!("Join error: {e}"))?
    }

    // ---- 消息导出 ----

    pub async fn start_export(&self, opts: ExportOptions) -> Result<(), String> {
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
        let (conn, admin) = self.active_admin().await?;
        let cancel = Arc::new(AtomicBool::new(false));
        self.cancel_flags.write().await.insert("export".into(), Arc::clone(&cancel));

        let svc = Arc::clone(&self.consumer_svc);
        let events_tx = self.events_tx.clone();
        let cancel_flags = Arc::clone(&self.cancel_flags);
        tokio::task::spawn_blocking(move || {
            let fetch_opts = Self::make_export_fetch_opts(&opts);
            let fetch_result = {
                let mut svc_guard = svc.blocking_write();
                svc_guard.fetch_messages(&conn, &admin, &fetch_opts)
            };
            match fetch_result {
                Ok(messages) => {
                    match export_service::write_export_file(
                        &events_tx,
                        &messages,
                        &opts.format,
                        &opts.save_path,
                        Arc::clone(&cancel),
                    ) {
                        Ok(count) => {
                            let _ = events_tx.send(CoreEvent::ExportProgress(ExportProgress {
                                status: "completed".into(),
                                current: count,
                                total: count,
                                percent: 100.0,
                                error: None,
                            }));
                        }
                        Err(e) => {
                            let _ = events_tx.send(CoreEvent::ExportProgress(ExportProgress {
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
                        status: "error".into(),
                        current: 0,
                        total: 0,
                        percent: 0.0,
                        error: Some(e),
                    }));
                }
            }
            cancel_flags.blocking_write().remove("export");
        });
        Ok(())
    }

    pub async fn cancel_export(&self) {
        if let Some(flag) = self.cancel_flags.read().await.get("export") {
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
        FetchMessagesOptions {
            topic: opts.topic.clone(),
            partition: opts.partition,
            offset: opts.offset_start.clone(),
            from_beginning: Some(opts.offset_start.is_none()),
            limit: Some(opts.max_count),
            offset_end: opts.offset_end.clone(),
            key_filter: None,
            value_filter: None,
            regex_filter: None,
            start_timestamp: None,
            read_committed: None,
        }
    }

}
