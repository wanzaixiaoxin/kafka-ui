use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use rdkafka::admin::AdminClient;
use rdkafka::client::DefaultClientContext;
use tokio::sync::{broadcast, RwLock};

use crate::kafka::cluster_service::{self, ClusterOverview};
use crate::kafka::connection_manager::{ConnectionManager, ConnectionTestResult};
use crate::kafka::consumer_service::{ConsumerOptions, ConsumerService, ConsumedMessage, FetchMessagesOptions};
use crate::kafka::group_service::{self, ConsumerGroupDetail, ConsumerGroupInfo};
use crate::kafka::import_export_service::{self, ExportOptions, ImportExportProgress, ImportOptions};
use crate::kafka::producer_service::{self, KafkaMessage, SendResult};
use crate::kafka::topic_service::{self, ConfigEntryInfo, DeleteRecordResult, PartitionOffset, TopicDetail, TopicInfo};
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
            consumer_svc: Arc::new(RwLock::new(ConsumerService::new(events_tx.clone()))),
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

    async fn active_admin(&self) -> Result<(ConnectionRecord, Arc<AdminClient<DefaultClientContext>>), String> {
        let conn = self.active_conn().await?;
        let admin = {
            let mut mgr = self.conn_mgr.write().await;
            mgr.get_admin(&conn.id, &conn)?
        };
        Ok((conn, admin))
    }

    pub async fn shutdown(&self) {
        self.consumer_svc.write().await.stop_all().await;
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
        self.consumer_svc.write().await.stop_all().await;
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

    pub async fn alter_config(&self, resource_type: &str, target: &str, changes: Vec<(String, String)>) -> Result<(), String> {
        let keys: Vec<&str> = changes.iter().map(|(k, _)| k.as_str()).collect();
        tracing::info!(resource_type = %resource_type, target = %target, keys = ?keys, "Altering config keys (values redacted from log)");
        let (_, admin) = self.active_admin().await?;
        let rt = resource_type.to_string();
        let target = target.to_string();
        tokio::task::spawn_blocking(move || topic_service::alter_config(&admin, &rt, &target, changes))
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
        let (_, admin) = self.active_admin().await?;
        let topic = topic.to_string();
        tokio::task::spawn_blocking(move || {
            topic_service::create_topic(&admin, &topic, partitions, replication, config).map(|_| ())
        })
        .await
        .map_err(|e| format!("Join error: {e}"))?
    }

    pub async fn delete_topic(&self, topic: &str) -> Result<(), String> {
tracing::info!(topic = %topic, "Deleting topic");
                let (_, admin) = self.active_admin().await?;
        let topic = topic.to_string();
        tokio::task::spawn_blocking(move || topic_service::delete_topic(&admin, &topic))
            .await
            .map_err(|e| format!("Join error: {e}"))?
    }

    pub async fn increase_partitions(&self, topic: &str, new_total: usize) -> Result<(), String> {
tracing::info!(topic = %topic, new_total, "Increasing topic partitions");
                let (_, admin) = self.active_admin().await?;
        let topic = topic.to_string();
        tokio::task::spawn_blocking(move || topic_service::increase_partitions(&admin, &topic, new_total))
            .await
            .map_err(|e| format!("Join error: {e}"))?
    }

    pub async fn delete_records(&self, topic: &str, offsets: Vec<(i32, Option<i64>)>) -> Result<Vec<DeleteRecordResult>, String> {
        tracing::warn!(topic = %topic, partitions = offsets.len(), "Deleting records / truncating topic data");
        let (_, admin) = self.active_admin().await?;
        let topic = topic.to_string();
        tokio::task::spawn_blocking(move || topic_service::delete_records(&admin, &topic, &offsets))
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

    pub async fn send_message(&self, msg: KafkaMessage, compression: Option<String>) -> Result<SendResult, String> {
        let conn = self.active_conn().await?;
        let producer = {
            let mut mgr = self.conn_mgr.write().await;
            mgr.get_producer(&conn.id, &conn, compression.as_deref())?
        };
        producer_service::send_message(&producer, &msg).await
    }

    pub async fn send_batch(&self, msgs: Vec<KafkaMessage>, compression: Option<String>) -> Result<(usize, usize, Vec<String>), String> {
        if msgs.is_empty() {
            return Ok((0, 0, vec![]));
        }
        let conn = self.active_conn().await?;
        let producer = {
            let mut mgr = self.conn_mgr.write().await;
            mgr.get_producer(&conn.id, &conn, compression.as_deref())?
        };
        let mut ok_count = 0usize;
        let mut err_count = 0usize;
        let mut sample_errors: Vec<String> = Vec::new();
        for msg in &msgs {
            match producer_service::send_message(&producer, msg).await {
                Ok(_) => ok_count += 1,
                Err(e) => {
                    err_count += 1;
                    if sample_errors.len() < 5 {
                        sample_errors.push(e);
                    }
                }
            }
        }
        Ok((ok_count, err_count, sample_errors))
    }

    // ---- 实时消费 ----

    pub async fn start_consumer(&self, opts: ConsumerOptions) -> Result<String, String> {
        tracing::info!(topic = %opts.topic, partition = ?opts.partition, start_offset = ?opts.from_offset, from_beginning = ?opts.from_beginning, "Starting live consumer session");
        let (conn, admin) = self.active_admin().await?;
        let mut svc = self.consumer_svc.write().await;
        svc.start(&conn, &opts, &admin).await
    }

    pub async fn stop_consumer(&self, consumer_id: &str) {
        self.consumer_svc.write().await.stop(consumer_id).await;
    }

    pub async fn stop_all_consumers(&self) {
        self.consumer_svc.write().await.stop_all().await;
    }

    // ---- 消费者组 ----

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

    pub async fn delete_group(&self, group_id: &str) -> Result<(), String> {
        tracing::warn!(group_id = %group_id, "Deleting consumer group");
        let (_, admin) = self.active_admin().await?;
        let gid = group_id.to_string();
        tokio::task::spawn_blocking(move || group_service::delete_group(&admin, &gid))
            .await
            .map_err(|e| format!("Join error: {e}"))?
    }

    pub async fn reset_group_offsets(
        &self,
        group_id: &str,
        topic: Option<String>,
        mode: String,
        offset: Option<i64>,
        timestamp_ms: Option<i64>,
    ) -> Result<usize, String> {
        tracing::warn!(group_id = %group_id, topic = ?topic, mode = %mode, offset = ?offset, timestamp_ms = ?timestamp_ms, "Resetting consumer group committed offsets");
        let (conn, admin) = self.active_admin().await?;
        let gid = group_id.to_string();
        tokio::task::spawn_blocking(move || {
            group_service::reset_group_offsets(&admin, &conn, &gid, topic.as_deref(), &mode, offset, timestamp_ms)
        })
        .await
        .map_err(|e| format!("Join error: {e}"))?
    }

    // ---- 导入导出 ----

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
                    match import_export_service::write_export_file(
                        &events_tx,
                        &messages,
                        &opts.format,
                        &opts.save_path,
                        &opts.topic,
                        Arc::clone(&cancel),
                    ) {
                        Ok(count) => {
                            let _ = events_tx.send(CoreEvent::ExportProgress(ImportExportProgress {
                                status: "completed".into(),
                                current: count,
                                total: count,
                                percent: 100.0,
                                error: None,
                                error_count: None,
                                success_count: None,
                            }));
                        }
                        Err(e) => {
                            let _ = events_tx.send(CoreEvent::ExportProgress(ImportExportProgress {
                                status: "error".into(),
                                current: 0,
                                total: 0,
                                percent: 0.0,
                                error: Some(e),
                                error_count: None,
                                success_count: None,
                            }));
                        }
                    }
                }
                Err(e) => {
                    let _ = events_tx.send(CoreEvent::ExportProgress(ImportExportProgress {
                        status: "error".into(),
                        current: 0,
                        total: 0,
                        percent: 0.0,
                        error: Some(e),
                        error_count: None,
                        success_count: None,
                    }));
                }
            }
            cancel_flags.blocking_write().remove("export");
        });
        Ok(())
    }

    pub async fn start_import(&self, opts: ImportOptions) -> Result<(), String> {
        if opts.topic.trim().is_empty() {
            return Err("Topic 名称不能为空".into());
        }
        if opts.file_path.trim().is_empty() {
            return Err("文件路径不能为空".into());
        }
        if !PathBuf::from(&opts.file_path).exists() {
            return Err(format!("文件不存在: {}", opts.file_path));
        }
        let (conn, producer) = {
            let conn = self.active_conn().await?;
            let producer = {
                let mut mgr = self.conn_mgr.write().await;
                mgr.get_producer(&conn.id, &conn, None)?
            };
            (conn, producer)
        };
        let cancel = Arc::new(AtomicBool::new(false));
        self.cancel_flags.write().await.insert("import".into(), Arc::clone(&cancel));
        let events_tx = self.events_tx.clone();
        tokio::task::spawn_blocking(move || {
            if let Err(e) = import_export_service::import_messages(&events_tx, &conn, producer.as_ref(), &opts, cancel) {
                let _ = events_tx.send(CoreEvent::ImportProgress(ImportExportProgress {
                    status: "error".into(),
                    current: 0,
                    total: 0,
                    percent: 0.0,
                    error: Some(e),
                    error_count: None,
                    success_count: None,
                }));
            }
        });
        Ok(())
    }

    pub async fn cancel_export(&self) {
        if let Some(flag) = self.cancel_flags.read().await.get("export") {
            flag.store(true, Ordering::Relaxed);
        }
    }

    pub async fn cancel_import(&self) {
        if let Some(flag) = self.cancel_flags.read().await.get("import") {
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
