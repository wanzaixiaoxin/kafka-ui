use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use rdkafka::admin::AdminClient;
use rdkafka::client::DefaultClientContext;
use rdkafka::config::ClientConfig;
use rdkafka::producer::FutureProducer;
use serde::{Deserialize, Serialize};
use tracing::{info, warn};

use crate::store::connection_store::ConnectionRecord;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ConnectionTestResult {
    pub success: bool,
    pub brokers: Option<Vec<BrokerInfo>>,
    pub controller_id: Option<i32>,
    pub cluster_id: Option<String>,
    pub error: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BrokerInfo {
    pub id: i32,
    pub host: String,
    pub port: i32,
}

pub struct ConnectionManager {
    admins: HashMap<String, Arc<AdminClient<DefaultClientContext>>>,
    producers: HashMap<String, Arc<FutureProducer<DefaultClientContext>>>,
}

pub fn apply_security_config(conn: &ConnectionRecord, config: &mut ClientConfig) {
    let security_protocol = if conn.ssl && conn.sasl.is_some() {
        "SASL_SSL"
    } else if conn.ssl {
        "SSL"
    } else if conn.sasl.is_some() {
        "SASL_PLAINTEXT"
    } else {
        "PLAINTEXT"
    };
    config.set("security.protocol", security_protocol);

    if let Some(sasl) = &conn.sasl {
        if !sasl.mechanism.is_empty() {
            let mech = match sasl.mechanism.to_ascii_uppercase().as_str() {
                "PLAIN" => "PLAIN".to_string(),
                "SCRAM-SHA-256" => "SCRAM-SHA-256".to_string(),
                "SCRAM-SHA-512" => "SCRAM-SHA-512".to_string(),
                other => other.to_string(),
            };
            config.set("sasl.mechanisms", &mech);
        }
        if !sasl.username.is_empty() {
            config.set("sasl.username", &sasl.username);
        }
        if !sasl.password.is_empty() {
            config.set("sasl.password", &sasl.password);
        }
    }

    if conn.ssl {
        if let Some(ca) = conn.ssl_ca_location.as_deref().filter(|s| !s.trim().is_empty()) {
            config.set("ssl.ca.location", ca);
        }
        if conn.verify_certificate == Some(false) {
            config.set("enable.ssl.certificate.verification", "false");
        }
    }

    for (k, v) in &conn.properties {
        if !k.trim().is_empty() {
            config.set(k, v);
        }
    }
}

pub fn build_base_config(conn: &ConnectionRecord) -> ClientConfig {
    let mut config = ClientConfig::new();
    config
        .set("bootstrap.servers", &conn.brokers.join(","))
        .set("client.id", if conn.client_id.is_empty() { "kafka-client" } else { &conn.client_id })
        .set("log_level", "4")
        .set("socket.timeout.ms", "20000")
        .set("socket.connection.setup.timeout.ms", "10000")
        .set("api.version.request.timeout.ms", "10000")
        .set("socket.keepalive.enable", "true")
        .set("metadata.max.age.ms", "30000")
        .set("topic.metadata.refresh.interval.ms", "30000")
        .set("metadata.request.timeout.ms", "10000");
    apply_security_config(conn, &mut config);
    config
}

impl ConnectionManager {
    pub fn new() -> Self {
        Self {
            admins: HashMap::new(),
            producers: HashMap::new(),
        }
    }

    fn build_config(conn: &ConnectionRecord) -> ClientConfig {
        build_base_config(conn)
    }

    pub fn test_connection_sync(conn: &ConnectionRecord) -> Result<ConnectionTestResult, String> {
        let config = Self::build_config(conn);
        let admin: AdminClient<DefaultClientContext> = config
            .create()
            .map_err(|e| format!("Failed to create Kafka client: {e}"))?;

        let metadata = admin
            .inner()
            .fetch_metadata(None, Duration::from_secs(10))
            .map_err(|e| format!("Connection failed: {e}"))?;

        let brokers = Some(
            metadata
                .brokers()
                .iter()
                .map(|b| BrokerInfo {
                    id: b.id(),
                    host: b.host().to_string(),
                    port: b.port(),
                })
                .collect(),
        );

        Ok(ConnectionTestResult {
            success: true,
            brokers,
            controller_id: Some(metadata.orig_broker_id()),
            cluster_id: None,
            error: None,
        })
    }

    pub fn get_admin(&mut self, conn_id: &str, conn: &ConnectionRecord) -> Result<Arc<AdminClient<DefaultClientContext>>, String> {
        if let Some(admin) = self.admins.get(conn_id) {
            return Ok(Arc::clone(admin));
        }

        let config = Self::build_config(conn);
        let admin: AdminClient<DefaultClientContext> = config
            .create()
            .map_err(|e| format!("Failed to create admin client: {e}"))?;

        info!("Created new pooled AdminClient for connection {}", conn.name);
        let admin = Arc::new(admin);
        self.admins.insert(conn_id.to_string(), Arc::clone(&admin));
        Ok(admin)
    }

    pub fn warmup(&mut self, conn_id: &str, conn: &ConnectionRecord) -> Result<(), String> {
        let admin = self.get_admin(conn_id, conn)?;
        admin
            .inner()
            .fetch_metadata(None, Duration::from_secs(5))
            .map_err(|e| format!("元数据获取失败: {e}"))?;
        let _ = self.get_producer(conn_id, conn, None)?;
        Ok(())
    }

    pub fn get_producer(&mut self, conn_id: &str, conn: &ConnectionRecord, compression: Option<&str>) -> Result<Arc<FutureProducer<DefaultClientContext>>, String> {
        let key = format!("{}:{}", conn_id, compression.unwrap_or("default"));
        if let Some(producer) = self.producers.get(&key) {
            return Ok(Arc::clone(producer));
        }

        let mut config = Self::build_config(conn);
        config.set("acks", "all");
        config.set("message.timeout.ms", "30000");
        config.set("batch.num.messages", "100");
        config.set("batch.size", "16384");
        config.set("linger.ms", "5");
        if let Some(comp) = compression.filter(|c| !c.is_empty()) {
            config.set("compression.type", comp);
        }

        let producer: FutureProducer = config
            .create()
            .map_err(|e| format!("Failed to create producer: {e}"))?;

        let producer = Arc::new(producer);
        self.producers.insert(key, Arc::clone(&producer));
        Ok(producer)
    }

    pub fn disconnect(&mut self, conn_id: &str) {
        self.admins.remove(conn_id);
        self.producers.retain(|k, _| !k.starts_with(&format!("{conn_id}:")));
        info!("Disconnected resources for connection {}", conn_id);
    }

    pub fn close_all(&mut self) {
        let admin_count = self.admins.len();
        let producer_count = self.producers.len();
        self.admins.clear();
        self.producers.clear();
        warn!("Closed all Kafka connections ({admin_count} admins, {producer_count} producers)");
    }
}

impl Default for ConnectionManager {
    fn default() -> Self {
        Self::new()
    }
}

pub fn build_config_for_record(conn: &ConnectionRecord) -> Result<ClientConfig, String> {
    Ok(build_base_config(conn))
}
