use std::collections::BTreeMap;
use std::time::Duration;

use rdkafka::admin::AdminClient;
use rdkafka::client::DefaultClientContext;
use serde::{Deserialize, Serialize};

use super::connection_manager::BrokerInfo;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ClusterOverview {
    pub brokers: Vec<BrokerInfo>,
    pub topic_count: usize,
    pub partition_count: usize,
    pub under_replicated_partitions: usize,
    pub offline_partitions: usize,
    pub leader_distribution: BTreeMap<String, usize>,
    #[serde(default)]
    pub controller_id: Option<i32>,
    #[serde(default)]
    pub cluster_id: Option<String>,
}

pub fn overview(admin: &AdminClient<DefaultClientContext>) -> Result<ClusterOverview, String> {
    let metadata = admin
        .inner()
        .fetch_metadata(None, Duration::from_secs(10))
        .map_err(|e| format!("获取集群元数据失败: {e}"))?;

    let mut topic_count = 0;
    let mut partition_count = 0;
    let mut under_replicated = 0;
    let mut offline = 0;
    let mut leader_distribution = BTreeMap::new();

    for t in metadata.topics() {
        if t.name().starts_with("__") {
            continue;
        }
        topic_count += 1;
        partition_count += t.partitions().len();
        for p in t.partitions() {
            if p.leader() < 0 {
                offline += 1;
            } else {
                *leader_distribution.entry(p.leader().to_string()).or_insert(0) += 1;
            }
            if p.isr().len() < p.replicas().len() {
                under_replicated += 1;
            }
        }
    }

    let admin_info = super::ops_service::cluster_admin_info(admin).ok();
    let controller_id = admin_info.as_ref().and_then(|i| i.controller_id);
    let cluster_id = admin_info.as_ref().map(|i| i.cluster_id.clone()).filter(|s| !s.is_empty());

    Ok(ClusterOverview {
        brokers: metadata
            .brokers()
            .iter()
            .map(|b| BrokerInfo {
                id: b.id(),
                host: b.host().to_string(),
                port: b.port(),
            })
            .collect(),
        topic_count,
        partition_count,
        under_replicated_partitions: under_replicated,
        offline_partitions: offline,
        leader_distribution,
        controller_id,
        cluster_id,
    })
}
