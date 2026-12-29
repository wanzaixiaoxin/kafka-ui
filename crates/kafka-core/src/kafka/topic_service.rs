use std::collections::HashMap;
use std::time::Duration;

use rdkafka::admin::{
    AdminClient, AdminOptions, AlterConfig, NewPartitions, NewTopic, ResourceSpecifier, TopicReplication,
};
use rdkafka::client::DefaultClientContext;
use rdkafka::Offset;
use rdkafka::TopicPartitionList;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TopicInfo {
    pub topic: String,
    pub partitions: usize,
    pub replicas: usize,
    #[serde(rename = "isInternal")]
    pub is_internal: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PartitionInfo {
    #[serde(rename = "partitionId")]
    pub partition_id: i32,
    pub leader: i32,
    pub replicas: Vec<i32>,
    pub isr: Vec<i32>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TopicDetail {
    pub topic: String,
    pub partitions: Vec<PartitionInfo>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PartitionOffset {
    pub partition: i32,
    #[serde(rename = "earliestOffset")]
    pub earliest_offset: String,
    #[serde(rename = "latestOffset")]
    pub latest_offset: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ConfigEntryInfo {
    pub name: String,
    pub value: Option<String>,
    pub source: String,
    pub is_default: bool,
    pub is_read_only: bool,
    pub is_sensitive: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DeleteRecordResult {
    pub partition: i32,
    pub ok: bool,
    pub low_watermark: Option<i64>,
    pub error: Option<String>,
}

const METADATA_TIMEOUT: Duration = Duration::from_secs(10);
const WATERMARK_TIMEOUT: Duration = Duration::from_secs(5);

pub fn list_topics(
    admin: &AdminClient<DefaultClientContext>,
    show_internal: bool,
) -> Result<Vec<TopicInfo>, String> {
    let metadata = admin
        .inner()
        .fetch_metadata(None, METADATA_TIMEOUT)
        .map_err(|e| format!("Failed to fetch metadata: {e}"))?;

    let mut topics: Vec<TopicInfo> = metadata
        .topics()
        .iter()
        .filter(|t| show_internal || !t.name().starts_with("__"))
        .map(|t| {
            let replicas = t
                .partitions()
                .iter()
                .map(|p| p.replicas().len())
                .max()
                .unwrap_or(0);
            TopicInfo {
                topic: t.name().to_string(),
                partitions: t.partitions().len(),
                replicas,
                is_internal: t.name().starts_with("__"),
            }
        })
        .collect();
    topics.sort_by(|a, b| a.topic.cmp(&b.topic));
    Ok(topics)
}

pub fn describe_topic(
    admin: &AdminClient<DefaultClientContext>,
    topic: &str,
) -> Result<TopicDetail, String> {
    let metadata = admin
        .inner()
        .fetch_metadata(Some(topic), METADATA_TIMEOUT)
        .map_err(|e| format!("Failed to fetch metadata: {e}"))?;

    let t = metadata
        .topics()
        .first()
        .ok_or_else(|| format!("Topic not found: {topic}"))?;

    let partitions: Vec<PartitionInfo> = t
        .partitions()
        .iter()
        .map(|p| PartitionInfo {
            partition_id: p.id(),
            leader: p.leader(),
            replicas: p.replicas().to_vec(),
            isr: p.isr().to_vec(),
        })
        .collect();

    Ok(TopicDetail {
        topic: t.name().to_string(),
        partitions,
    })
}

pub fn get_topic_offsets(
    admin: &AdminClient<DefaultClientContext>,
    topic: &str,
) -> Result<Vec<PartitionOffset>, String> {
    let metadata = admin
        .inner()
        .fetch_metadata(Some(topic), METADATA_TIMEOUT)
        .map_err(|e| format!("Failed to fetch metadata: {e}"))?;

    let t = metadata
        .topics()
        .first()
        .ok_or_else(|| format!("Topic not found: {topic}"))?;

    let mut offsets = Vec::with_capacity(t.partitions().len());
    for p in t.partitions() {
        let pid = p.id();
        let (low, high) = admin
            .inner()
            .fetch_watermarks(topic, pid, WATERMARK_TIMEOUT)
            .map_err(|e| format!("Failed to fetch offsets for partition {pid}: {e}"))?;
        offsets.push(PartitionOffset {
            partition: pid,
            earliest_offset: low.to_string(),
            latest_offset: high.to_string(),
        });
    }

    offsets.sort_by_key(|o| o.partition);
    Ok(offsets)
}

pub fn create_topic(
    admin: &AdminClient<DefaultClientContext>,
    topic: &str,
    num_partitions: i32,
    replication_factor: i32,
    config: Vec<(String, String)>,
) -> Result<bool, String> {
    let mut new_topic = NewTopic::new(topic, num_partitions, TopicReplication::Fixed(replication_factor));
    let pairs: Vec<(&str, &str)> = config
        .iter()
        .filter(|(k, _)| !k.trim().is_empty())
        .map(|(k, v)| (k.as_str(), v.as_str()))
        .collect();
    for (k, v) in pairs {
        new_topic = new_topic.set(k, v);
    }

    let opts = AdminOptions::new()
        .request_timeout(Some(Duration::from_secs(30)))
        .operation_timeout(Some(Duration::from_secs(15)));

    futures::executor::block_on(async {
        let results = admin
            .create_topics(&[new_topic], &opts)
            .await
            .map_err(|e| format!("Failed to create topic: {e}"))?;
        for result in results {
            if let Err((name, err)) = result {
                return Err(format!("Topic '{name}' creation failed: {err}"));
            }
        }
        Ok(true)
    })
}

pub fn delete_topic(admin: &AdminClient<DefaultClientContext>, topic: &str) -> Result<(), String> {
    let opts = AdminOptions::new()
        .request_timeout(Some(Duration::from_secs(30)))
        .operation_timeout(Some(Duration::from_secs(15)));
    futures::executor::block_on(async {
        let results = admin
            .delete_topics(&[topic], &opts)
            .await
            .map_err(|e| format!("删除 Topic 失败: {e}"))?;
        for result in results {
            if let Err((name, err)) = result {
                return Err(format!("删除 Topic '{name}' 失败: {err}"));
            }
        }
        Ok(())
    })
}

pub fn increase_partitions(
    admin: &AdminClient<DefaultClientContext>,
    topic: &str,
    new_total_partitions: usize,
) -> Result<(), String> {
    let current = describe_topic(admin, topic)?.partitions.len();
    if new_total_partitions <= current {
        return Err(format!("新分区总数 {new_total_partitions} 必须大于当前分区数 {current}（Kafka 不支持减少分区）"));
    }
    let opts = AdminOptions::new()
        .request_timeout(Some(Duration::from_secs(30)))
        .operation_timeout(Some(Duration::from_secs(15)));
    let np = NewPartitions::new(topic, new_total_partitions);
    futures::executor::block_on(async {
        let results = admin
            .create_partitions(&[np], &opts)
            .await
            .map_err(|e| format!("扩容分区失败: {e}"))?;
        for result in results {
            if let Err((name, err)) = result {
                return Err(format!("Topic '{name}' 扩容失败: {err}"));
            }
        }
        Ok(())
    })
}

pub fn describe_configs(
    admin: &AdminClient<DefaultClientContext>,
    resource_type: &str,
    target: &str,
) -> Result<Vec<ConfigEntryInfo>, String> {
    let broker_id: i32 = target.parse().unwrap_or(-1);
    let spec = match resource_type {
        "broker" => ResourceSpecifier::Broker(broker_id),
        "group" => ResourceSpecifier::Group(target),
        _ => ResourceSpecifier::Topic(target),
    };
    let opts = AdminOptions::new().request_timeout(Some(Duration::from_secs(15)));
    let results = futures::executor::block_on(admin.describe_configs(&[spec], &opts))
        .map_err(|e| format!("读取配置失败: {e}"))?;

    let mut out = Vec::new();
    for r in results {
        let res = r.map_err(|e| format!("读取资源配置失败: {e}"))?;
        for entry in &res.entries {
            out.push(ConfigEntryInfo {
                name: entry.name.clone(),
                value: entry.value.clone(),
                source: format!("{:?}", entry.source),
                is_default: entry.is_default,
                is_read_only: entry.is_read_only,
                is_sensitive: entry.is_sensitive,
            });
        }
    }
    out.sort_by(|a, b| a.name.cmp(&b.name));
    Ok(out)
}

pub fn alter_config(
    admin: &AdminClient<DefaultClientContext>,
    resource_type: &str,
    target: &str,
    changes: Vec<(String, String)>,
) -> Result<(), String> {
    if changes.is_empty() {
        return Err("没有需要修改的配置项".into());
    }
    let current = describe_configs(admin, resource_type, target)?;
    let change_map: HashMap<String, String> = changes.into_iter().collect();

    let mut merged: Vec<(String, String)> = Vec::new();
    for entry in current {
        if entry.is_read_only || entry.is_sensitive {
            continue;
        }
        if let Some(v) = change_map.get(&entry.name) {
            merged.push((entry.name, v.clone()));
        } else if !entry.is_default {
            if let Some(v) = entry.value {
                merged.push((entry.name, v));
            }
        }
    }
    for (k, v) in &change_map {
        if !merged.iter().any(|(mk, _)| mk == k) {
            merged.push((k.clone(), v.clone()));
        }
    }

    let broker_id: i32 = target.parse().unwrap_or(-1);
    let spec = match resource_type {
        "broker" => ResourceSpecifier::Broker(broker_id),
        "group" => ResourceSpecifier::Group(target),
        _ => ResourceSpecifier::Topic(target),
    };
    let refs: Vec<(&str, &str)> = merged
        .iter()
        .map(|(k, v)| (k.as_str(), v.as_str()))
        .collect();
    let mut alter = AlterConfig::new(spec);
    for (k, v) in refs {
        alter = alter.set(k, v);
    }

    let opts = AdminOptions::new().request_timeout(Some(Duration::from_secs(30)));
    let results = futures::executor::block_on(admin.alter_configs(&[alter], &opts))
        .map_err(|e| format!("修改配置失败: {e}"))?;
    for result in results {
        if let Err((_, err)) = result {
            return Err(format!("修改配置失败: {err}"));
        }
    }
    Ok(())
}

pub fn delete_records(
    admin: &AdminClient<DefaultClientContext>,
    topic: &str,
    offsets: &[(i32, Option<i64>)],
) -> Result<Vec<DeleteRecordResult>, String> {
    if offsets.is_empty() {
        return Err("未指定分区".into());
    }
    let mut tpl = TopicPartitionList::new();
    for (pid, off) in offsets {
        let offset = match off {
            Some(v) if *v >= 0 => Offset::Offset(*v),
            _ => Offset::End,
        };
        tpl.add_partition_offset(topic, *pid, offset)
            .map_err(|e| format!("构建分区 Offset 失败: {e}"))?;
    }
    let opts = AdminOptions::new()
        .request_timeout(Some(Duration::from_secs(30)))
        .operation_timeout(Some(Duration::from_secs(20)));
    let result = futures::executor::block_on(admin.delete_records(&tpl, &opts))
        .map_err(|e| format!("删除消息记录失败: {e}"))?;

    Ok(result
        .elements()
        .into_iter()
        .map(|elem| {
            let err = elem.error().err();
            let low = match elem.offset() {
                Offset::Offset(o) => Some(o),
                _ => None,
            };
            DeleteRecordResult {
                partition: elem.partition(),
                ok: err.is_none(),
                low_watermark: low,
                error: err.map(|e| e.to_string()),
            }
        })
        .collect())
}
