use std::time::Duration;

use rdkafka::admin::AdminClient;
use rdkafka::client::DefaultClientContext;
use rdkafka::consumer::{BaseConsumer, Consumer, DefaultConsumerContext};
use rdkafka::{Offset, TopicPartitionList};
use serde::{Deserialize, Serialize};

use crate::kafka::connection_manager::build_config_for_record;
use crate::store::connection_store::ConnectionRecord;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ConsumerGroupInfo {
    #[serde(rename = "groupId")]
    pub group_id: String,
    pub state: String,
    pub members: usize,
    pub protocol: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GroupMember {
    #[serde(rename = "clientId")]
    pub client_id: String,
    #[serde(rename = "memberId")]
    pub member_id: String,
    pub host: String,
    #[serde(default, rename = "groupInstanceId")]
    pub group_instance_id: Option<String>,
    #[serde(default)]
    pub assignments: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ConsumerGroupDetail {
    #[serde(rename = "groupId")]
    pub group_id: String,
    pub state: String,
    pub protocol: String,
    pub members: Vec<GroupMember>,
    pub offsets: Vec<GroupOffsetDetail>,
    #[serde(default)]
    pub coordinator: String,
    #[serde(default, rename = "groupType")]
    pub group_type: String,
    #[serde(default)]
    pub assignor: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GroupOffsetDetail {
    pub topic: String,
    pub partition: i32,
    #[serde(rename = "currentOffset")]
    pub current_offset: String,
    #[serde(rename = "logEndOffset")]
    pub log_end_offset: String,
    pub lag: String,
}

const TIMEOUT: Duration = Duration::from_secs(10);
const WATERMARK_TIMEOUT: Duration = Duration::from_secs(3);

pub fn list_groups(
    admin: &AdminClient<DefaultClientContext>,
) -> Result<Vec<ConsumerGroupInfo>, String> {
    let group_list = admin
        .inner()
        .fetch_group_list(None, TIMEOUT)
        .map_err(|e| format!("Failed to fetch group list: {e}"))?;

    let mut groups: Vec<ConsumerGroupInfo> = group_list
        .groups()
        .iter()
        .map(|g| ConsumerGroupInfo {
            group_id: g.name().to_string(),
            state: g.state().to_string(),
            members: g.members().len(),
            protocol: g.protocol().to_string(),
        })
        .collect();
    groups.sort_by(|a, b| a.group_id.cmp(&b.group_id));
    Ok(groups)
}

pub fn describe_group(
    admin: &AdminClient<DefaultClientContext>,
    conn: &ConnectionRecord,
    group_id: &str,
    topic_filter: Option<&str>,
) -> Result<ConsumerGroupDetail, String> {
    let offsets = fetch_group_offsets(admin, conn, group_id, topic_filter).unwrap_or_default();

    if let Ok(meta) = super::ops_service::describe_group_admin(admin, group_id) {
        let protocol = if !meta.assignor.is_empty() {
            meta.assignor.clone()
        } else {
            meta.group_type.clone()
        };
        let members: Vec<GroupMember> = meta
            .members
            .into_iter()
            .map(|m| GroupMember {
                client_id: m.client_id,
                member_id: m.member_id,
                host: m.host,
                group_instance_id: m.group_instance_id,
                assignments: m.assignments,
            })
            .collect();
        return Ok(ConsumerGroupDetail {
            group_id: group_id.to_string(),
            state: meta.state,
            protocol,
            members,
            offsets,
            coordinator: meta.coordinator,
            group_type: meta.group_type,
            assignor: meta.assignor,
        });
    }

    let group_list = admin
        .inner()
        .fetch_group_list(Some(group_id), TIMEOUT)
        .map_err(|e| format!("Failed to fetch group info: {e}"))?;

    let g = group_list
        .groups()
        .first()
        .ok_or_else(|| format!("Group not found: {group_id}"))?;

    let members: Vec<GroupMember> = g
        .members()
        .iter()
        .map(|m| GroupMember {
            client_id: m.client_id().to_string(),
            member_id: m.id().to_string(),
            host: m.client_host().to_string(),
            group_instance_id: None,
            assignments: Vec::new(),
        })
        .collect();

    Ok(ConsumerGroupDetail {
        group_id: g.name().to_string(),
        state: g.state().to_string(),
        protocol: g.protocol().to_string(),
        members,
        offsets,
        coordinator: String::new(),
        group_type: String::new(),
        assignor: String::new(),
    })
}

fn fetch_group_offsets(
    admin: &AdminClient<DefaultClientContext>,
    conn: &ConnectionRecord,
    group_id: &str,
    topic_filter: Option<&str>,
) -> Result<Vec<GroupOffsetDetail>, String> {
    let metadata = admin
        .inner()
        .fetch_metadata(None, TIMEOUT)
        .map_err(|e| format!("获取元数据失败: {e}"))?;

    let filter = topic_filter.map(str::trim).filter(|s| !s.is_empty()).map(|s| s.to_lowercase());
    let mut tpl = TopicPartitionList::new();
    for topic in metadata.topics() {
        if let Some(ref f) = filter {
            if !topic.name().to_lowercase().contains(f) {
                continue;
            }
        }
        for partition in topic.partitions() {
            tpl.add_partition(topic.name(), partition.id());
        }
    }

    let mut config = build_config_for_record(conn)?;
    config.set("group.id", group_id);
    config.set("enable.auto.commit", "false");
    config.set("session.timeout.ms", "10000");
    config.set("request.timeout.ms", "10000");

    let consumer: BaseConsumer<DefaultConsumerContext> = config
        .create()
        .map_err(|e| format!("创建查询客户端失败: {e}"))?;

    let mut committed_items: Vec<(String, i32, i64)> = Vec::new();
    let elements = tpl.elements();
    for chunk in elements.chunks(500) {
        let mut sub_tpl = TopicPartitionList::new();
        for el in chunk {
            sub_tpl.add_partition(el.topic(), el.partition());
        }
        let committed = consumer
            .committed_offsets(sub_tpl, Duration::from_secs(15))
            .map_err(|e| format!("查询已提交 Offset 失败: {e}"))?;
        for elem in committed.elements() {
            if elem.error().is_err() {
                continue;
            }
            if let Offset::Offset(o) = elem.offset() {
                if o >= 0 {
                    committed_items.push((elem.topic().to_string(), elem.partition(), o));
                }
            }
        }
    }

    let mut offsets = Vec::new();
    for batch in committed_items.chunks(16) {
        let results: Vec<GroupOffsetDetail> = std::thread::scope(|s| {
            let handles: Vec<_> = batch
                .iter()
                .map(|(topic_name, partition_id, committed_off)| {
                    s.spawn(move || {
                        let (_, high) = admin
                            .inner()
                            .fetch_watermarks(topic_name, *partition_id, WATERMARK_TIMEOUT)
                            .unwrap_or((0, *committed_off));
                        let lag = (high - *committed_off).max(0);
                        GroupOffsetDetail {
                            topic: topic_name.clone(),
                            partition: *partition_id,
                            current_offset: committed_off.to_string(),
                            log_end_offset: high.to_string(),
                            lag: lag.to_string(),
                        }
                    })
                })
                .collect();
            handles.into_iter().filter_map(|h| h.join().ok()).collect()
        });
        offsets.extend(results);
    }

    offsets.sort_by(|a, b| a.topic.cmp(&b.topic).then(a.partition.cmp(&b.partition)));
    Ok(offsets)
}
