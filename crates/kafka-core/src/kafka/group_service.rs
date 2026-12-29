use std::time::Duration;

use rdkafka::admin::{AdminClient, AdminOptions};
use rdkafka::client::DefaultClientContext;
use rdkafka::consumer::{BaseConsumer, Consumer, CommitMode, DefaultConsumerContext};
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
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ConsumerGroupDetail {
    #[serde(rename = "groupId")]
    pub group_id: String,
    pub state: String,
    pub protocol: String,
    pub members: Vec<GroupMember>,
    pub offsets: Vec<GroupOffsetDetail>,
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
        })
        .collect();

    let offsets = fetch_group_offsets(admin, conn, group_id, topic_filter).unwrap_or_default();

    Ok(ConsumerGroupDetail {
        group_id: g.name().to_string(),
        state: g.state().to_string(),
        protocol: g.protocol().to_string(),
        members,
        offsets,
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

pub fn delete_group(admin: &AdminClient<DefaultClientContext>, group_id: &str) -> Result<(), String> {
    let opts = AdminOptions::new().request_timeout(Some(Duration::from_secs(20)));
    futures::executor::block_on(async {
        let results = admin
            .delete_groups(&[group_id], &opts)
            .await
            .map_err(|e| format!("删除消费者组失败: {e}"))?;
        for result in results {
            if let Err((name, err)) = result {
                return Err(format!("删除消费者组 '{name}' 失败: {err}"));
            }
        }
        Ok(())
    })
}

pub fn reset_group_offsets(
    admin: &AdminClient<DefaultClientContext>,
    conn: &ConnectionRecord,
    group_id: &str,
    topic: Option<&str>,
    mode: &str,
    offset: Option<i64>,
    timestamp_ms: Option<i64>,
) -> Result<usize, String> {
    let group_list = admin
        .inner()
        .fetch_group_list(Some(group_id), TIMEOUT)
        .map_err(|e| format!("查询消费者组失败: {e}"))?;
    if let Some(g) = group_list.groups().first() {
        if !g.members().is_empty() {
            return Err(format!(
                "消费者组 '{}' 内仍有 {} 个活跃成员（状态 {:?}），请先停止消费者再重置 Offset",
                group_id,
                g.members().len(),
                g.state()
            ));
        }
    }

    let metadata = admin
        .inner()
        .fetch_metadata(topic, TIMEOUT)
        .map_err(|e| format!("获取元数据失败: {e}"))?;

    let mut config = build_config_for_record(conn)?;
    config.set("group.id", group_id);
    config.set("enable.auto.commit", "false");
    config.set("enable.auto.offset.store", "false");
    config.set("request.timeout.ms", "20000");
    let consumer: BaseConsumer<DefaultConsumerContext> = config
        .create()
        .map_err(|e| format!("创建客户端失败: {e}"))?;

    let mut target_partitions: Vec<(String, i32)> = Vec::new();
    for t in metadata.topics() {
        if topic.is_some() && t.name() != topic.unwrap() {
            continue;
        }
        for p in t.partitions() {
            target_partitions.push((t.name().to_string(), p.id()));
        }
    }
    if target_partitions.is_empty() {
        return Err("未找到需要重置的分区".into());
    }

    let mut commit_tpl = TopicPartitionList::new();
    if mode == "timestamp" {
        let ts = timestamp_ms.ok_or("请提供时间戳（毫秒）")?;
        let mut ts_tpl = TopicPartitionList::new();
        for (tname, pid) in &target_partitions {
            ts_tpl.add_partition_offset(tname, *pid, Offset::Offset(ts)).ok();
        }
        let res = consumer
            .offsets_for_times(ts_tpl, TIMEOUT)
            .map_err(|e| format!("按时间戳查询 Offset 失败: {e}"))?;
        for elem in res.elements() {
            if let Offset::Offset(o) = elem.offset() {
                if o >= 0 {
                    commit_tpl.add_partition_offset(elem.topic(), elem.partition(), Offset::Offset(o)).ok();
                }
            }
        }
    } else if mode == "earliest" || mode == "latest" {
        for (tname, pid) in &target_partitions {
            let (low, high) = admin
                .inner()
                .fetch_watermarks(tname, *pid, WATERMARK_TIMEOUT)
                .map_err(|e| format!("查询水位失败 {tname}-{pid}: {e}"))?;
            let target = if mode == "earliest" { low } else { high };
            commit_tpl.add_partition_offset(tname, *pid, Offset::Offset(target)).ok();
        }
    } else if mode == "offset" {
        let off = offset.ok_or("请指定目标 Offset 数值")?;
        if off < 0 {
            return Err("Offset 不能为负数".into());
        }
        for (tname, pid) in &target_partitions {
            commit_tpl.add_partition_offset(tname, *pid, Offset::Offset(off)).ok();
        }
    } else if mode == "committed_only" {
        for chunk in target_partitions.chunks(500) {
            let mut sub = TopicPartitionList::new();
            for (tname, pid) in chunk {
                sub.add_partition(tname, *pid);
            }
            if let Ok(res) = consumer.committed_offsets(sub, TIMEOUT) {
                for elem in res.elements() {
                    if let Offset::Offset(o) = elem.offset() {
                        if o >= 0 {
                            commit_tpl.add_partition_offset(elem.topic(), elem.partition(), Offset::Offset(o)).ok();
                        }
                    }
                }
            }
        }
    } else {
        return Err(format!("不支持的重置模式: {mode}"));
    }

    let count = commit_tpl.elements().len();
    if count == 0 {
        return Ok(0);
    }

    consumer
        .commit(&commit_tpl, CommitMode::Sync)
        .map_err(|e| format!("提交 Offset 失败（确认消费者组处于非活跃状态）: {e}"))?;

    Ok(count)
}
