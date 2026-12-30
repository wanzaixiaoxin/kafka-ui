use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use base64::{engine::general_purpose::STANDARD as BASE64, Engine};
use rdkafka::consumer::{BaseConsumer, Consumer, DefaultConsumerContext};
use rdkafka::message::{BorrowedMessage, Headers, Message};
use rdkafka::{Offset, TopicPartitionList};
use regex::Regex;
use serde::{Deserialize, Serialize};

use crate::kafka::connection_manager::build_config_for_record;
use crate::store::connection_store::ConnectionRecord;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FetchMessagesOptions {
    pub topic: String,
    pub partition: Option<i32>,
    pub offset: Option<String>,
    #[serde(rename = "fromBeginning")]
    pub from_beginning: Option<bool>,
    pub limit: Option<u32>,
    #[serde(rename = "offsetEnd")]
    pub offset_end: Option<String>,
    #[serde(default)]
    pub key_filter: Option<String>,
    #[serde(default)]
    pub value_filter: Option<String>,
    #[serde(default)]
    pub regex_filter: Option<bool>,
    #[serde(default)]
    pub start_timestamp: Option<i64>,
    #[serde(default)]
    pub read_committed: Option<bool>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ConsumedMessage {
    pub topic: String,
    pub partition: i32,
    pub offset: String,
    pub key: Option<String>,
    pub value: String,
    pub headers: Option<HashMap<String, String>>,
    pub timestamp: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key_base64: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub value_base64: Option<String>,
}

pub fn to_consumed_message(msg: &BorrowedMessage<'_>) -> ConsumedMessage {
    let raw_val = msg.payload().unwrap_or(&[]);
    let (value, value_base64) = match std::str::from_utf8(raw_val) {
        Ok(s) => (s.to_string(), None),
        Err(_) => (String::from_utf8_lossy(raw_val).to_string(), Some(BASE64.encode(raw_val))),
    };
    let (key, key_base64) = match msg.key() {
        Some(kb) => match std::str::from_utf8(kb) {
            Ok(s) => (Some(s.to_string()), None),
            Err(_) => (Some(String::from_utf8_lossy(kb).to_string()), Some(BASE64.encode(kb))),
        },
        None => (None, None),
    };
    let headers = msg.headers().map(|h| {
        let mut map = HashMap::new();
        for i in 0..h.count() {
            let header = h.get(i);
            let raw = header.value.unwrap_or(&[]);
            let v = match std::str::from_utf8(raw) {
                Ok(s) => s.to_string(),
                Err(_) => BASE64.encode(raw),
            };
            map.insert(header.key.to_string(), v);
        }
        map
    });
    ConsumedMessage {
        topic: msg.topic().to_string(),
        partition: msg.partition(),
        offset: msg.offset().to_string(),
        key,
        value,
        headers,
        timestamp: msg.timestamp().to_millis().unwrap_or(0),
        key_base64,
        value_base64,
    }
}

struct FetchConsumerCache {
    consumer: Arc<BaseConsumer<DefaultConsumerContext>>,
}

pub struct ConsumerService {
    fetch_consumers: HashMap<String, FetchConsumerCache>,
}

impl ConsumerService {
    pub fn new() -> Self {
        Self {
            fetch_consumers: HashMap::new(),
        }
    }

    pub fn fetch_messages(
        &mut self,
        conn: &ConnectionRecord,
        admin: &rdkafka::admin::AdminClient<rdkafka::client::DefaultClientContext>,
        opts: &FetchMessagesOptions,
    ) -> Result<Vec<ConsumedMessage>, String> {
        let topic = opts.topic.clone();
        let limit = opts.limit.unwrap_or(50).clamp(1, 200_000) as usize;
        let from_beginning = opts.from_beginning.unwrap_or(false);
        let use_regex = opts.regex_filter.unwrap_or(false);

        let key_matcher = build_matcher(opts.key_filter.as_deref(), use_regex)?;
        let val_matcher = build_matcher(opts.value_filter.as_deref(), use_regex)?;
        let has_filter = key_matcher.is_some() || val_matcher.is_some();
        let read_committed = opts.read_committed.unwrap_or(false);
        let cache_key = format!("{}:{}", conn.id, read_committed);

        let metadata = admin
            .inner()
            .fetch_metadata(Some(&topic), Duration::from_secs(10))
            .map_err(|e| format!("[步骤1失败] 获取元数据失败: {e}"))?;
        let topic_meta = metadata
            .topics()
            .iter()
            .find(|t| t.name() == topic)
            .or_else(|| metadata.topics().first())
            .ok_or_else(|| format!("Topic 不存在: {topic}"))?;

        let mut address_mismatch_warnings: Vec<String> = Vec::new();
        let mut localhost_fallback_bootstrap: Option<String> = None;
        let bootstrap_hosts: Vec<&str> = conn.brokers.iter()
            .flat_map(|b| b.split(','))
            .map(|s| s.trim().split(':').next().unwrap_or(""))
            .collect();
        let bootstrap_is_local = bootstrap_hosts.iter()
            .any(|h| *h == "localhost" || *h == "127.0.0.1" || *h == "0.0.0.0");
        for broker in metadata.brokers() {
            let broker_host = broker.host();
            let broker_port = broker.port();
            let broker_is_local = broker_host == "localhost" || broker_host == "127.0.0.1" || broker_host.starts_with("127.");

            if broker_is_local && !bootstrap_is_local {
                let advertised = format!("{}:{}", broker_host, broker_port);
                let suggested_host = bootstrap_hosts.first().unwrap_or(&"<您的IP>");
                address_mismatch_warnings.push(format!(
                    "bootstrap={} advertised={} (建议 advertised.listeners=PLAINTEXT://{}:{})",
                    conn.brokers.join(", "), advertised, suggested_host, broker_port
                ));
                localhost_fallback_bootstrap = Some(format!("localhost:{}", broker_port));
            }
        }

        let mut high_map: HashMap<i32, i64> = HashMap::new();
        let mut total_expected = 0i64;
        let mut offsets = Vec::new();
        for p in topic_meta.partitions() {
            let pid = p.id();
            if let Some(part) = opts.partition {
                if pid != part { continue; }
            }
            let (low, high) = admin
                .inner()
                .fetch_watermarks(&topic, pid, Duration::from_secs(10))
                .map_err(|e| format!("[步骤2失败] 获取分区 {pid} 水位失败: {e}"))?;
            high_map.insert(pid, high);
            let start = if let Some(ref off) = opts.offset {
                off.parse::<i64>().map(|v| v.clamp(low, high.max(low))).unwrap_or(low)
            } else if from_beginning || has_filter || opts.start_timestamp.is_some() {
                low
            } else {
                high.saturating_sub(limit as i64).max(low)
            };
            let effective_high = if let Some(ref end_str) = opts.offset_end {
                end_str.parse::<i64>().unwrap_or(high).min(high).max(start)
            } else {
                high
            };
            if effective_high > start {
                total_expected = total_expected.saturating_add(effective_high - start);
            }
            offsets.push((pid, start, effective_high));
        }

        if offsets.is_empty() {
            return Ok(vec![]);
        }

        let mut collected: Vec<ConsumedMessage> = Vec::with_capacity(limit.min(total_expected.max(0) as usize).min(10_000));
        let mut last_error: Option<String> = None;
        let original_bootstrap = conn.brokers.join(",");
        let mut attempts: Vec<(String, Option<Arc<BaseConsumer<DefaultConsumerContext>>>)> = Vec::new();
        if let Some(c) = self.fetch_consumers.get(&cache_key) {
            attempts.push((original_bootstrap.clone(), Some(Arc::clone(&c.consumer))));
        }
        attempts.push((original_bootstrap, None));
        if let Some(ref fb) = localhost_fallback_bootstrap {
            attempts.push((fb.clone(), None));
        }

        let mut consumer_to_cache: Option<Arc<BaseConsumer<DefaultConsumerContext>>> = None;

        for (attempt, (bootstrap, maybe_cached)) in attempts.iter().enumerate() {
            if attempt > 0 && maybe_cached.is_some() {
                continue;
            }
            let consumer: Arc<BaseConsumer<DefaultConsumerContext>> = if let Some(c) = maybe_cached {
                Arc::clone(c)
            } else {
                let mut config = build_config_for_record(conn)?;
                config.set("bootstrap.servers", bootstrap);
                let group_id = format!("fetch-{}", uuid::Uuid::new_v4().to_string().split('-').next().unwrap_or("x"));
                config
                    .set("group.id", &group_id)
                    .set("enable.auto.commit", "false")
                    .set("enable.auto.offset.store", "false")
                    .set("auto.offset.reset", "earliest")
                    .set("fetch.min.bytes", "1")
                    .set("fetch.wait.max.ms", "500")
                    .set("fetch.message.max.bytes", "10485760")
                    .set("fetch.max.bytes", "52428800")
                    .set("socket.connection.setup.timeout.ms", "10000")
                    .set("reconnect.backoff.ms", "500")
                    .set("reconnect.backoff.max.ms", "5000");
                if read_committed {
                    config.set("isolation.level", "read_committed");
                }
                let c: BaseConsumer<DefaultConsumerContext> = match config.create_with_context(DefaultConsumerContext) {
                    Ok(c) => c,
                    Err(e) => {
                        last_error = Some(format!("创建拉取客户端失败: {e}"));
                        continue;
                    }
                };
                Arc::new(c)
            };

            let mut resolved_offsets: Vec<(i32, i64, i64)> = offsets.clone();
            if let Some(ts) = opts.start_timestamp {
                let mut ts_tpl = TopicPartitionList::new();
                for (pid, _, _) in &offsets {
                    let _ = ts_tpl.add_partition_offset(&topic, *pid, Offset::Offset(ts));
                }
                if let Ok(lookup) = consumer.offsets_for_times(ts_tpl, Duration::from_secs(10)) {
                    for elem in lookup.elements() {
                        if let Offset::Offset(found) = elem.offset() {
                            if found >= 0 {
                                for r in &mut resolved_offsets {
                                    if r.0 == elem.partition() {
                                        r.1 = found;
                                    }
                                }
                            }
                        }
                    }
                }
            }

            let mut all_tpl = TopicPartitionList::new();
            let mut assign_err = None;
            for (pid, start, _) in &resolved_offsets {
                if let Err(e) = all_tpl.add_partition_offset(&topic, *pid, Offset::Offset(*start)) {
                    assign_err = Some(e.to_string());
                    break;
                }
            }
            if let Some(e) = assign_err {
                last_error = Some(format!("设置起始 Offset 失败: {e}"));
                continue;
            }
            if let Err(e) = consumer.assign(&all_tpl) {
                last_error = Some(format!("assign 分区失败: {e}"));
                continue;
            }

            let deadline = std::time::Instant::now() + Duration::from_secs(20);
            collected.clear();
            let mut empty_polls = 0u32;
            let mut transport_errors = 0u32;
            let mut done_partitions: HashSet<i32> = HashSet::new();

            while collected.len() < limit && std::time::Instant::now() < deadline {
                if done_partitions.len() >= resolved_offsets.len() {
                    break;
                }
                match consumer.poll(Duration::from_millis(500)) {
                    Some(Ok(msg)) => {
                        empty_polls = 0;
                        transport_errors = 0;
                        let cm = to_consumed_message(&msg);
                        if let Some(high) = high_map.get(&msg.partition()) {
                            let end = resolved_offsets.iter().find(|r| r.0 == msg.partition()).map(|r| r.2).unwrap_or(*high);
                            if msg.offset() + 1 >= end {
                                done_partitions.insert(msg.partition());
                            }
                        }
                        if let Some(ref m) = key_matcher {
                            match &cm.key {
                                Some(k) if m(k) => {}
                                _ => continue,
                            }
                        }
                        if let Some(ref m) = val_matcher {
                            if !m(&cm.value) { continue; }
                        }
                        collected.push(cm);
                    }
                    Some(Err(e)) => {
                        last_error = Some(format!("Kafka 返回错误: {e}"));
                        transport_errors += 1;
                        if transport_errors >= 3 {
                            break;
                        }
                        std::thread::sleep(Duration::from_millis(transport_errors as u64 * 1000));
                    }
                    None => {
                        empty_polls += 1;
                        if empty_polls >= 10 {
                            break;
                        }
                    }
                }
            }

            if !collected.is_empty() {
                if last_error.is_none() {
                    consumer_to_cache = Some(consumer);
                }
                break;
            }

            if last_error.is_none() {
                last_error = Some("未在指定条件下拉到消息（可能该范围内无数据或不匹配过滤条件）".into());
            }
        }

        if let Some(c) = consumer_to_cache {
            self.fetch_consumers.insert(cache_key, FetchConsumerCache { consumer: c });
        }

        collected.sort_by(|a, b| b.timestamp.cmp(&a.timestamp));

        if collected.is_empty() && total_expected > 0 {
            if let Some(ref err) = last_error {
                if err.contains("传输") || err.contains("Broker") || err.contains("Leader") {
                    let mut reason = format!(
                        "拉取消息失败：Kafka 水线显示 Topic '{}' 有 {} 条消息，但消费者无法读取数据。\n\n错误详情: {}\n\n原因：AdminClient 通过配置的地址可访问，但消费者需直连分区 Leader（advertised.listeners 不可达）。",
                        topic, total_expected, err
                    );
                    if !address_mismatch_warnings.is_empty() {
                        reason.push_str(&format!("\n诊断:\n- {}", address_mismatch_warnings.join("\n- ")));
                    }
                    return Err(reason);
                }
            }
        }

        Ok(collected)
    }

    pub fn clear_fetch_cache(&mut self) {
        self.fetch_consumers.clear();
    }
}

impl Default for ConsumerService {
    fn default() -> Self {
        Self::new()
    }
}

fn build_matcher(pattern: Option<&str>, regex_mode: bool) -> Result<Option<Arc<dyn Fn(&str) -> bool + Send + Sync>>, String> {
    let Some(p) = pattern.map(str::trim).filter(|s| !s.is_empty()) else {
        return Ok(None);
    };
    if regex_mode {
        let re = Regex::new(p).map_err(|e| format!("正则表达式无效 '{p}': {e}"))?;
        Ok(Some(Arc::new(move |s: &str| re.is_match(s))))
    } else {
        let needle = p.to_string();
        Ok(Some(Arc::new(move |s: &str| s.contains(&needle))))
    }
}
