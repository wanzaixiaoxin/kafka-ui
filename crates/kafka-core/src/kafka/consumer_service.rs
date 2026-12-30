use std::collections::{HashMap, HashSet};
use std::ffi::CStr;
use std::os::raw::{c_char, c_void};
use std::ptr;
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

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct PartitionRange {
    pub partition: i32,
    pub start: i64,
    pub end: i64,
}

pub(crate) fn compute_partition_range(
    pid: i32,
    low: i64,
    high: i64,
    opts: &FetchMessagesOptions,
    limit: i64,
    from_beginning: bool,
    has_filter: bool,
) -> PartitionRange {
    let upper = high.max(low);
    let start = (if let Some(ref off) = opts.offset {
        off.parse::<i64>().map(|v| v.clamp(low, upper)).unwrap_or(low)
    } else if from_beginning || has_filter || opts.start_timestamp.is_some() {
        low
    } else {
        high.saturating_sub(limit).max(low)
    })
    .min(upper);

    let end = if let Some(ref end_str) = opts.offset_end {
        end_str.parse::<i64>().unwrap_or(upper).clamp(start, upper)
    } else {
        upper
    };

    PartitionRange { partition: pid, start, end }
}

pub fn fetch_messages(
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

    let metadata = admin
        .inner()
        .fetch_metadata(Some(&topic), Duration::from_secs(10))
        .map_err(|e| format!("[步骤1失败] 获取元数据失败: {e}"))?;
    let topic_meta = metadata
        .topics()
        .iter()
        .find(|t| t.name() == topic)
        .ok_or_else(|| format!("Topic 不存在或不可见: {topic}"))?;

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
            localhost_fallback_bootstrap = Some(format!("localhost:{}", broker_port));
        }
    }

    let mut high_map: HashMap<i32, i64> = HashMap::new();
    let mut total_expected = 0i64;
    let mut ranges = Vec::new();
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
        let r = compute_partition_range(pid, low, high, opts, limit as i64, from_beginning, has_filter);
        if r.end > r.start {
            total_expected = total_expected.saturating_add(r.end - r.start);
        }
        ranges.push(r);
    }

    tracing::info!(
        topic = %topic,
        partitions = ranges.len(),
        total_expected = total_expected,
        limit = limit,
        from_beginning = from_beginning,
        "Computed log fetch range"
    );

    if ranges.is_empty() || (total_expected == 0 && opts.start_timestamp.is_none()) {
        tracing::info!(topic = %topic, "Log fetch range has zero records; skipping consumer creation");
        return Ok(Vec::new());
    }

    let mut last_error: Option<String> = None;
    let original_bootstrap = conn.brokers.join(",");
    let mut bootstraps: Vec<String> = vec![original_bootstrap];
    if let Some(fb) = localhost_fallback_bootstrap {
        bootstraps.push(fb);
    }

    let mut resolved_result: Vec<ConsumedMessage> = Vec::new();

    for bootstrap in bootstraps {
        let mut config = build_config_for_record(conn)?;
        config.remove("group.id");
        config.set("bootstrap.servers", &bootstrap);
        config.set("client.id", "kafka-client-log-reader");
        config
            .set("enable.auto.commit", "false")
            .set("enable.auto.offset.store", "false")
            .set("auto.offset.reset", "earliest")
            .set("queued.min.messages", "100")
            .set("queued.max.messages.kbytes", "2048")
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
        let consumer: BaseConsumer<DefaultConsumerContext> = match config.create_with_context(DefaultConsumerContext) {
            Ok(c) => c,
            Err(e) => {
                last_error = Some(format!("创建只读客户端失败: {e}"));
                continue;
            }
        };
        let rk = consumer.client().native_ptr();

        let mut resolved: Vec<PartitionRange> = ranges.clone();
        if let Some(ts) = opts.start_timestamp {
            let mut ts_tpl = TopicPartitionList::new();
            for r in &resolved {
                let _ = ts_tpl.add_partition_offset(&topic, r.partition, Offset::Offset(ts));
            }
            if let Ok(lookup) = consumer.offsets_for_times(ts_tpl, Duration::from_secs(10)) {
                for elem in lookup.elements() {
                    if let Offset::Offset(found) = elem.offset() {
                        if found >= 0 {
                            for r in &mut resolved {
                                if r.partition == elem.partition() {
                                    r.start = found.min(r.end.max(0));
                                }
                            }
                        }
                    }
                }
            }
        }

        unsafe {
            struct QueueGuard(*mut rdkafka::bindings::rd_kafka_queue_t);
            impl Drop for QueueGuard {
                fn drop(&mut self) {
                    unsafe { rdkafka::bindings::rd_kafka_queue_destroy(self.0); }
                }
            }
            struct TopicGuard(*mut rdkafka::bindings::rd_kafka_topic_t);
            impl Drop for TopicGuard {
                fn drop(&mut self) {
                    unsafe { rdkafka::bindings::rd_kafka_topic_destroy(self.0); }
                }
            }
            struct BatchGuard(Vec<*mut rdkafka::bindings::rd_kafka_message_t>);
            impl Drop for BatchGuard {
                fn drop(&mut self) {
                    for &p in &self.0 {
                        if !p.is_null() {
                            unsafe { rdkafka::bindings::rd_kafka_message_destroy(p); }
                        }
                    }
                }
            }

            let rkqu = QueueGuard(rdkafka::bindings::rd_kafka_queue_new(rk));
            if rkqu.0.is_null() {
                last_error = Some("创建拉取队列失败".to_string());
                continue;
            }
            let topic_c = match std::ffi::CString::new(topic.as_str()) {
                Ok(c) => c,
                Err(_) => {
                    last_error = Some("Topic 名称包含非法字符".to_string());
                    continue;
                }
            };
            let rkt = TopicGuard(rdkafka::bindings::rd_kafka_topic_new(rk, topic_c.as_ptr(), ptr::null_mut()));
            if rkt.0.is_null() {
                last_error = Some("创建 Topic 句柄失败".to_string());
                continue;
            }

            let mut started_parts: Vec<i32> = Vec::new();
            for r in &resolved {
                let ret = rdkafka::bindings::rd_kafka_consume_start_queue(rkt.0, r.partition, r.start, rkqu.0);
                if ret == 0 {
                    started_parts.push(r.partition);
                } else {
                    let err = rdkafka::bindings::rd_kafka_last_error();
                    let es = cstr_or_empty(rdkafka::bindings::rd_kafka_err2str(err));
                    last_error = Some(format!("分区 {} 启动直读失败: {} ({})", r.partition, es, err as i32));
                }
            }

            let deadline = std::time::Instant::now() + Duration::from_secs(20);
            let mut collected: Vec<ConsumedMessage> = Vec::with_capacity(limit.min(10_000));
            let mut empty_polls = 0u32;
            let mut consecutive_errors = 0u32;
            let mut done_partitions: HashSet<i32> = HashSet::new();
            let mut raw_batch: Vec<*mut rdkafka::bindings::rd_kafka_message_t> = vec![ptr::null_mut(); 256];

            while !started_parts.is_empty()
                && collected.len() < limit
                && std::time::Instant::now().saturating_duration_since(deadline).is_zero()
            {
                if done_partitions.len() >= started_parts.len() {
                    break;
                }
                let n = rdkafka::bindings::rd_kafka_consume_batch_queue(rkqu.0, 500, raw_batch.as_mut_ptr(), raw_batch.len());
                if n <= 0 {
                    empty_polls += 1;
                    if empty_polls >= 10 {
                        break;
                    }
                    continue;
                }
                empty_polls = 0;

                let cnt = (n as usize).min(raw_batch.len());
                let batch = BatchGuard(raw_batch[..cnt].to_vec());
                for &mp in &batch.0 {
                    if collected.len() >= limit {
                        break;
                    }
                    if mp.is_null() {
                        continue;
                    }
                    let msg_ref = &*mp;
                    if (msg_ref.err as i32) != 0 {
                        let es = cstr_or_empty(rdkafka::bindings::rd_kafka_err2str(msg_ref.err));
                        last_error = Some(format!("分区 {} 拉取错误: {}", msg_ref.partition, es));
                        consecutive_errors += 1;
                        if consecutive_errors >= 5 {
                            break;
                        }
                        continue;
                    }
                    consecutive_errors = 0;

                    let mpart = msg_ref.partition;
                    let moff = msg_ref.offset;
                    let mut in_bounds = true;
                    let mut is_end = false;
                    if let Some(r) = resolved.iter().find(|r| r.partition == mpart) {
                        if moff < r.start || moff >= r.end {
                            in_bounds = false;
                        }
                        if moff + 1 >= r.end {
                            is_end = true;
                        }
                    }
                    if is_end {
                        done_partitions.insert(mpart);
                    }
                    if !in_bounds {
                        continue;
                    }

                    if let Some(ref m) = key_matcher {
                        let ks = key_str_from_raw(msg_ref.key, msg_ref.key_len);
                        let key_txt = ks.0.unwrap_or_default();
                        if !m(&key_txt) {
                            continue;
                        }
                    }

                    let (val_txt, val_b64) = payload_from_raw(msg_ref.payload, msg_ref.len);
                    if let Some(ref m) = val_matcher {
                        if !m(&val_txt) {
                            continue;
                        }
                    }

                    let mut headers_map: HashMap<String, String> = HashMap::new();
                    let mut hdrs: *mut rdkafka::bindings::rd_kafka_headers_t = ptr::null_mut();
                    if rdkafka::bindings::rd_kafka_message_headers(mp, &mut hdrs) as i32 == 0 && !hdrs.is_null() {
                        let cnt = rdkafka::bindings::rd_kafka_header_cnt(hdrs);
                        for hi in 0..cnt {
                            let mut hname: *const c_char = ptr::null();
                            let mut hval: *const c_void = ptr::null();
                            let mut hsize: usize = 0;
                            if rdkafka::bindings::rd_kafka_header_get_all(hdrs, hi, &mut hname, &mut hval, &mut hsize) as i32 == 0 && !hname.is_null() {
                                let k = CStr::from_ptr(hname).to_string_lossy().to_string();
                                let vbytes: &[u8] = if hval.is_null() || hsize == 0 { &[] } else { std::slice::from_raw_parts(hval as *const u8, hsize) };
                                let v = match std::str::from_utf8(vbytes) {
                                    Ok(s) => s.to_string(),
                                    Err(_) => BASE64.encode(vbytes),
                                };
                                headers_map.insert(k, v);
                            }
                        }
                    }

                    let topic_name = {
                        let tp = rdkafka::bindings::rd_kafka_topic_name(msg_ref.rkt);
                        if tp.is_null() { topic.clone() } else { CStr::from_ptr(tp).to_string_lossy().to_string() }
                    };
                    let ts = rdkafka::bindings::rd_kafka_message_timestamp(mp, ptr::null_mut());
                    let (key_txt2, key_b64) = key_str_from_raw(msg_ref.key, msg_ref.key_len);
                    collected.push(ConsumedMessage {
                        topic: topic_name,
                        partition: mpart,
                        offset: moff.to_string(),
                        key: key_txt2,
                        value: val_txt,
                        headers: if headers_map.is_empty() { None } else { Some(headers_map) },
                        timestamp: ts,
                        key_base64: key_b64,
                        value_base64: val_b64,
                    });
                }

                if consecutive_errors >= 5 {
                    break;
                }
            }

            for pid in started_parts {
                rdkafka::bindings::rd_kafka_consume_stop(rkt.0, pid);
            }

            if !collected.is_empty() {
                resolved_result = collected;
                break;
            }
        }

        last_error = Some(last_error.unwrap_or_else(|| "位点范围内在限定时间内未返回任何记录".to_string()));
        if total_expected == 0 || has_filter {
            break;
        }
    }

    resolved_result.sort_by(|a, b| b.timestamp.cmp(&a.timestamp).then(a.offset.cmp(&b.offset)));

    if resolved_result.is_empty() && total_expected > 0 && !has_filter {
        let err_msg = last_error.unwrap_or_else(|| "未知读取原因".to_string());
        let mut msg = format!(
            "读取日志未获取到记录：目标区间共 {} 条日志记录（当前保留位点起止范围内），但本次未读到任何数据。\n最近错误: {err_msg}",
            total_expected
        );
        if err_msg.contains("Group") || err_msg.contains("group") {
            msg.push_str("\n（当前客户端已禁用消费者组，若仍出现组相关报错请反馈日志）");
        }
        return Err(msg);
    }

    Ok(resolved_result)
}


fn cstr_or_empty(p: *const c_char) -> String {
    if p.is_null() {
        return String::new();
    }
    unsafe { CStr::from_ptr(p).to_string_lossy().to_string() }
}

fn payload_from_raw(ptr: *mut c_void, len: usize) -> (String, Option<String>) {
    if ptr.is_null() || len == 0 {
        return (String::new(), None);
    }
    let bytes = unsafe { std::slice::from_raw_parts(ptr as *const u8, len) };
    match std::str::from_utf8(bytes) {
        Ok(s) => (s.to_string(), None),
        Err(_) => (String::from_utf8_lossy(bytes).to_string(), Some(BASE64.encode(bytes))),
    }
}

fn key_str_from_raw(ptr: *mut c_void, len: usize) -> (Option<String>, Option<String>) {
    if ptr.is_null() {
        return (None, None);
    }
    let (v, b64) = payload_from_raw(ptr, len);
    (Some(v), b64)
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

#[cfg(test)]
mod range_tests {
    use super::{compute_partition_range, FetchMessagesOptions};

    fn opts(offset: Option<&str>, end: Option<&str>) -> FetchMessagesOptions {
        FetchMessagesOptions {
            topic: "t".into(),
            partition: None,
            offset: offset.map(|s| s.to_string()),
            from_beginning: None,
            limit: Some(50),
            offset_end: end.map(|s| s.to_string()),
            key_filter: None,
            value_filter: None,
            regex_filter: None,
            start_timestamp: None,
            read_committed: None,
        }
    }

    #[test]
    fn latest_n_defaults_to_tail_of_log() {
        let r = compute_partition_range(0, 100, 500, &opts(None, None), 50, false, false);
        assert_eq!((r.start, r.end), (450, 500));
    }

    #[test]
    fn from_beginning_uses_log_start_offset() {
        let r = compute_partition_range(0, 100, 500, &opts(None, None), 50, true, false);
        assert_eq!((r.start, r.end), (100, 500));
    }

    #[test]
    fn negative_and_huge_offsets_clamped_without_overflow() {
        let r = compute_partition_range(0, 100, 500, &opts(Some("-999999999"), None), 50, false, false);
        assert_eq!((r.start, r.end), (100, 500));
        let r2 = compute_partition_range(0, 100, 500, &opts(Some("999999"), None), 50, false, false);
        assert_eq!(r2.start, r2.end);
        let r3 = compute_partition_range(0, 100, 500, &opts(None, None), i64::MAX, false, false);
        assert_eq!((r3.start, r3.end), (100, 500));
    }

    #[test]
    fn empty_log_range_is_empty() {
        let r = compute_partition_range(0, 2222, 2222, &opts(None, None), 50, false, false);
        assert_eq!(r.start, r.end);
    }
}
