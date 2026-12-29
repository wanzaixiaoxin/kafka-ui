use std::collections::HashMap;
use std::fs::File;
use std::io::{BufRead, BufReader, BufWriter, Write};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use rdkafka::client::DefaultClientContext;
use rdkafka::producer::{FutureProducer, FutureRecord};
use serde::{Deserialize, Serialize};
use tokio::sync::broadcast;
use tracing::{info, warn};

use crate::kafka::consumer_service::ConsumedMessage;
use crate::store::connection_store::ConnectionRecord;
use crate::CoreEvent;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ExportOptions {
    pub topic: String,
    pub partition: Option<i32>,
    pub offset_start: Option<String>,
    pub offset_end: Option<String>,
    pub max_count: u32,
    pub format: String,
    pub save_path: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ImportOptions {
    pub topic: String,
    pub file_path: String,
    pub format: String,
    pub key_field: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ImportExportProgress {
    pub status: String,
    pub current: u64,
    pub total: u64,
    pub percent: f64,
    pub error: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error_count: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub success_count: Option<u64>,
}

enum OutputWriter {
    Jsonl(BufWriter<File>),
    Csv(csv::Writer<File>),
}

impl OutputWriter {
    fn write_jsonl(&mut self, cm: &ConsumedMessage) -> Result<(), String> {
        if let OutputWriter::Jsonl(ref mut w) = self {
            let line = serde_json::to_string(cm).map_err(|e| e.to_string())?;
            return writeln!(w, "{}", line).map_err(|e| e.to_string());
        }
        Ok(())
    }

    fn write_csv(&mut self, cm: &ConsumedMessage) -> Result<(), String> {
        if let OutputWriter::Csv(ref mut w) = self {
            w.write_record([
                &cm.topic,
                &cm.partition.to_string(),
                &cm.offset,
                cm.key.as_deref().unwrap_or(""),
                &cm.value,
                &cm.timestamp.to_string(),
                &cm.headers.as_ref()
                    .map(|h| serde_json::to_string(h).unwrap_or_default())
                    .unwrap_or_default(),
            ])
            .map_err(|e| format!("CSV 写入失败: {e}"))?;
        }
        Ok(())
    }

    fn flush(&mut self) -> Result<(), String> {
        match self {
            OutputWriter::Jsonl(w) => w.flush().map_err(|e| e.to_string()),
            OutputWriter::Csv(w) => w.flush().map_err(|e| e.to_string()),
        }
    }
}

pub fn write_export_file(
    events_tx: &broadcast::Sender<CoreEvent>,
    messages: &[ConsumedMessage],
    format: &str,
    save_path: &str,
    _topic: &str,
    cancel: Arc<AtomicBool>,
) -> Result<u64, String> {
    let total = messages.len() as u64;
    info!("[export] 写入文件: {} 条消息, format={}, path={}", total, format, save_path);

    let file = File::create(save_path).map_err(|e| format!("无法创建文件 {}: {e}", save_path))?;
    let mut writer = match format {
        "csv" => OutputWriter::Csv(csv::WriterBuilder::new().has_headers(true).from_writer(file)),
        _ => OutputWriter::Jsonl(BufWriter::new(file)),
    };

    let mut written = 0u64;
    for (i, msg) in messages.iter().enumerate() {
        if cancel.load(Ordering::Relaxed) {
            writer.flush()?;
            let _ = events_tx.send(CoreEvent::ExportProgress(ImportExportProgress {
                status: "cancelled".into(),
                current: written,
                total,
                percent: if total > 0 { written as f64 / total as f64 * 100.0 } else { 0.0 },
                error: None,
                error_count: None,
                success_count: None,
            }));
            return Ok(written);
        }
        match format {
            "csv" => writer.write_csv(msg)?,
            _ => writer.write_jsonl(msg)?,
        }
        written += 1;

        if i % 200 == 0 || written == total {
            let percent = (written as f64 / total.max(1) as f64 * 100.0).min(100.0);
            let _ = events_tx.send(CoreEvent::ExportProgress(ImportExportProgress {
                status: "running".into(),
                current: written,
                total,
                percent,
                error: None,
                error_count: None,
                success_count: None,
            }));
        }
    }

    writer.flush()?;
    Ok(written)
}

pub fn import_messages(
    events_tx: &broadcast::Sender<CoreEvent>,
    _conn: &ConnectionRecord,
    producer: &FutureProducer<DefaultClientContext>,
    opts: &ImportOptions,
    cancel: Arc<AtomicBool>,
) -> Result<(), String> {
    let topic = &opts.topic;
    let format = opts.format.as_str();
    let file_path = &opts.file_path;

    info!("[import] 开始导入 topic='{}', format={}, path={}", topic, format, file_path);

    let mut current: u64 = 0;
    let mut success: u64 = 0;
    let mut errors: u64 = 0;
    let mut cancelled = false;
    let mut last_progress = std::time::Instant::now();

    let mut process_line = |parsed: Result<crate::kafka::producer_service::KafkaMessage, String>| {
        current += 1;
        match parsed {
            Ok(msg) => match send_with_retry(producer, &msg) {
                Ok(_) => success += 1,
                Err(e) => {
                    errors += 1;
                    warn!("[import] 第 {} 行发送失败: {}", current, e);
                }
            },
            Err(e) => {
                errors += 1;
                warn!("[import] 第 {} 行解析失败: {}", current, e);
            }
        }
        let now = std::time::Instant::now();
        if current % 50 == 0 || now.duration_since(last_progress) > Duration::from_millis(300) {
            last_progress = now;
            let _ = events_tx.send(CoreEvent::ImportProgress(ImportExportProgress {
                status: "running".into(),
                current,
                total: current,
                percent: 100.0,
                error: None,
                error_count: Some(errors),
                success_count: Some(success),
            }));
        }
    };

    if format == "csv" {
        let mut rdr = csv::ReaderBuilder::new()
            .has_headers(true)
            .from_reader(BufReader::new(
                File::open(file_path).map_err(|e| format!("无法打开 CSV 文件 {}: {e}", file_path))?,
            ));
        let csv_headers: Vec<String> = rdr
            .headers()
            .map_err(|e| format!("CSV 表头解析失败: {e}"))?
            .iter()
            .map(|s| s.to_string())
            .collect();

        for result in rdr.records() {
            if cancel.load(Ordering::Relaxed) {
                cancelled = true;
                break;
            }
            match result {
                Ok(record) => {
                    process_line(parse_csv_to_kafka_message(&record, &csv_headers, topic, opts.key_field.as_deref()))
                }
                Err(e) => process_line(Err(format!("CSV 读取失败: {e}"))),
            }
        }
    } else {
        let file = File::open(file_path).map_err(|e| format!("无法打开文件 {}: {e}", file_path))?;
        for line_result in BufReader::new(file).lines() {
            if cancel.load(Ordering::Relaxed) {
                cancelled = true;
                break;
            }
            match line_result {
                Ok(line) => {
                    if line.trim().is_empty() { continue; }
                    process_line(parse_jsonl_to_kafka_message(&line, topic));
                }
                Err(e) => process_line(Err(format!("读取失败: {e}"))),
            }
        }
    }

    let _ = events_tx.send(CoreEvent::ImportProgress(ImportExportProgress {
        status: if cancelled { "cancelled".into() } else { "completed".into() },
        current,
        total: current,
        percent: 100.0,
        error: None,
        error_count: Some(errors),
        success_count: Some(success),
    }));

    Ok(())
}

fn send_with_retry(
    producer: &FutureProducer<DefaultClientContext>,
    msg: &crate::kafka::producer_service::KafkaMessage,
) -> Result<(), String> {
    use rdkafka::util::Timeout;
    for attempt in 0..3 {
        let mut record = FutureRecord::to(&msg.topic).payload(&msg.value);
        if let Some(ref k) = msg.key {
            record = record.key(k);
        }
        if let Some(p) = msg.partition {
            record = record.partition(p);
        }
        match futures::executor::block_on(producer.send(record, Timeout::After(Duration::from_secs(5)))) {
            Ok(_) => return Ok(()),
            Err((e, _original)) if attempt < 2 => {
                std::thread::sleep(Duration::from_millis(500));
                warn!("[import] 发送重试 {}/3: {}", attempt + 1, e);
            }
            Err((e, _)) => return Err(format!("发送失败: {e}")),
        }
    }
    Err("发送失败: 超出重试次数".into())
}

fn parse_jsonl_to_kafka_message(line: &str, default_topic: &str) -> Result<crate::kafka::producer_service::KafkaMessage, String> {
    let v: serde_json::Value = serde_json::from_str(line).map_err(|e| format!("JSON 解析失败: {e}"))?;
    let value = v.get("value").and_then(|v| v.as_str()).map(|s| s.to_string()).unwrap_or_else(|| v.to_string());
    let key = v.get("key").and_then(|k| k.as_str()).map(|s| s.to_string());
    let headers = v.get("headers").and_then(|h| serde_json::from_value::<HashMap<String, String>>(h.clone()).ok());
    Ok(crate::kafka::producer_service::KafkaMessage {
        topic: default_topic.to_string(),
        key,
        value,
        partition: None,
        headers,
        key_base64: v.get("keyBase64").and_then(|k| k.as_str()).map(|s| s.to_string()),
        value_base64: v.get("valueBase64").and_then(|k| k.as_str()).map(|s| s.to_string()),
    })
}

fn parse_csv_to_kafka_message(
    record: &csv::StringRecord,
    headers: &[String],
    default_topic: &str,
    key_field: Option<&str>,
) -> Result<crate::kafka::producer_service::KafkaMessage, String> {
    let mut value = String::new();
    let mut key: Option<String> = None;
    let mut headers_map: Option<HashMap<String, String>> = None;

    for (i, h) in headers.iter().enumerate() {
        let field_val = record.get(i).unwrap_or("").to_string();
        match h.as_str() {
            "value" => value = field_val,
            "key" => key = if field_val.is_empty() { None } else { Some(field_val) },
            "headers" => {
                if !field_val.is_empty() {
                    headers_map = serde_json::from_str::<HashMap<String, String>>(&field_val).ok();
                }
            }
            _ => {}
        }
    }

    if let Some(kf) = key_field {
        if let Some(idx) = headers.iter().position(|h| h == kf) {
            key = record.get(idx).map(|s| s.to_string());
        }
    }

    if value.is_empty() {
        return Err("缺少 value 字段".into());
    }

    Ok(crate::kafka::producer_service::KafkaMessage {
        topic: default_topic.to_string(),
        key,
        value,
        partition: None,
        headers: headers_map,
        key_base64: None,
        value_base64: None,
    })
}
