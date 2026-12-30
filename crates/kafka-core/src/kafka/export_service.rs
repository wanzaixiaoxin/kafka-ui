use std::fs::File;
use std::io::{BufWriter, Write};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use tokio::sync::broadcast;
use tracing::info;

use crate::kafka::consumer_service::ConsumedMessage;
use crate::CoreEvent;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ExportOptions {
    pub topic: String,
    pub partition: Option<i32>,
    pub offset_start: Option<String>,
    pub offset_end: Option<String>,
    pub max_count: u32,
    #[serde(default, rename = "fromBeginning")]
    pub from_beginning: Option<bool>,
    pub format: String,
    pub save_path: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExportProgress {
    pub tag: String,
    pub status: String,
    pub current: u64,
    pub total: u64,
    pub percent: f64,
    pub error: Option<String>,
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
                cm.topic.as_str(),
                &cm.partition.to_string(),
                &cm.offset,
                cm.key.as_deref().unwrap_or(""),
                cm.value.as_str(),
                &cm.timestamp.to_string(),
                &cm.headers.as_ref()
                    .map(|h| serde_json::to_string(h).unwrap_or_default())
                    .unwrap_or_default(),
                cm.value_base64.as_deref().unwrap_or(""),
                cm.key_base64.as_deref().unwrap_or(""),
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
    tag: &str,
    cancel: Arc<AtomicBool>,
) -> Result<u64, String> {
    let total = messages.len() as u64;
    info!(count = total, format = %format, path = %save_path, "Writing export file");

    if format != "csv" && format != "jsonl" {
        return Err(format!("不支持的导出格式: {format}"));
    }
    let file = File::create(save_path).map_err(|e| format!("无法创建文件 {}: {e}", save_path))?;
    let mut writer = match format {
        "csv" => OutputWriter::Csv(csv::WriterBuilder::new().has_headers(true).from_writer(file)),
        _ => OutputWriter::Jsonl(BufWriter::new(file)),
    };
    if let OutputWriter::Csv(ref mut w) = writer {
        w.write_record(["topic", "partition", "offset", "key", "value", "timestamp", "headers", "value_base64", "key_base64"])
            .map_err(|e| format!("CSV 表头写入失败: {e}"))?;
    }

    let mut written = 0u64;
    for (i, msg) in messages.iter().enumerate() {
        if cancel.load(Ordering::Relaxed) {
            writer.flush()?;
            let _ = events_tx.send(CoreEvent::ExportProgress(ExportProgress {
                tag: tag.to_string(),
                status: "cancelled".into(),
                current: written,
                total,
                percent: if total > 0 { written as f64 / total as f64 * 100.0 } else { 0.0 },
                error: None,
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
            let _ = events_tx.send(CoreEvent::ExportProgress(ExportProgress {
                tag: tag.to_string(),
                status: "running".into(),
                current: written,
                total,
                percent,
                error: None,
            }));
        }
    }

    writer.flush()?;
    Ok(written)
}


#[cfg(test)]
mod tests {
    use super::{write_export_file, ConsumedMessage};
    use std::collections::HashMap;
    use std::sync::atomic::AtomicBool;
    use std::sync::Arc;

    fn msg(offset: i64) -> ConsumedMessage {
        ConsumedMessage {
            topic: "t".into(),
            partition: 0,
            offset: offset.to_string(),
            key: Some("k".into()),
            value: format!("{{\"id\":{offset}}}"),
            headers: Some(HashMap::new()),
            timestamp: 1700000000000 + offset,
            key_base64: None,
            value_base64: None,
        }
    }

    #[test]
    fn jsonl_export_writes_exact_row_count() {
        let dir = std::env::temp_dir().join(format!("kexp-test-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("out.jsonl");
        let (tx, _rx) = tokio::sync::broadcast::channel(16);
        let msgs = vec![msg(1), msg(2), msg(3)];
        let n = write_export_file(&tx, &msgs, "jsonl", path.to_str().unwrap(), "t", Arc::new(AtomicBool::new(false))).unwrap();
        assert_eq!(n, 3);
        let content = std::fs::read_to_string(&path).unwrap();
        assert_eq!(content.lines().count(), 3);
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn csv_export_writes_header_and_rows() {
        let dir = std::env::temp_dir().join(format!("kexp-csv-test-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("out.csv");
        let (tx, _rx) = tokio::sync::broadcast::channel(16);
        let msgs = vec![msg(10), msg(11)];
        let n = write_export_file(&tx, &msgs, "csv", path.to_str().unwrap(), "t", Arc::new(AtomicBool::new(false))).unwrap();
        assert_eq!(n, 2);
        let content = std::fs::read_to_string(&path).unwrap();
        assert_eq!(content.lines().count(), 3);
        std::fs::remove_dir_all(&dir).ok();
    }
}
