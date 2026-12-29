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
    tag: &str,
    cancel: Arc<AtomicBool>,
) -> Result<u64, String> {
    let total = messages.len() as u64;
    info!(count = total, format = %format, path = %save_path, "Writing export file");

    let file = File::create(save_path).map_err(|e| format!("无法创建文件 {}: {e}", save_path))?;
    let mut writer = match format {
        "csv" => OutputWriter::Csv(csv::WriterBuilder::new().has_headers(true).from_writer(file)),
        _ => OutputWriter::Jsonl(BufWriter::new(file)),
    };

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
