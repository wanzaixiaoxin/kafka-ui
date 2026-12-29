pub mod kafka;
pub mod logging;
pub mod security;
pub mod service;
pub mod store;

use kafka::consumer_service::ConsumedMessage;
use kafka::import_export_service::ImportExportProgress;
use logging::log_service::LogEntry;

#[derive(Debug, Clone)]
pub enum CoreEvent {
    ConnectionChanged(String),
    LiveMessage {
        consumer_id: String,
        message: ConsumedMessage,
    },
    LiveError {
        consumer_id: String,
        error: String,
    },
    ImportProgress(ImportExportProgress),
    ExportProgress(ImportExportProgress),
    Log(LogEntry),
}

pub fn default_data_dir() -> std::path::PathBuf {
    #[cfg(target_os = "windows")]
    {
        if let Ok(appdata) = std::env::var("APPDATA") {
            let dir = std::path::PathBuf::from(&appdata).join("kafka-client");
            let legacy = std::path::PathBuf::from(&appdata)
                .join("com.kafka-client.app")
                .join("data.json");
            if !dir.join("data.json").exists() && legacy.exists() {
                let _ = std::fs::create_dir_all(&dir);
                let _ = std::fs::copy(&legacy, dir.join("data.json"));
            }
            return dir;
        }
    }
    std::env::current_dir()
        .unwrap_or_else(|_| std::path::PathBuf::from("."))
        .join("kafka-client-data")
}
