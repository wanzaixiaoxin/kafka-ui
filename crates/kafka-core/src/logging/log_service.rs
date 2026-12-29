use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

use serde::Serialize;
use tokio::sync::broadcast;
use tracing::field::{Field, Visit};
use tracing::{Event, Subscriber};
use tracing_subscriber::layer::{Context, Layer};
use tracing_subscriber::prelude::*;
use uuid::Uuid;

use crate::CoreEvent;

#[derive(Debug, Clone, Serialize, serde::Deserialize)]
pub struct LogEntry {
    pub id: String,
    pub level: String,
    pub timestamp: i64,
    pub source: String,
    pub message: String,
    pub data: Option<String>,
    pub stack: Option<String>,
    pub origin: Option<String>,
}

const MAX_LOG_ENTRIES: usize = 5000;

#[derive(Clone)]
pub struct LogService {
    inner: Arc<Mutex<VecDeque<LogEntry>>>,
    events_tx: broadcast::Sender<CoreEvent>,
}

impl LogService {
    pub fn new(events_tx: broadcast::Sender<CoreEvent>) -> Self {
        Self {
            inner: Arc::new(Mutex::new(VecDeque::with_capacity(MAX_LOG_ENTRIES))),
            events_tx,
        }
    }

    pub fn log(&self, level: &str, source: &str, message: &str) {
        let entry = LogEntry {
            id: Uuid::new_v4().to_string(),
            level: level.to_ascii_lowercase(),
            timestamp: chrono::Local::now().timestamp_millis(),
            source: source.to_string(),
            message: message.to_string(),
            data: None,
            stack: None,
            origin: None,
        };
        if let Ok(mut buf) = self.inner.lock() {
            if buf.len() >= MAX_LOG_ENTRIES {
                buf.pop_front();
            }
            buf.push_back(entry.clone());
        }
        let _ = self.events_tx.send(CoreEvent::Log(entry));
    }

    pub fn get_logs(&self) -> Vec<LogEntry> {
        self.inner.lock().map(|b| b.iter().cloned().collect()).unwrap_or_default()
    }

    pub fn clear(&self) {
        if let Ok(mut buf) = self.inner.lock() {
            buf.clear();
        }
    }
}

struct MessageVisitor {
    message: String,
}

impl Visit for MessageVisitor {
    fn record_str(&mut self, field: &Field, value: &str) {
        if field.name() == "message" {
            self.message = value.to_string();
        }
    }

    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        if field.name() == "message" {
            self.message = format!("{value:?}");
        }
    }
}

struct LogLayer {
    service: LogService,
}

impl<S> Layer<S> for LogLayer
where
    S: Subscriber,
{
    fn on_event(&self, event: &Event<'_>, _ctx: Context<'_, S>) {
        let mut visitor = MessageVisitor { message: String::new() };
        event.record(&mut visitor);
        let meta = event.metadata();
        self.service.log(meta.level().as_str(), meta.target(), &visitor.message);
    }
}

pub fn init_tracing_with_logs() -> (LogService, broadcast::Sender<CoreEvent>) {
    let (tx, _) = broadcast::channel(8192);
    let service = LogService::new(tx.clone());
    let layer = LogLayer { service: service.clone() };
    let subscriber = tracing_subscriber::Registry::default().with(layer);
    let _ = tracing::subscriber::set_global_default(subscriber);
    (service, tx)
}

pub fn init_tracing_with_file(data_dir: &std::path::Path) -> (LogService, broadcast::Sender<CoreEvent>) {
    use tracing_subscriber::prelude::*;
    let (tx, _) = broadcast::channel(8192);
    let service = LogService::new(tx.clone());
    let layer = LogLayer { service: service.clone() };

    let log_path = data_dir.join("app.log");
    let file = std::fs::OpenOptions::new().create(true).append(true).open(log_path).ok();
    let shared = file.map(|f| Arc::new(Mutex::new(f)));

    #[derive(Clone)]
    struct FileMakeWriter(Option<Arc<Mutex<std::fs::File>>>);
    struct FileWriter(Arc<Mutex<std::fs::File>>);

    impl std::io::Write for FileWriter {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.lock().map_err(|_| std::io::Error::other("lock"))?.write(buf)
        }
        fn flush(&mut self) -> std::io::Result<()> {
            self.0.lock().map_err(|_| std::io::Error::other("lock"))?.flush()
        }
    }

    impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for FileMakeWriter {
        type Writer = FileWriter;
        fn make_writer(&'a self) -> Self::Writer {
            if let Some(ref arc) = self.0 {
                FileWriter(Arc::clone(arc))
            } else {
                let tmp = std::fs::OpenOptions::new().create(true).append(true).open(std::env::temp_dir().join("kafka-client-app.log")).unwrap();
                FileWriter(Arc::new(Mutex::new(tmp)))
            }
        }
    }

    let subscriber = tracing_subscriber::Registry::default().with(layer).with(
        tracing_subscriber::fmt::layer()
            .with_writer(FileMakeWriter(shared))
            .with_ansi(false)
            .with_target(false),
    );
    let _ = tracing::subscriber::set_global_default(subscriber);
    (service, tx)
}
