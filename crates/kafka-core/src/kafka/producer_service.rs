use base64::{engine::general_purpose::STANDARD as BASE64, Engine};
use rdkafka::client::DefaultClientContext;
use rdkafka::message::{Header, OwnedHeaders};
use rdkafka::producer::{FutureProducer, FutureRecord};
use rdkafka::util::Timeout;
use serde::{Deserialize, Serialize};
use std::time::Duration;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct KafkaMessage {
    pub topic: String,
    pub key: Option<String>,
    pub value: String,
    pub partition: Option<i32>,
    pub headers: Option<std::collections::HashMap<String, String>>,
    #[serde(default)]
    pub key_base64: Option<String>,
    #[serde(default)]
    pub value_base64: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SendResult {
    pub topic: String,
    pub partition: i32,
    pub offset: String,
    pub timestamp: i64,
}

pub async fn send_message(
    producer: &FutureProducer<DefaultClientContext>,
    msg: &KafkaMessage,
) -> Result<SendResult, String> {
    let key_bytes: Vec<u8> = match msg.key_base64.as_deref().filter(|s| !s.trim().is_empty()) {
        Some(b64) => BASE64.decode(b64.trim()).map_err(|e| format!("Key Base64 解码失败: {e}"))?,
        None => msg.key.as_deref().unwrap_or("").as_bytes().to_vec(),
    };
    let value_bytes: Vec<u8> = match msg.value_base64.as_deref().filter(|s| !s.trim().is_empty()) {
        Some(b64) => BASE64.decode(b64.trim()).map_err(|e| format!("Value Base64 解码失败: {e}"))?,
        None => msg.value.as_bytes().to_vec(),
    };

    let mut record = FutureRecord::to(&msg.topic).payload(value_bytes.as_slice());
    let has_key = msg.key.is_some() || msg.key_base64.as_deref().is_some_and(|s| !s.trim().is_empty());
    if has_key {
        record = record.key(key_bytes.as_slice());
    }

    if let Some(partition) = msg.partition {
        record = record.partition(partition);
    }

    if let Some(ref headers) = msg.headers {
        let mut owned_headers = OwnedHeaders::new();
        for (k, v) in headers {
            owned_headers = owned_headers.insert(Header {
                key: k.as_str(),
                value: Some(v.as_str()),
            });
        }
        record = record.headers(owned_headers);
    }

    let delivery = producer
        .send(record, Timeout::After(Duration::from_secs(15)))
        .await
        .map_err(|(e, _)| format!("Send failed: {e}"))?;

    Ok(SendResult {
        topic: msg.topic.clone(),
        partition: delivery.0,
        offset: delivery.1.to_string(),
        timestamp: chrono::Utc::now().timestamp_millis(),
    })
}
