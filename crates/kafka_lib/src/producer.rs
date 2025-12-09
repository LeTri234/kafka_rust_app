use rdkafka::{
    ClientConfig,
    message::OwnedHeaders,
    producer::{FutureProducer, FutureRecord},
};
use std::time::Duration;

use crate::producer_config::ProducerConfig;

/// A Kafka producer wrapper that provides async message publishing capabilities.
#[derive(Clone)]
pub struct KafkaProducer {
    producer: FutureProducer,
}

impl KafkaProducer {
    /// Creates a new KafkaProducer with the specified configuration.
    ///
    /// # Arguments
    /// * `cfg` - Producer configuration containing all Kafka settings
    ///
    /// # Panics
    /// Panics if the Kafka producer cannot be created (e.g., invalid configuration)
    pub fn new(cfg: &ProducerConfig) -> Result<Self, rdkafka::error::KafkaError> {
        let mut kafka_cfg = ClientConfig::new();

        // Required: Bootstrap servers
        kafka_cfg.set("bootstrap.servers", &cfg.bootstrap_servers);

        // ============ Basic Producer Settings ============
        if let Some(acks) = &cfg.acks {
            kafka_cfg.set("acks", acks);
        }

        if let Some(client_id) = &cfg.client_id {
            kafka_cfg.set("client.id", client_id);
        }

        // ============ Batching & Performance ============
        if let Some(linger_ms) = cfg.linger_ms {
            kafka_cfg.set("linger.ms", linger_ms.to_string());
        }

        if let Some(batch_size) = cfg.batch_size {
            kafka_cfg.set("batch.size", batch_size.to_string());
        }

        if let Some(compression_type) = &cfg.compression_type {
            kafka_cfg.set("compression.type", compression_type.as_str());
        }

        if let Some(buffer_memory) = cfg.buffer_memory {
            kafka_cfg.set(
                "queue.buffering.max.kbytes",
                (buffer_memory / 1024).to_string(),
            );
        }

        if let Some(max_request_size) = cfg.max_request_size {
            kafka_cfg.set("message.max.bytes", max_request_size.to_string());
        }

        // ============ Reliability & Delivery ============
        if let Some(enable_idempotence) = cfg.enable_idempotence {
            kafka_cfg.set("enable.idempotence", enable_idempotence.to_string());
        }

        if let Some(max_in_flight) = cfg.max_in_flight {
            kafka_cfg.set(
                "max.in.flight.requests.per.connection",
                max_in_flight.to_string(),
            );
        }

        if let Some(retries) = cfg.retries {
            kafka_cfg.set("retries", retries.to_string());
        }

        if let Some(retry_backoff_ms) = cfg.retry_backoff_ms {
            kafka_cfg.set("retry.backoff.ms", retry_backoff_ms.to_string());
        }

        if let Some(delivery_timeout_ms) = cfg.delivery_timeout_ms {
            kafka_cfg.set("delivery.timeout.ms", delivery_timeout_ms.to_string());
        }

        // ============ Timeouts ============
        if let Some(timeout_ms) = cfg.timeout_ms {
            kafka_cfg.set("request.timeout.ms", timeout_ms.to_string());
        }

        if let Some(metadata_max_age_ms) = cfg.metadata_max_age_ms {
            kafka_cfg.set("metadata.max.age.ms", metadata_max_age_ms.to_string());
        }

        // ============ Security Protocol ============
        if let Some(security_protocol) = &cfg.security_protocol {
            kafka_cfg.set("security.protocol", security_protocol);
        }

        // ============ SASL Authentication ============
        if let Some(sasl_mechanism) = &cfg.sasl_mechanism {
            kafka_cfg.set("sasl.mechanism", sasl_mechanism);
        }

        if let Some(sasl_username) = &cfg.sasl_username {
            kafka_cfg.set("sasl.username", sasl_username);
        }

        if let Some(sasl_password) = &cfg.sasl_password {
            kafka_cfg.set("sasl.password", sasl_password);
        }

        // ============ SSL/TLS Configuration ============
        if let Some(ssl_ca_location) = &cfg.ssl_ca_location {
            kafka_cfg.set("ssl.ca.location", ssl_ca_location);
        }

        if let Some(ssl_certificate_location) = &cfg.ssl_certificate_location {
            kafka_cfg.set("ssl.certificate.location", ssl_certificate_location);
        }

        if let Some(ssl_key_location) = &cfg.ssl_key_location {
            kafka_cfg.set("ssl.key.location", ssl_key_location);
        }

        if let Some(ssl_key_password) = &cfg.ssl_key_password {
            kafka_cfg.set("ssl.key.password", ssl_key_password);
        }

        // ============ Socket & Connection ============
        if let Some(socket_keepalive_enable) = cfg.socket_keepalive_enable {
            kafka_cfg.set(
                "socket.keepalive.enable",
                socket_keepalive_enable.to_string(),
            );
        }

        // ============ Partitioner ============
        if let Some(partitioner) = &cfg.partitioner {
            kafka_cfg.set("partitioner", partitioner);
        }

        // Create the producer
        let producer = kafka_cfg.create::<FutureProducer>()?;

        Ok(Self { producer })
    }

    /// Returns a reference to the underlying FutureProducer.
    pub fn inner(&self) -> &FutureProducer {
        &self.producer
    }

    /// Sends a message to the specified topic.
    ///
    /// # Arguments
    /// * `topic` - The topic to send the message to
    /// * `key` - Optional message key for partitioning
    /// * `payload` - The message payload
    /// * `timeout` - Maximum time to wait for delivery confirmation
    ///
    /// # Returns
    /// * `Ok((partition, offset))` - The partition and offset where the message was stored
    /// * `Err(error)` - If the message could not be delivered
    pub async fn send(
        &self,
        topic: &str,
        key: Option<&str>,
        payload: &str,
        timeout: Duration,
    ) -> Result<(i32, i64), rdkafka::error::KafkaError> {
        let mut record = FutureRecord::to(topic).payload(payload);

        if let Some(k) = key {
            record = record.key(k);
        }

        match self.producer.send(record, timeout).await {
            Ok(delivery) => Ok((delivery.partition, delivery.offset)),
            Err((err, _)) => Err(err),
        }
    }

    /// Sends a message with bytes payload to the specified topic.
    ///
    /// # Arguments
    /// * `topic` - The topic to send the message to
    /// * `key` - Optional message key for partitioning
    /// * `payload` - The message payload as bytes
    /// * `timeout` - Maximum time to wait for delivery confirmation
    ///
    /// # Returns
    /// * `Ok((partition, offset))` - The partition and offset where the message was stored
    /// * `Err(error)` - If the message could not be delivered
    pub async fn send_bytes(
        &self,
        topic: &str,
        key: Option<&[u8]>,
        payload: &[u8],
        timeout: Duration,
    ) -> Result<(i32, i64), rdkafka::error::KafkaError> {
        let mut record = FutureRecord::to(topic).payload(payload);

        if let Some(k) = key {
            record = record.key(k);
        }

        match self.producer.send(record, timeout).await {
            Ok(delivery) => Ok((delivery.partition, delivery.offset)),
            Err((err, _)) => Err(err),
        }
    }

    /// Sends a message with headers to the specified topic.
    ///
    /// # Arguments
    /// * `topic` - The topic to send the message to
    /// * `key` - Optional message key for partitioning
    /// * `payload` - The message payload
    /// * `headers` - List of (key, value) header pairs
    /// * `timeout` - Maximum time to wait for delivery confirmation
    ///
    /// # Returns
    /// * `Ok((partition, offset))` - The partition and offset where the message was stored
    /// * `Err(error)` - If the message could not be delivered
    pub async fn send_with_headers(
        &self,
        topic: &str,
        key: Option<&str>,
        payload: &str,
        headers: Vec<(&str, &str)>,
        timeout: Duration,
    ) -> Result<(i32, i64), rdkafka::error::KafkaError> {
        let mut owned_headers = OwnedHeaders::new();
        for (k, v) in headers {
            owned_headers = owned_headers.insert(rdkafka::message::Header {
                key: k,
                value: Some(v),
            });
        }

        let mut record = FutureRecord::to(topic)
            .payload(payload)
            .headers(owned_headers);

        if let Some(k) = key {
            record = record.key(k);
        }

        match self.producer.send(record, timeout).await {
            Ok(delivery) => Ok((delivery.partition, delivery.offset)),
            Err((err, _)) => Err(err),
        }
    }

    /// Sends a message to a specific partition.
    ///
    /// # Arguments
    /// * `topic` - The topic to send the message to
    /// * `partition` - The partition number to send to
    /// * `key` - Optional message key
    /// * `payload` - The message payload
    /// * `timeout` - Maximum time to wait for delivery confirmation
    ///
    /// # Returns
    /// * `Ok((partition, offset))` - The partition and offset where the message was stored
    /// * `Err(error)` - If the message could not be delivered
    pub async fn send_to_partition(
        &self,
        topic: &str,
        partition: i32,
        key: Option<&str>,
        payload: &str,
        timeout: Duration,
    ) -> Result<(i32, i64), rdkafka::error::KafkaError> {
        let mut record = FutureRecord::to(topic)
            .payload(payload)
            .partition(partition);

        if let Some(k) = key {
            record = record.key(k);
        }

        match self.producer.send(record, timeout).await {
            Ok(delivery) => Ok((delivery.partition, delivery.offset)),
            Err((err, _)) => Err(err),
        }
    }
}
