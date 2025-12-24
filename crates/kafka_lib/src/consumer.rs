use rdkafka::{
    ClientConfig,
    consumer::{Consumer, StreamConsumer},
};
use std::time::Duration;

use crate::consumer_config::ConsumerConfig;

/// A Kafka consumer wrapper that provides async message consumption capabilities.
pub struct KafkaConsumer {
    consumer: StreamConsumer,
}

impl KafkaConsumer {
    /// Creates a new KafkaConsumer with the specified configuration.
    ///
    /// # Arguments
    /// * `cfg` - Consumer configuration containing all Kafka settings
    ///
    /// # Panics
    /// Panics if the Kafka consumer cannot be created (e.g., invalid configuration)
    pub fn new(cfg: &ConsumerConfig) -> Result<Self, rdkafka::error::KafkaError> {
        let mut kafka_cfg = ClientConfig::new();

        // Required: Bootstrap servers and group ID
        kafka_cfg.set("bootstrap.servers", &cfg.bootstrap_servers);
        kafka_cfg.set("group.id", &cfg.group_id);

        // ============ Basic Consumer Settings ============
        if let Some(client_id) = &cfg.client_id {
            kafka_cfg.set("client.id", client_id);
        }

        // ============ Offset Management ============
        if let Some(enable_auto_commit) = cfg.enable_auto_commit {
            kafka_cfg.set("enable.auto.commit", enable_auto_commit.to_string());
        }

        if let Some(auto_commit_interval_ms) = cfg.auto_commit_interval_ms {
            kafka_cfg.set(
                "auto.commit.interval.ms",
                auto_commit_interval_ms.to_string(),
            );
        }

        if let Some(auto_offset_reset) = &cfg.auto_offset_reset {
            kafka_cfg.set("auto.offset.reset", auto_offset_reset.as_str());
        }

        if let Some(enable_auto_offset_store) = cfg.enable_auto_offset_store {
            kafka_cfg.set(
                "enable.auto.offset.store",
                enable_auto_offset_store.to_string(),
            );
        }

        // ============ Polling & Fetching ============
        if let Some(max_poll_records) = cfg.max_poll_records {
            kafka_cfg.set("max.poll.records", max_poll_records.to_string());
        }

        if let Some(max_poll_interval_ms) = cfg.max_poll_interval_ms {
            kafka_cfg.set("max.poll.interval.ms", max_poll_interval_ms.to_string());
        }

        if let Some(fetch_min_bytes) = cfg.fetch_min_bytes {
            kafka_cfg.set("fetch.min.bytes", fetch_min_bytes.to_string());
        }

        if let Some(fetch_max_bytes) = cfg.fetch_max_bytes {
            kafka_cfg.set("fetch.max.bytes", fetch_max_bytes.to_string());
        }

        if let Some(max_partition_fetch_bytes) = cfg.max_partition_fetch_bytes {
            kafka_cfg.set(
                "max.partition.fetch.bytes",
                max_partition_fetch_bytes.to_string(),
            );
        }

        if let Some(fetch_wait_max_ms) = cfg.fetch_wait_max_ms {
            kafka_cfg.set("fetch.wait.max.ms", fetch_wait_max_ms.to_string());
        }

        // ============ Session & Heartbeat ============
        if let Some(session_timeout_ms) = cfg.session_timeout_ms {
            kafka_cfg.set("session.timeout.ms", session_timeout_ms.to_string());
        }

        if let Some(heartbeat_interval_ms) = cfg.heartbeat_interval_ms {
            kafka_cfg.set("heartbeat.interval.ms", heartbeat_interval_ms.to_string());
        }

        // ============ Rebalancing ============
        if let Some(partition_assignment_strategy) = &cfg.partition_assignment_strategy {
            kafka_cfg.set(
                "partition.assignment.strategy",
                partition_assignment_strategy,
            );
        }

        if let Some(rebalance_timeout_ms) = cfg.rebalance_timeout_ms {
            kafka_cfg.set("rebalance.timeout.ms", rebalance_timeout_ms.to_string());
        }

        // ============ Transactional ============
        if let Some(isolation_level) = &cfg.isolation_level {
            kafka_cfg.set("isolation.level", isolation_level.as_str());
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

        // ============ Connection & Network ============
        if let Some(metadata_max_age_ms) = cfg.metadata_max_age_ms {
            kafka_cfg.set("metadata.max.age.ms", metadata_max_age_ms.to_string());
        }

        if let Some(socket_connection_setup_timeout_ms) = cfg.socket_connection_setup_timeout_ms {
            kafka_cfg.set(
                "socket.connection.setup.timeout.ms",
                socket_connection_setup_timeout_ms.to_string(),
            );
        }

        if let Some(socket_keepalive_enable) = cfg.socket_keepalive_enable {
            kafka_cfg.set(
                "socket.keepalive.enable",
                socket_keepalive_enable.to_string(),
            );
        }

        if let Some(retry_backoff_ms) = cfg.retry_backoff_ms {
            kafka_cfg.set("retry.backoff.ms", retry_backoff_ms.to_string());
        }

        if let Some(request_timeout_ms) = cfg.request_timeout_ms {
            kafka_cfg.set("request.timeout.ms", request_timeout_ms.to_string());
        }

        // ============ Queuing ============
        if let Some(queued_min_messages) = cfg.queued_min_messages {
            kafka_cfg.set("queued.min.messages", queued_min_messages.to_string());
        }

        if let Some(queued_max_messages_kbytes) = cfg.queued_max_messages_kbytes {
            kafka_cfg.set(
                "queued.max.messages.kbytes",
                queued_max_messages_kbytes.to_string(),
            );
        }

        // ============ Misc ============
        if let Some(allow_auto_create_topics) = cfg.allow_auto_create_topics {
            kafka_cfg.set(
                "allow.auto.create.topics",
                allow_auto_create_topics.to_string(),
            );
        }

        if let Some(check_crcs) = cfg.check_crcs {
            kafka_cfg.set("check.crcs", check_crcs.to_string());
        }

        if let Some(instance_id) = &cfg.instance_id {
            kafka_cfg.set("group.instance.id", instance_id);
        }

        // Create the consumer
        let consumer: StreamConsumer = kafka_cfg.create()?;

        Ok(Self { consumer })
    }

    /// Returns a reference to the underlying StreamConsumer.
    pub fn inner(&self) -> &StreamConsumer {
        &self.consumer
    }

    /// Subscribes to a list of topics.
    ///
    /// # Arguments
    /// * `topics` - A slice of topic names to subscribe to
    ///
    /// # Returns
    /// * `Ok(())` - If subscription was successful
    /// * `Err(error)` - If subscription failed
    pub fn subscribe(&self, topics: &[&str]) -> Result<(), rdkafka::error::KafkaError> {
        self.consumer.subscribe(topics)
    }

    /// Unsubscribes from all currently subscribed topics.
    pub fn unsubscribe(&self) {
        self.consumer.unsubscribe();
    }

    /// Receives a single message from subscribed topics.
    ///
    /// # Arguments
    /// * `timeout` - Maximum time to wait for a message
    ///
    /// # Returns
    /// * `Ok(message)` - A borrowed message if available
    /// * `Err(error)` - If no message is available or an error occurred (including timeout)
    pub async fn recv(
        &self,
        timeout: Duration,
    ) -> Result<rdkafka::message::BorrowedMessage<'_>, rdkafka::error::KafkaError> {
        match tokio::time::timeout(timeout, self.consumer.recv()).await {
            Ok(result) => result,
            Err(_) => Err(rdkafka::error::KafkaError::NoMessageReceived),
        }
    }

    /// Manually commits offsets for the current assignment.
    ///
    /// # Returns
    /// * `Ok(())` - If commit was successful
    /// * `Err(error)` - If commit failed
    pub fn commit(&self) -> Result<(), rdkafka::error::KafkaError> {
        self.consumer
            .commit_consumer_state(rdkafka::consumer::CommitMode::Sync)
    }

    /// Manually commits a specific message's offset.
    ///
    /// # Arguments
    /// * `message` - The message whose offset should be committed
    ///
    /// # Returns
    /// * `Ok(())` - If commit was successful
    /// * `Err(error)` - If commit failed
    pub fn commit_message(
        &self,
        message: &rdkafka::message::BorrowedMessage,
    ) -> Result<(), rdkafka::error::KafkaError> {
        self.consumer
            .commit_message(message, rdkafka::consumer::CommitMode::Sync)
    }

    /// Seeks to a specific offset for a given topic partition.
    ///
    /// # Arguments
    /// * `topic` - The topic name
    /// * `partition` - The partition number
    /// * `offset` - The offset to seek to
    /// * `timeout` - Maximum time to wait for the seek operation
    ///
    /// # Returns
    /// * `Ok(())` - If seek was successful
    /// * `Err(error)` - If seek failed
    pub fn seek(
        &self,
        topic: &str,
        partition: i32,
        offset: i64,
        timeout: Duration,
    ) -> Result<(), rdkafka::error::KafkaError> {
        use rdkafka::Offset;
        self.consumer
            .seek(topic, partition, Offset::Offset(offset), timeout)
    }

    /// Stores the offset for a message to be committed later.
    ///
    /// # Arguments
    /// * `message` - The message whose offset should be stored
    ///
    /// # Returns
    /// * `Ok(())` - If store was successful
    /// * `Err(error)` - If store failed
    pub fn store_offset(
        &self,
        message: &rdkafka::message::BorrowedMessage,
    ) -> Result<(), rdkafka::error::KafkaError> {
        self.consumer.store_offset_from_message(message)
    }

    /// Gets the current assignment of partitions for this consumer.
    ///
    /// # Returns
    /// * `Ok(partitions)` - The current assignment
    /// * `Err(error)` - If retrieval failed
    pub fn assignment(&self) -> Result<rdkafka::TopicPartitionList, rdkafka::error::KafkaError> {
        self.consumer.assignment()
    }

    /// Gets the current subscription of topics for this consumer.
    ///
    /// # Returns
    /// * `Ok(topics)` - The current subscription
    /// * `Err(error)` - If retrieval failed
    pub fn subscription(&self) -> Result<rdkafka::TopicPartitionList, rdkafka::error::KafkaError> {
        self.consumer.subscription()
    }

    /// Gets the committed offsets for the specified topic partitions.
    ///
    /// # Arguments
    /// * `partitions` - The topic partitions to query
    /// * `timeout` - Maximum time to wait for the operation
    ///
    /// # Returns
    /// * `Ok(partitions_with_offsets)` - The partitions with their committed offsets
    /// * `Err(error)` - If retrieval failed
    pub fn committed_offsets(
        &self,
        partitions: &rdkafka::TopicPartitionList,
        timeout: Duration,
    ) -> Result<rdkafka::TopicPartitionList, rdkafka::error::KafkaError> {
        self.consumer.committed_offsets(partitions.clone(), timeout)
    }

    /// Gets the current position (next offset to read) for the specified topic partitions.
    ///
    /// # Arguments
    /// * `partitions` - The topic partitions to query
    ///
    /// # Returns
    /// * `Ok(partitions_with_positions)` - The partitions with their positions
    /// * `Err(error)` - If retrieval failed
    pub fn position(&self) -> Result<rdkafka::TopicPartitionList, rdkafka::error::KafkaError> {
        self.consumer.position()
    }

    /// Pauses consumption from the specified topic partitions.
    ///
    /// # Arguments
    /// * `partitions` - The topic partitions to pause
    ///
    /// # Returns
    /// * `Ok(())` - If pause was successful
    /// * `Err(error)` - If pause failed
    pub fn pause(
        &self,
        partitions: &rdkafka::TopicPartitionList,
    ) -> Result<(), rdkafka::error::KafkaError> {
        self.consumer.pause(partitions)
    }

    /// Resumes consumption from the specified topic partitions.
    ///
    /// # Arguments
    /// * `partitions` - The topic partitions to resume
    ///
    /// # Returns
    /// * `Ok(())` - If resume was successful
    /// * `Err(error)` - If resume failed
    pub fn resume(
        &self,
        partitions: &rdkafka::TopicPartitionList,
    ) -> Result<(), rdkafka::error::KafkaError> {
        self.consumer.resume(partitions)
    }
}
