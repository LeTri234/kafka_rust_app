/// Offset reset strategy when no initial offset exists or offset is out of range.
#[derive(Debug, Clone)]
pub enum AutoOffsetReset {
    /// Start from the earliest available offset (beginning of topic)
    Earliest,
    /// Start from the latest offset (only new messages)
    Latest,
    /// Throw an error if no offset is found
    None,
}

impl AutoOffsetReset {
    /// Returns the Kafka configuration string value for this offset reset strategy.
    pub fn as_str(&self) -> &'static str {
        match self {
            AutoOffsetReset::Earliest => "earliest",
            AutoOffsetReset::Latest => "latest",
            AutoOffsetReset::None => "none",
        }
    }
}

/// Isolation level for reading messages (transactional semantics).
#[derive(Debug, Clone)]
pub enum IsolationLevel {
    /// Read all messages including uncommitted transactional messages
    ReadUncommitted,
    /// Only read committed transactional messages (exactly-once semantics)
    ReadCommitted,
}

impl IsolationLevel {
    /// Returns the Kafka configuration string value for this isolation level.
    pub fn as_str(&self) -> &'static str {
        match self {
            IsolationLevel::ReadUncommitted => "read_uncommitted",
            IsolationLevel::ReadCommitted => "read_committed",
        }
    }
}

/// Configuration for Kafka Consumer.
///
/// This struct contains all the necessary settings to configure a Kafka consumer,
/// including connection settings, consumer group management, offset handling, and security options.
#[derive(Debug, Clone)]
pub struct ConsumerConfig {
    /// Comma-separated list of broker addresses (e.g., "broker1:9092,broker2:9092")
    /// Required for establishing initial connection to the Kafka cluster.
    pub bootstrap_servers: String,

    /// Consumer group identifier.
    /// Consumers with the same group.id share partitions for parallel processing.
    /// Required for offset management and rebalancing.
    pub group_id: String,

    /// Identifier for this consumer instance, used in server-side logging and metrics.
    pub client_id: Option<String>,

    // ============ Offset Management ============
    /// Enable automatic offset commits.
    /// If false, you must manually commit offsets using consumer.commit().
    /// Default: true
    pub enable_auto_commit: Option<bool>,

    /// Frequency in milliseconds for auto-committing offsets.
    /// Only applies when enable_auto_commit is true.
    /// Default: 5000ms (5 seconds)
    pub auto_commit_interval_ms: Option<u64>,

    /// Strategy for resetting offset when no initial offset exists.
    /// - Earliest: Start from the beginning of the topic
    /// - Latest: Start from the end (only new messages)
    /// - None: Throw error if no offset found
    /// Default: Latest
    pub auto_offset_reset: Option<AutoOffsetReset>,

    /// Enable storing offsets automatically before message delivery.
    /// Default: true
    pub enable_auto_offset_store: Option<bool>,

    // ============ Polling & Fetching ============
    /// Maximum number of records returned in a single poll() call.
    /// Adjust based on your processing capacity.
    /// Default: 500
    pub max_poll_records: Option<u32>,

    /// Maximum time in milliseconds between poll() calls before consumer is considered dead.
    /// If processing takes longer than this, increase this value.
    /// Default: 300000ms (5 minutes)
    pub max_poll_interval_ms: Option<u64>,

    /// Minimum amount of data (in bytes) the broker should return for a fetch request.
    /// Higher values increase latency but improve throughput.
    /// Default: 1 byte
    pub fetch_min_bytes: Option<u64>,

    /// Maximum amount of data (in bytes) the broker should return per partition.
    /// Default: 1048576 (1 MB)
    pub fetch_max_bytes: Option<u64>,

    /// Maximum amount of data (in bytes) to fetch per partition.
    /// Default: 1048576 (1 MB)
    pub max_partition_fetch_bytes: Option<u64>,

    /// Maximum time in milliseconds the broker waits to satisfy fetch_min_bytes.
    /// Default: 500ms
    pub fetch_wait_max_ms: Option<u64>,

    // ============ Session & Heartbeat ============
    /// Timeout in milliseconds for detecting consumer failures using heartbeats.
    /// If no heartbeat is received within this period, consumer is removed from group.
    /// Default: 45000ms (45 seconds)
    pub session_timeout_ms: Option<u64>,

    /// Frequency in milliseconds of heartbeat messages to the group coordinator.
    /// Should be less than session_timeout_ms / 3.
    /// Default: 3000ms (3 seconds)
    pub heartbeat_interval_ms: Option<u64>,

    // ============ Rebalancing ============
    /// Partition assignment strategy.
    /// - "range": Assigns partitions on a per-topic basis
    /// - "roundrobin": Assigns partitions across all topics in round-robin
    /// - "sticky": Minimizes partition movement during rebalance
    /// - "cooperative-sticky": Cooperative rebalancing with sticky assignment
    pub partition_assignment_strategy: Option<String>,

    /// Maximum time in milliseconds allowed for rebalance operations.
    /// Default: 60000ms (1 minute)
    pub rebalance_timeout_ms: Option<u64>,

    // ============ Transactional ============
    /// Isolation level for reading transactional messages.
    /// - ReadUncommitted: Read all messages
    /// - ReadCommitted: Only read committed messages (use with transactions)
    /// Default: ReadUncommitted
    pub isolation_level: Option<IsolationLevel>,

    // ============ Security ============
    /// Protocol used to communicate with brokers.
    /// - "PLAINTEXT": No encryption (default)
    /// - "SSL": TLS encryption
    /// - "SASL_PLAINTEXT": SASL authentication without encryption
    /// - "SASL_SSL": SASL authentication with TLS encryption (recommended for production)
    pub security_protocol: Option<String>,

    /// SASL mechanism for authentication.
    /// - "PLAIN": Simple username/password (use with SSL)
    /// - "SCRAM-SHA-256": Salted Challenge Response Authentication
    /// - "SCRAM-SHA-512": Stronger SCRAM variant
    /// - "GSSAPI": Kerberos authentication
    /// - "OAUTHBEARER": OAuth 2.0 token-based authentication
    pub sasl_mechanism: Option<String>,

    /// Username for SASL authentication.
    pub sasl_username: Option<String>,

    /// Password for SASL authentication.
    pub sasl_password: Option<String>,

    /// Path to the CA certificate file for SSL/TLS verification.
    pub ssl_ca_location: Option<String>,

    /// Path to the client certificate file for mutual TLS (mTLS).
    pub ssl_certificate_location: Option<String>,

    /// Path to the client private key file for mutual TLS (mTLS).
    pub ssl_key_location: Option<String>,

    /// Password for the private key file.
    pub ssl_key_password: Option<String>,

    // ============ Connection & Network ============
    /// Time in milliseconds to wait for metadata (topic/partition info) from broker.
    /// Default: 60000ms (60 seconds)
    pub metadata_max_age_ms: Option<u64>,

    /// Maximum time in milliseconds to wait for a successful connection to broker.
    /// Default: 30000ms (30 seconds)
    pub socket_connection_setup_timeout_ms: Option<u64>,

    /// Enable TCP keep-alive to detect dead connections.
    /// Default: false
    pub socket_keepalive_enable: Option<bool>,

    /// Time in milliseconds before retrying a failed request.
    /// Default: 100ms
    pub retry_backoff_ms: Option<u64>,

    /// Time in milliseconds before timing out network requests.
    /// Default: 30000ms (30 seconds)
    pub request_timeout_ms: Option<u64>,

    // ============ Queuing ============
    /// Minimum number of messages per topic-partition to buffer locally.
    /// Default: 100000
    pub queued_min_messages: Option<u64>,

    /// Maximum number of kilobytes per topic-partition to buffer locally.
    /// Default: 65536 (64 MB in KB representation)
    pub queued_max_messages_kbytes: Option<u64>,

    // ============ Misc ============
    /// Allow automatic topic creation on the broker when subscribing or assigning.
    /// Default: false
    pub allow_auto_create_topics: Option<bool>,

    /// Check CRC32 of consumed messages to ensure integrity.
    /// Default: false
    pub check_crcs: Option<bool>,

    /// Unique identifier to distinguish this consumer instance in the group.
    /// Auto-generated if not provided.
    pub instance_id: Option<String>,
}

impl Default for ConsumerConfig {
    fn default() -> Self {
        ConsumerConfig {
            bootstrap_servers: "localhost:9092".to_string(),
            group_id: "default-consumer-group".to_string(),
            client_id: Some("kafka_rust_consumer".to_string()),
            // Offset Management
            enable_auto_commit: Some(true),
            auto_commit_interval_ms: Some(5000),
            auto_offset_reset: Some(AutoOffsetReset::Latest),
            enable_auto_offset_store: Some(true),
            // Polling & Fetching
            max_poll_records: Some(500),
            max_poll_interval_ms: Some(300000),
            fetch_min_bytes: Some(1),
            fetch_max_bytes: Some(52428800),          // 50 MB
            max_partition_fetch_bytes: Some(1048576), // 1 MB
            fetch_wait_max_ms: Some(500),
            // Session & Heartbeat
            session_timeout_ms: Some(45000),
            heartbeat_interval_ms: Some(3000),
            // Rebalancing
            partition_assignment_strategy: Some("cooperative-sticky".to_string()),
            rebalance_timeout_ms: Some(60000),
            // Transactional
            isolation_level: Some(IsolationLevel::ReadUncommitted),
            // Security
            security_protocol: None,
            sasl_mechanism: None,
            sasl_username: None,
            sasl_password: None,
            ssl_ca_location: None,
            ssl_certificate_location: None,
            ssl_key_location: None,
            ssl_key_password: None,
            // Connection & Network
            metadata_max_age_ms: Some(300000),
            socket_connection_setup_timeout_ms: Some(30000),
            socket_keepalive_enable: Some(false),
            retry_backoff_ms: Some(100),
            request_timeout_ms: Some(30000),
            // Queuing
            queued_min_messages: Some(100000),
            queued_max_messages_kbytes: Some(65536),
            // Misc
            allow_auto_create_topics: Some(false),
            check_crcs: Some(false),
            instance_id: None,
        }
    }
}

impl ConsumerConfig {
    /// Creates a new ConsumerConfig with the specified bootstrap servers and group ID,
    /// and sensible defaults for other settings.
    pub fn new(bootstrap_servers: String, group_id: String) -> Self {
        ConsumerConfig {
            bootstrap_servers,
            group_id,
            ..Default::default()
        }
    }

    /// Creates a high-throughput configuration optimized for maximum consumption rate.
    /// Trade-off: Higher memory usage, potential for processing delays.
    pub fn high_throughput(bootstrap_servers: String, group_id: String) -> Self {
        ConsumerConfig {
            bootstrap_servers,
            group_id,
            fetch_min_bytes: Some(1048576),            // Wait for 1 MB
            fetch_max_bytes: Some(104857600),          // 100 MB max
            max_partition_fetch_bytes: Some(10485760), // 10 MB per partition
            fetch_wait_max_ms: Some(500),
            max_poll_records: Some(1000),
            enable_auto_commit: Some(true),
            auto_commit_interval_ms: Some(1000),
            ..Default::default()
        }
    }

    /// Creates a low-latency configuration optimized for minimal delay.
    /// Trade-off: More network requests, higher broker load.
    pub fn low_latency(bootstrap_servers: String, group_id: String) -> Self {
        ConsumerConfig {
            bootstrap_servers,
            group_id,
            fetch_min_bytes: Some(1),
            fetch_wait_max_ms: Some(10),
            max_poll_records: Some(100),
            heartbeat_interval_ms: Some(1000),
            session_timeout_ms: Some(10000),
            ..Default::default()
        }
    }

    /// Creates a reliable configuration optimized for exactly-once processing.
    /// Trade-off: Higher latency, requires manual offset management.
    pub fn reliable(bootstrap_servers: String, group_id: String) -> Self {
        ConsumerConfig {
            bootstrap_servers,
            group_id,
            enable_auto_commit: Some(false), // Manual commit for control
            isolation_level: Some(IsolationLevel::ReadCommitted),
            auto_offset_reset: Some(AutoOffsetReset::Earliest),
            max_poll_records: Some(100), // Smaller batches for reliable processing
            check_crcs: Some(true),
            ..Default::default()
        }
    }

    /// Creates a configuration for consuming from the beginning of topics.
    /// Useful for replay scenarios or initializing new consumer groups.
    pub fn replay_from_beginning(bootstrap_servers: String, group_id: String) -> Self {
        ConsumerConfig {
            bootstrap_servers,
            group_id,
            auto_offset_reset: Some(AutoOffsetReset::Earliest),
            enable_auto_commit: Some(false),
            ..Default::default()
        }
    }

    /// Creates a configuration for real-time streaming with latest offset.
    /// Only processes new messages arriving after consumer starts.
    pub fn realtime_stream(bootstrap_servers: String, group_id: String) -> Self {
        ConsumerConfig {
            bootstrap_servers,
            group_id,
            auto_offset_reset: Some(AutoOffsetReset::Latest),
            fetch_wait_max_ms: Some(100),
            max_poll_records: Some(500),
            enable_auto_commit: Some(true),
            auto_commit_interval_ms: Some(1000),
            ..Default::default()
        }
    }
}
