/// Compression algorithms supported by Kafka for message compression.
/// Compression reduces network bandwidth and storage at the cost of CPU.
#[derive(Debug, Clone)]
pub enum CompressionType {
    /// Good compression ratio, moderate CPU usage
    Gzip,
    /// Fast compression/decompression, lower compression ratio
    Snappy,
    /// Good balance between speed and compression ratio (recommended)
    Lz4,
    /// Best compression ratio, higher CPU usage
    Zstd,
}

impl CompressionType {
    /// Returns the Kafka configuration string value for this compression type.
    pub fn as_str(&self) -> &'static str {
        match self {
            CompressionType::Gzip => "gzip",
            CompressionType::Snappy => "snappy",
            CompressionType::Lz4 => "lz4",
            CompressionType::Zstd => "zstd",
        }
    }
}

/// Configuration for Kafka Producer.
///
/// This struct contains all the necessary settings to configure a Kafka producer,
/// including connection settings, performance tuning, and security options.
#[derive(Debug, Clone)]
pub struct ProducerConfig {
    /// Comma-separated list of broker addresses (e.g., "broker1:9092,broker2:9092")
    /// Required for establishing initial connection to the Kafka cluster.
    pub bootstrap_servers: String,

    /// Number of acknowledgments the producer requires before considering a request complete.
    /// - "0": No acknowledgment (fire and forget, fastest but may lose data)
    /// - "1": Leader acknowledgment only (balanced)
    /// - "all" or "-1": All in-sync replicas must acknowledge (safest, slowest)
    pub acks: Option<String>,

    /// Time in milliseconds to wait before sending a batch of messages.
    /// Higher values allow more batching (better throughput) but increase latency.
    /// Default: 5ms
    pub linger_ms: Option<u64>,

    /// Maximum time in milliseconds to wait for a response from the broker.
    /// Default: 30000ms (30 seconds)
    pub timeout_ms: Option<u64>,

    /// Compression algorithm for message batches.
    /// Reduces network bandwidth and broker storage at the cost of CPU.
    pub compression_type: Option<CompressionType>,

    /// Identifier for this producer instance, used in server-side logging and metrics.
    pub client_id: Option<String>,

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

    /// Maximum number of unacknowledged requests per broker connection.
    /// Set to 1 for strict ordering guarantees (at the cost of throughput).
    /// With idempotence enabled, max is 5 to maintain ordering.
    /// Default: 5
    pub max_in_flight: Option<u64>,

    /// Maximum size in bytes of a single message batch.
    /// Larger batches improve throughput but use more memory.
    /// Default: 16384 bytes (16 KB)
    pub batch_size: Option<u64>,

    /// Enable idempotent producer to ensure exactly-once delivery semantics.
    /// Prevents duplicate messages due to retries. Requires acks=all.
    /// Default: true
    pub enable_idempotence: Option<bool>,

    // ============ Additional useful producer configurations ============
    /// Maximum total size of all messages buffered in memory (in bytes).
    /// Producer will block or throw error when buffer is full.
    /// Default: 33554432 (32 MB)
    pub buffer_memory: Option<u64>,

    /// Number of times to retry sending a failed message before giving up.
    /// With idempotence enabled, retries are safe and won't cause duplicates.
    /// Default: 2147483647 (max i32, essentially infinite with idempotence)
    pub retries: Option<u32>,

    /// Time in milliseconds to wait before retrying a failed request.
    /// Default: 100ms
    pub retry_backoff_ms: Option<u64>,

    /// Maximum size of a single request in bytes.
    /// Should be at least as large as batch_size.
    /// Default: 1048576 (1 MB)
    pub max_request_size: Option<u64>,

    /// Time in milliseconds to wait for metadata (topic/partition info) from broker.
    /// Default: 60000ms (60 seconds)
    pub metadata_max_age_ms: Option<u64>,

    /// Maximum time in milliseconds to block when buffer is full.
    /// Default: 60000ms (60 seconds)
    pub max_block_ms: Option<u64>,

    /// Time in milliseconds before a produced message expires in the buffer.
    /// Default: 120000ms (2 minutes)
    pub delivery_timeout_ms: Option<u64>,

    /// Path to the client certificate file for mutual TLS (mTLS).
    pub ssl_certificate_location: Option<String>,

    /// Path to the client private key file for mutual TLS (mTLS).
    pub ssl_key_location: Option<String>,

    /// Password for the private key file.
    pub ssl_key_password: Option<String>,

    /// Enable TCP keep-alive to detect dead connections.
    /// Default: false
    pub socket_keepalive_enable: Option<bool>,

    /// Custom partitioner class name (for advanced use cases).
    /// Default uses murmur2 hash of the key.
    pub partitioner: Option<String>,

    /// Enable message headers support.
    /// Headers can carry metadata without affecting the message payload.
    pub enable_headers: Option<bool>,
}

impl Default for ProducerConfig {
    fn default() -> Self {
        ProducerConfig {
            bootstrap_servers: "localhost:9092".to_string(),
            acks: Some("all".to_string()),
            linger_ms: Some(5),
            timeout_ms: Some(30000),
            compression_type: Some(CompressionType::Lz4),
            client_id: Some("kafka_rust_producer".to_string()),
            security_protocol: None,
            sasl_mechanism: None,
            sasl_username: None,
            sasl_password: None,
            ssl_ca_location: None,
            max_in_flight: Some(5),
            batch_size: Some(16384),
            enable_idempotence: Some(true),
            // Additional configs with sensible defaults
            buffer_memory: Some(33554432), // 32 MB
            retries: Some(3),
            retry_backoff_ms: Some(100),
            max_request_size: Some(1048576),   // 1 MB
            metadata_max_age_ms: Some(300000), // 5 minutes
            max_block_ms: Some(60000),         // 60 seconds
            delivery_timeout_ms: Some(120000), // 2 minutes
            ssl_certificate_location: None,
            ssl_key_location: None,
            ssl_key_password: None,
            socket_keepalive_enable: Some(false),
            partitioner: None,
            enable_headers: Some(true),
        }
    }
}

impl ProducerConfig {
    /// Creates a new ProducerConfig with the specified bootstrap servers
    /// and sensible defaults for other settings.
    pub fn new(bootstrap_servers: String) -> Self {
        ProducerConfig {
            bootstrap_servers,
            ..Default::default()
        }
    }

    /// Creates a high-throughput configuration optimized for maximum message rate.
    /// Trade-off: Higher latency, potential for more data loss on failure.
    pub fn high_throughput(bootstrap_servers: String) -> Self {
        ProducerConfig {
            bootstrap_servers,
            acks: Some("1".to_string()),
            linger_ms: Some(50),
            batch_size: Some(65536), // 64 KB
            compression_type: Some(CompressionType::Lz4),
            max_in_flight: Some(5),
            enable_idempotence: Some(false),
            ..Default::default()
        }
    }

    /// Creates a low-latency configuration optimized for minimal delay.
    /// Trade-off: Lower throughput, more network requests.
    pub fn low_latency(bootstrap_servers: String) -> Self {
        ProducerConfig {
            bootstrap_servers,
            acks: Some("1".to_string()),
            linger_ms: Some(0),
            batch_size: Some(16384),
            compression_type: None,
            ..Default::default()
        }
    }

    /// Creates a reliable configuration optimized for data durability.
    /// Trade-off: Higher latency, lower throughput.
    pub fn reliable(bootstrap_servers: String) -> Self {
        ProducerConfig {
            bootstrap_servers,
            acks: Some("all".to_string()),
            enable_idempotence: Some(true),
            max_in_flight: Some(1), // Strict ordering
            retries: Some(10),
            ..Default::default()
        }
    }
}
