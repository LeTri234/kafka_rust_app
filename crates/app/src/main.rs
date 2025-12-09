use kafka_lib::{KafkaProducer, ProducerConfig};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut producer_config = ProducerConfig::new("localhost:9092".to_string());
    producer_config.client_id = Some("my_rust_producer".to_string());
    producer_config.timeout_ms = Some(5000); // 5 seconds

    let producer = KafkaProducer::new(&producer_config)?;

    let characters = vec![
        ("hobbits", "Frodo"),
        ("hobbits", "Sam"),
        ("elves", "Galadriel"),
        ("elves", "Arwen"),
        ("humans", "Éowyn"),
        ("humans", "Faramir"),
    ];

    Ok(())
}
