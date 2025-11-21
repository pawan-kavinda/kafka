# Kafka Order Processing System

This project demonstrates a Kafka-based system that produces and consumes order messages using **Avro serialization**. It supports:

- Real-time aggregation (running average of order prices)  
- Retry logic for temporary failures  
- Dead Letter Queue (DLQ) for permanently failed messages  

## Prerequisites

- Node.js >= 16  
- Kafka 4.x (KRaft mode) running on localhost:9092  

> You can download Kafka for Windows from [Apache Kafka](https://kafka.apache.org/downloads).

---

## Setup

1. Clone the repository:

```bash
git clone https://github.com/pawan-kavinda/kafka.git
npm install
```

2. Create the required Kafka topics:

```bash
.\kafka-topics.bat --create --topic orders --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1
.\kafka-topics.bat --create --topic orders-dlq --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1
```
3. Verify Topics
```bash
.\kafka-topics.bat --list --bootstrap-server localhost:9092
```

## Running the System

1. Start the consumer
```bash
node consumer.js
```
2. Start the producer
```bash
node producer.js
```
3. Check DLQ
```bash
.\kafka-console-consumer.bat --topic orders-dlq --bootstrap-server localhost:9092 --from-beginning
```

## Notes

Temporary failures are simulated randomly (20% of messages)

Retry logic retries up to 3 times before sending to DLQ

Running average is updated in real-time
