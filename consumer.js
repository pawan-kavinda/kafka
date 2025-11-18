const { Kafka } = require("kafkajs");
const avro = require("avsc");
const fs = require("fs");

const kafka = new Kafka({
  clientId: "order-consumer",
  brokers: ["localhost:9092"]
});

const orderSchema = avro.Type.forSchema(
  JSON.parse(fs.readFileSync("order.avsc"))
);

const consumer = kafka.consumer({ groupId: "order-group" });
const dlqProducer = kafka.producer();

let total = 0;
let count = 0;

async function processMessage(message, retries = 3) {
  try {
    const order = orderSchema.fromBuffer(message.value);

    console.log("Received:", order);

   
    if (Math.random() < 0.2) throw new Error("Temporary failure");

    total += order.price;
    count++;

    const avg = total / count;
    console.log("Running Average →", avg.toFixed(2));

  } catch (err) {
    if (retries > 0) {
      console.log("Retrying... remaining:", retries);
      return processMessage(message, retries - 1);
    }

    console.log("Sending to DLQ...");

    await dlqProducer.send({
      topic: "orders-dlq",
      messages: [{ value: message.value }]
    });
  }
}

async function start() {
  await consumer.connect();
  await dlqProducer.connect();

  await consumer.subscribe({ topic: "orders", fromBeginning: false });

  await consumer.run({
    eachMessage: async ({ message }) => {
      await processMessage(message);
    }
  });
}

start();
