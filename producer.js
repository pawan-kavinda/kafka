const { Kafka } = require("kafkajs");
const avro = require("avsc");
const fs = require("fs");

const kafka = new Kafka({
  clientId: "order-producer",
  brokers: ["localhost:9092"]
});

// Load Avro schema
const orderSchema = avro.Type.forSchema(
  JSON.parse(fs.readFileSync("order.avsc"))
);

const producer = kafka.producer();

async function produceOrder() {
  await producer.connect();

  const order = {
    orderId: String(Date.now()),
    product: "Item" + Math.ceil(Math.random() * 3),
    price: parseFloat((Math.random() * 500).toFixed(2))
  };

  const avroBuffer = orderSchema.toBuffer(order);

  console.log("Sending →", order);

  await producer.send({
    topic: "orders",
    messages: [{ value: avroBuffer }]
  });
}

setInterval(produceOrder, 2000);  
