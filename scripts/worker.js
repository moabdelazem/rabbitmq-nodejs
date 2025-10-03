#!/usr/bin/env node

const amqp = require("amqplib");
const queue_name = "task_queue";

async function startWorker() {
  try {
    const connection = await amqp.connect("amqp://localhost:5672");
    const channel = await connection.createChannel();

    await channel.assertQueue(queue_name, { durable: true });

    // This makes sure the worker only gets one message at a time.
    // It won't get a new message until it acknowledges the previous one.
    channel.prefetch(1);

    console.log(
      "Worker is waiting for messages in %s. To exit press CTRL+C",
      queue_name
    );

    channel.consume(
      queue_name,
      async (msg) => {
        if (msg !== null) {
          const taskData = JSON.parse(msg.content.toString());
          console.log("Received task:", taskData);

          // Simulate task processing
          await new Promise((resolve) => setTimeout(resolve, 1000));

          console.log("Task completed:", taskData);
          channel.ack(msg); // manually acknowledge the message
        }
      },
      { noAck: false } // this mean we will manually acknowledge
    );
  } catch (error) {
    console.error("Error in worker:", error);
    process.exit(1);
  }
}

startWorker();
