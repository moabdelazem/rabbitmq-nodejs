const express = require("express");
const amqp = require("amqplib");

const app = express();
app.use(express.json());

let channel;
const queue_name = "task_queue";

async function connectToRabbitMQ() {
  try {
    const connection = await amqp.connect("amqp://localhost:5672");
    channel = await connection.createChannel();

    await channel.assertQueue(queue_name, { durable: true }); // Ensure the queue exists
    console.log("Connected to RabbitMQ and queue is ready.");
  } catch (error) {
    console.error("Error connecting to RabbitMQ:", error);
    process.exit(1);
  }
}

app.post("/task", async (req, res) => {
  if (!channel) {
    return res.status(500).send("RabbitMQ channel is not established.");
  }

  const taskData = req.body;
  if (!taskData || Object.keys(taskData).length === 0) {
    return res.status(400).send("Task data is required.");
  }

  // Send the task to the queue
  try {
    await channel.sendToQueue(
      queue_name,
      Buffer.from(JSON.stringify(taskData)),
      {
        persistent: true,
      }
    );
    console.log("Task added to queue:", taskData);
    res.status(201).send("Task added to queue.");
  } catch (error) {
    console.error("Error adding task to queue:", error);
    res.status(500).send("Error adding task to queue.");
  }
});

const PORT = process.env.PORT || 3000;

app.listen(PORT, async () => {
  await connectToRabbitMQ();
  console.log(`Server is running on port ${PORT}`);
});
