// backend/src/server.ts

import express from "express";
import cors from "cors";
import http from "http";
import { Server as SocketServer } from "socket.io";
import lbRoutes from "./routes/lb.routes";
import { LoadBalancerService } from "./services/load-balancer.service";
import axios from "axios";
import { KafkaProducerService } from "./services/kafka-producer.service";
import { KafkaConsumerService } from "./services/kafka-consumer.service";
import { CircuitBreakerStatus } from "./types";
import { SagaOrchestratorService } from "./services/saga-orchestrator.service";
import { ShardingService } from "./services/sharding.service";
import { RabbitMQProducerService } from "./services/rabbitmq-producer.service";
import { RabbitMQConsumerService } from "./services/rabbitmq-consumer.service";
import { GrpcClientService } from "./services/grpc-client.service";

const app = express();
const server = http.createServer(app);
const io = new SocketServer(server, {
  cors: {
    origin: "http://localhost:3000",
    methods: ["GET", "POST"],
  },
});

app.use(
  cors({
    origin: "http://localhost:3000",
    methods: ["GET", "POST", "PUT", "DELETE", "OPTIONS"],
  }),
);
app.use(express.json());

const lbService = new LoadBalancerService(io);
app.use("/api/lb", lbRoutes(lbService));

// =====================================================
// 🚀 WebSocket with Rich Full-Status Updates
// =====================================================
io.on("connection", (socket) => {
  console.log("🔗 New WebSocket client connected");

  socket.emit("full-status", lbService.getFullStatus());

  socket.on("request-status", () => {
    socket.emit("full-status", lbService.getFullStatus());
  });

  socket.on("set-algorithm", (data: { algorithm: string }) => {
    console.log(`🔄 Algorithm changed to: ${data.algorithm}`);
    lbService.setActiveAlgorithm(data.algorithm);
    io.emit("full-status", lbService.getFullStatus());
  });

  socket.on("disconnect", () => {
    console.log("🔌 Client disconnected");
  });
});

// =====================================================
// 📡 بث البيانات كل 2 ثانية
// =====================================================
setInterval(async () => {
  // ✅ جلب حالة Raft من القائد الفعلي
  const serverPorts = ["3001", "3002", "3003"];
  let leaderFound = false;

  for (const port of serverPorts) {
    try {
      const response = await axios.get(`http://localhost:${port}/raft/state`);
      const raftState = response.data;

      if (raftState.state === "leader") {
        io.emit("raft-state", raftState);
        leaderFound = true;
        break;
      }
    } catch (error) {
      // تجاهل الخوادم المعطلة
    }
  }

  if (!leaderFound) {
    try {
      const response = await axios.get("http://localhost:3001/raft/state");
      io.emit("raft-state", response.data);
    } catch (error) {
      // تجاهل
    }
  }

  io.emit("full-status", lbService.getFullStatus());
}, 2000);

// =====================================================
// 🔧 نبضات قلب
// =====================================================
// داخل setInterval الثاني (كل 5 ثوانٍ)
setInterval(() => {
  const cbStatus: CircuitBreakerStatus[] = [];
  for (const server of lbService.getServers()) {
    const cb = lbService.getCircuitBreaker(server.id);
    if (cb) {
      cbStatus.push({
        serverId: server.id,
        state: cb.getState(),
        failureCount: cb["failureCount"],
        lastFailureTime: cb["lastFailureTime"],
      });
    }
  }
  io.emit("circuit-breaker-status", cbStatus);
  io.emit("shard-distribution", shardingService.getDistribution());
  io.emit("heartbeat", {
    timestamp: new Date().toISOString(),
    note: "Connection is alive",
  });
}, 5000);

const PORT = process.env.PORT || 5000;
server.listen(PORT, () => {
  console.log(`🚀 Backend running on http://localhost:${PORT}`);
  console.log(`📡 WebSocket running on ws://localhost:${PORT}`);
  console.log(`📊 Full-status updates every 2 seconds`);
});

// =====================================================
// 📨 Kafka Integration
// =====================================================
let kafkaProducer: KafkaProducerService | null = null;
let kafkaConsumer: KafkaConsumerService | null = null;
try {
  kafkaProducer = new KafkaProducerService();
  kafkaConsumer = new KafkaConsumerService(io);

  if (kafkaConsumer) {
    kafkaConsumer.on("server-request", async (eventType, payload) => {
      console.log(`📦 Processing server-request:`, payload);
    });
    kafkaConsumer.on("server-response", async (eventType, payload) => {
      console.log(`📦 Processing server-response:`, payload);
    });
  }
} catch (error) {
  console.log("⚠️ Kafka services disabled (not available)");
}

const sagaOrchestrator = new SagaOrchestratorService(
  io,
  kafkaProducer || undefined,
);
// =====================================================
// 🎯 Saga Endpoints
// =====================================================
app.post("/api/saga/start", async (req, res) => {
  try {
    const { userId, ticketId } = req.body;
    const transaction = await sagaOrchestrator.startSaga(userId, ticketId);
    res.json({ transactionId: transaction.id, status: transaction.status });
  } catch (error: any) {
    res.status(500).json({ error: error.message });
  }
});

app.get("/api/saga/transactions", (req, res) => {
  res.json(sagaOrchestrator.getAllTransactions());
});

app.get("/api/saga/transaction/:id", (req, res) => {
  const transaction = sagaOrchestrator.getTransaction(req.params.id);
  if (!transaction) {
    return res.status(404).json({ error: "Transaction not found" });
  }
  res.json(transaction);
});

const shardingService = new ShardingService(io);
// =====================================================
// 🗂️ Sharding Endpoints
// =====================================================
app.post("/api/shard/write", async (req, res) => {
  try {
    const { key, value, shardingType } = req.body;
    const result = await shardingService.writeRecord(key, value, shardingType);
    res.json(result);
  } catch (error: any) {
    res.status(500).json({ error: error.message });
  }
});

app.get("/api/shard/read/:key", async (req, res) => {
  try {
    const { key } = req.params;
    const { shardingType } = req.query;
    const result = await shardingService.readRecord(
      key,
      (shardingType as any) || "hash",
    );
    res.json(result);
  } catch (error: any) {
    res.status(500).json({ error: error.message });
  }
});

app.get("/api/shard/distribution", (req, res) => {
  res.json(shardingService.getDistribution());
});

app.post("/api/shard/reset", async (req, res) => {
  await shardingService.reset();
  res.json({ message: "Shards reset" });
});

// =====================================================
// 🐰 RabbitMQ Integration
// =====================================================
const rabbitMQProducer = new RabbitMQProducerService(io);
const rabbitMQConsumer = new RabbitMQConsumerService(
  io,
  kafkaProducer || undefined,
);
setTimeout(() => {
  const rabbitMQConsumer = new RabbitMQConsumerService(
    io,
    kafkaProducer || undefined,
  );
}, 2000);
// =====================================================
// 🐰 RabbitMQ Endpoints
// =====================================================
app.post("/api/rabbitmq/publish", async (req, res) => {
  try {
    const { message, routingKey } = req.body;
    const result = await rabbitMQProducer.publish(
      message,
      routingKey || "main_routing_key",
    );
    res.json({ success: result });
  } catch (error: any) {
    res.status(500).json({ error: error.message });
  }
});

app.post("/api/rabbitmq/dlx", async (req, res) => {
  try {
    const { message } = req.body;
    await rabbitMQProducer.sendToDLX(message);
    res.json({ success: true });
  } catch (error: any) {
    res.status(500).json({ error: error.message });
  }
});

app.get("/api/rabbitmq/status", (req, res) => {
  res.json({
    producer: rabbitMQProducer.getStatus(),
    consumer: rabbitMQConsumer.getStatus(),
  });
});

const grpcClient = new GrpcClientService(io);

// =====================================================
// 🚀 gRPC Endpoints (REST to gRPC Gateway)
// =====================================================
app.post("/api/grpc/add", async (req, res) => {
  try {
    const { a, b } = req.body;
    const result = await grpcClient.add(a, b);
    res.json({ result });
  } catch (error: any) {
    res.status(500).json({ error: error.message });
  }
});

app.post("/api/grpc/fibonacci", async (req, res) => {
  try {
    const { n } = req.body;
    const result = await grpcClient.fibonacci(n);
    res.json({ result });
  } catch (error: any) {
    res.status(500).json({ error: error.message });
  }
});

app.post("/api/grpc/average", async (req, res) => {
  try {
    const { values } = req.body;
    const result = await grpcClient.average(values);
    res.json(result);
  } catch (error: any) {
    res.status(500).json({ error: error.message });
  }
});

app.post("/api/grpc/chat", async (req, res) => {
  try {
    const { messages } = req.body;
    const result = await grpcClient.chat(messages);
    res.json({ replies: result });
  } catch (error: any) {
    res.status(500).json({ error: error.message });
  }
});

app.get("/api/grpc/status", (req, res) => {
  res.json(grpcClient.getStatus());
});
