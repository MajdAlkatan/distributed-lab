import express from "express";
import cors from "cors";
import { Kafka } from "kafkajs";

import { RaftNode } from "./raft";
import { RequestVoteArgs, AppendEntriesArgs } from "./types";
import axios from "axios";

const app = express();
app.use(cors());
app.use(express.json());
const kafka = new Kafka({
  clientId: `server-${process.env.PORT}`,
  brokers: ["localhost:9092"],
});
const producer = kafka.producer();
let state = {
  requestsCount: 0,
  cpuLoad: Math.floor(Math.random() * 30) + 10,
  memoryUsage: Math.floor(Math.random() * 40) + 20,
  startTime: Date.now(),
};

app.get("/health", (req, res) => {
  res.json({
    status: "healthy",
    uptime: (Date.now() - state.startTime) / 1000,
    requests: state.requestsCount,
    cpuLoad: state.cpuLoad,
    memoryUsage: state.memoryUsage,
  });
});

app.post("/api/process", async (req, res) => {
  if (Math.random() < 0.3) {
    return res.status(500).json({ error: "Simulated server error" });
  }
  state.requestsCount++;
  const delay = Math.floor(Math.random() * 3900) + 100;
  setTimeout(() => {
    res.json({
      message: `✅ Processed by server on port ${process.env.PORT || 3001}`,
      serverId: process.env.SERVER_ID || "unknown",
      processedAt: new Date().toISOString(),
      requestNumber: state.requestsCount,
      load: state.cpuLoad,
    });
  }, delay);

  await producer.connect();
  await producer.send({
    topic: "server-events",
    messages: [
      {
        key: "processed",
        value: JSON.stringify({
          serverId: process.env.SERVER_ID,
          port: process.env.PORT,
          requestNumber: state.requestsCount,
          load: state.cpuLoad,
          timestamp: new Date().toISOString(),
        }),
      },
    ],
  });
});
// servers/src/server.ts

// ----- Saga Endpoints -----

// 1. حجز التذكرة
app.post("/saga/book", (req, res) => {
  const { userId, ticketId, transactionId } = req.body;
  console.log(
    `📕 [${process.env.SERVER_ID}] Booking ticket ${ticketId} for user ${userId} (${transactionId})`,
  );

  // محاكاة نجاح/فشل عشوائي (لاختبار التعويض)
  if (Math.random() < 0.1) {
    // 10% فشل
    return res
      .status(500)
      .json({ error: "Booking failed: No seats available" });
  }

  res.json({ success: true, bookingId: `B-${ticketId}-${Date.now()}` });
});

// 2. إلغاء الحجز (تعويض)
app.post("/saga/cancel-booking", (req, res) => {
  const { userId, ticketId, transactionId } = req.body;
  console.log(
    `↩️ [${process.env.SERVER_ID}] Cancelling booking for ${ticketId} (${transactionId})`,
  );
  res.json({ success: true });
});

// 3. معالجة الدفع
app.post("/saga/payment", (req, res) => {
  const { userId, ticketId, transactionId, amount } = req.body;
  console.log(
    `💰 [${process.env.SERVER_ID}] Processing payment of $${amount} for user ${userId} (${transactionId})`,
  );

  // محاكاة فشل عشوائي (اختبار)
  if (Math.random() < 0.15) {
    // 15% فشل
    return res
      .status(500)
      .json({ error: "Payment failed: Insufficient balance" });
  }

  res.json({ success: true, paymentId: `P-${ticketId}-${Date.now()}` });
});

// 4. استرداد المبلغ (تعويض)
app.post("/saga/refund", (req, res) => {
  const { userId, ticketId, transactionId, amount } = req.body;
  console.log(
    `↩️ [${process.env.SERVER_ID}] Refunding $${amount} to user ${userId} (${transactionId})`,
  );
  res.json({ success: true });
});

// 5. إرسال إشعار
app.post("/saga/notification", (req, res) => {
  const { userId, ticketId, transactionId } = req.body;
  console.log(
    `📧 [${process.env.SERVER_ID}] Sending notification to user ${userId} about ticket ${ticketId} (${transactionId})`,
  );

  if (Math.random() < 0.05) {
    // 5% فشل
    return res.status(500).json({ error: "Notification failed" });
  }

  res.json({ success: true, notificationId: `N-${ticketId}-${Date.now()}` });
});

let shardData: Record<string, any> = {};

app.get("/shard/stats", (req, res) => {
  res.json({
    records: Object.keys(shardData).length,
    keys: Object.keys(shardData),
  });
});

app.post("/shard/write", (req, res) => {
  const { key, value } = req.body;
  shardData[key] = value;
  console.log(
    `📝 [${process.env.SERVER_ID}] Stored key: ${key} = ${JSON.stringify(value)}`,
  );
  res.json({ success: true, key, value });
});

app.get("/shard/read/:key", (req, res) => {
  const { key } = req.params;
  const value = shardData[key];
  if (value === undefined) {
    return res.status(404).json({ error: "Key not found" });
  }
  res.json({ key, value });
});

app.post("/shard/reset", (req, res) => {
  shardData = {};
  console.log(`🔄 [${process.env.SERVER_ID}] Shard data reset`);
  res.json({ success: true });
});

setInterval(() => {
  state.cpuLoad = Math.max(
    5,
    Math.min(95, state.cpuLoad + (Math.random() - 0.5) * 10),
  );
  state.memoryUsage = Math.max(
    10,
    Math.min(80, state.memoryUsage + (Math.random() - 0.5) * 5),
  );
}, 5000);

const PORT = process.env.PORT || 3001;
const SERVER_ID = process.env.SERVER_ID || `server-${PORT}`;

app.listen(PORT, () => {
  console.log(`🖥️  Server ${SERVER_ID} Work on Port :  ${PORT}`);
});

// ... الكود الحالي ...

// ----- Raft Configuration -----
const PEER_URLS = [
  "http://localhost:3001",
  "http://localhost:3002",
  "http://localhost:3003",
].filter((url) => !url.includes(`:${PORT}`));

const raftNode = new RaftNode(SERVER_ID, PEER_URLS, (state) => {
  console.log(`📋 state Raft لـ ${SERVER_ID}:`, state);
});

// ----- Raft RPC Endpoints -----
app.post("/raft/request-vote", (req, res) => {
  const args = req.body as RequestVoteArgs;
  const reply = raftNode.handleRequestVote(args);
  res.json(reply);
});

app.post("/raft/append-entries", (req, res) => {
  const args = req.body as AppendEntriesArgs;
  const reply = raftNode.handleAppendEntries(args);
  res.json(reply);
});

// ----- API لاستعلام حالة Raft (للباكند) -----
app.get("/raft/state", (req, res) => {
  res.json(raftNode.getState());
});

// ----- الوظيفة: تنفيذ أمر عبر Raft (يُستدعى من الباكند) -----
app.post("/raft/command", (req, res) => {
  const { command } = req.body;
  const state = raftNode.getState();

  if (state.state !== "leader") {
    // ✅ التحقق من وجود leaderId
    if (state.leaderId) {
      // استخراج المنفذ من leaderId (مثل "server-3001" → "3001")
      const port = state.leaderId.replace("server-", "");
      const leaderUrl = PEER_URLS.find((url) => url.includes(`:${port}`));
      if (leaderUrl) {
        return axios
          .post(`${leaderUrl}/raft/command`, { command })
          .then((r) => res.json(r.data))
          .catch(() =>
            res.status(500).json({ error: "Failed to forward to leader" }),
          );
      }
    }
    return res
      .status(400)
      .json({ error: "Not leader and no leader URL found" });
  }

  // القائد: إضافة أمر إلى السجل
  const newIndex = state.log.length + 1;
  const entry = { term: state.currentTerm, command, index: newIndex };
  raftNode.replicateLog(entry);
  res.json({ status: "committed", index: newIndex });
});
