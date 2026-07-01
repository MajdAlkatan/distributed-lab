/* eslint-disable @typescript-eslint/no-explicit-any */
/* eslint-disable @typescript-eslint/no-unused-vars */
import { useEffect, useState, useRef } from "react";
import { io, Socket } from "socket.io-client";

const SOCKET_URL = "http://localhost:5000";

export interface ServerStatus {
  id: string;
  name: string;
  port: number;
  isHealthy: boolean;
  currentLoad: number;
  weight: number;
  connections: number;
}

export interface FullStatus {
  servers: ServerStatus[];
  stats: {
    totalRequests: number;
    distribution: Record<string, number>;
    lastSelectedServer: string;
    currentAlgorithm: string;
  };
  metrics: {
    avgResponseTime: number;
    throughput: number;
    errorRate: number;
    totalErrors: number;
  };
  system: {
    uptime: number;
    timestamp: string;
  };
}

export interface RaftState {
  currentTerm: number;
  votedFor: string | null;
  log: Array<{ term: number; command: string; index: number }>;
  commitIndex: number;
  lastApplied: number;
  state: "follower" | "candidate" | "leader";
  leaderId: string | null;
}

export const useWebSocket = () => {
  const [grpcFibonacci, setGrpcFibonacci] = useState<any[]>([]);
  const [grpcChat, setGrpcChat] = useState<any[]>([]);
  const [rabbitMQMessages, setRabbitMQMessages] = useState<any[]>([]);
  const [rabbitMQDLX, setRabbitMQDLX] = useState<any[]>([]);
  const [shardDistribution, setShardDistribution] = useState<any>(null);
  const [sagaTransactions, setSagaTransactions] = useState<any[]>([]);
  const [circuitBreakerStatus, setCircuitBreakerStatus] = useState<any[]>([]);
  const [kafkaEvents, setKafkaEvents] = useState<any[]>([]);
  const [raftState, setRaftState] = useState<RaftState | null>(null);
  const [fullStatus, setFullStatus] = useState<FullStatus | null>(null);
  const [servers, setServers] = useState<ServerStatus[]>([]);
  const [stats, setStats] = useState<FullStatus["stats"] | null>(null);
  const [metrics, setMetrics] = useState<FullStatus["metrics"] | null>(null);
  const [system, setSystem] = useState<FullStatus["system"] | null>(null);
  const [isConnected, setIsConnected] = useState(false);
  const [lastUpdate, setLastUpdate] = useState<string>("");
  const socketRef = useRef<Socket | null>(null);

  useEffect(() => {
    const socket = io(SOCKET_URL, {
      transports: ["websocket"],
      reconnection: true,
      reconnectionAttempts: 5,
      reconnectionDelay: 1000,
    });
    socketRef.current = socket;

    socket.on("saga-transaction", (data) => {
      setSagaTransactions((prev) => {
        const index = prev.findIndex((t) => t.id === data.id);
        if (index >= 0) {
          const newArray = [...prev];
          newArray[index] = data;
          return newArray;
        }
        return [data, ...prev];
      });
    });
    socket.on("shard-distribution", (data) => {
      setShardDistribution(data);
      console.log("🗂️ Shard Distribution:", data);
    });

    socket.on("grpc-fibonacci", (data) => {
      setGrpcFibonacci((prev) => [...prev, data]);
      console.log("🌀 gRPC Fibonacci:", data);
    });

    socket.on("grpc-chat", (data) => {
      setGrpcChat((prev) => [...prev, data]);
      console.log("💬 gRPC Chat:", data);
    });

    socket.on("kafka-event", (data) => {
      setKafkaEvents((prev) => [data, ...prev.slice(0, 9)]);
      console.log("📨 Kafka Event:", data);
    });

    socket.on("connect", () => {
      console.log("✅ WebSocket connected");
      setIsConnected(true);
    });

    socket.on("disconnect", () => {
      console.log("❌ WebSocket disconnected");
      setIsConnected(false);
    });
    socket.on("rabbitmq-message", (data) => {
      setRabbitMQMessages((prev) => [data, ...prev.slice(0, 19)]);
      console.log("🐰 RabbitMQ Message:", data);
    });

    socket.on("rabbitmq-dlx", (data) => {
      setRabbitMQDLX((prev) => [data, ...prev.slice(0, 19)]);
      console.log("💀 RabbitMQ DLX:", data);
    });

    socket.on("circuit-breaker-status", (data) => {
      setCircuitBreakerStatus(data);
      console.log("🔌 Circuit Breaker Status:", data);
    });

    socket.on("full-status", (data: FullStatus) => {
      setFullStatus(data);
      setServers(data.servers);
      setStats(data.stats);
      setMetrics(data.metrics);
      setSystem(data.system);
      setLastUpdate(new Date().toLocaleTimeString());
      console.log("📊 Full Status Update:", {
        servers: data.servers.length,
        totalRequests: data.stats.totalRequests,
        avgResponse: data.metrics.avgResponseTime,
        throughput: data.metrics.throughput,
        errorRate: data.metrics.errorRate,
      });
    });

    socket.on("heartbeat", (data: { timestamp: string; note?: string }) => {
      // يمكن استخدامها لعرض "آخر نبضة"
    });

    socket.on("raft-state", (data) => {
      setRaftState(data);
      console.log("👑 Raft State:", data);
    });

    return () => {
      socket.disconnect();
    };
  }, []);

  const setAlgorithm = (algorithm: string) => {
    if (socketRef.current) {
      socketRef.current.emit("set-algorithm", { algorithm });
    }
  };

  const requestStatus = () => {
    if (socketRef.current) {
      socketRef.current.emit("request-status");
    }
  };

  return {
    fullStatus,
    servers,
    stats,
    metrics,
    system,
    isConnected,
    lastUpdate,
    setAlgorithm,
    requestStatus,
    raftState,
    kafkaEvents,
    circuitBreakerStatus,
    sagaTransactions,
    shardDistribution,
    rabbitMQMessages,
    rabbitMQDLX,
    grpcFibonacci,
    grpcChat,
  };
};
