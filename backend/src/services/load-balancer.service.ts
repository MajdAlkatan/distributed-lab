import axios from "axios";
import { Server, LoadBalancerRequest, LoadBalancerResponse } from "../types";
import { Server as SocketServer } from "socket.io";
import { KafkaProducerService } from "./kafka-producer.service";
import { CircuitBreaker } from "./circuit-breaker.service";
import { CircuitBreakerStatus } from "../types";
interface RealServer extends Server {
  url: string;
  lastCheck: number;
  baseWeight: number;
}

export class LoadBalancerService {
  private circuitBreakers: Map<string, CircuitBreaker> = new Map();
  private kafkaProducer?: KafkaProducerService;
  private servers: RealServer[] = [];
  private requestCount = 0;
  private distribution: Record<string, number> = {};
  private currentIndex = 0;
  private io?: SocketServer;
  private activeAlgorithm: string = "round-robin";

  // ✅ متغيرات جديدة للمقاييس
  private responseTimes: number[] = [];
  private requestTimestamps: number[] = [];
  private errors: boolean[] = [];
  private lastSelectedServer: string = "";
  private startTime: number = Date.now();

  constructor(io?: SocketServer) {
    this.io = io;
    this.servers = [
      {
        id: "s1",
        name: "Server A",
        port: 3001,
        url: "http://localhost:3001",
        isHealthy: true,
        weight: 10,
        baseWeight: 10,
        connections: 0,
        currentLoad: 0,
        lastCheck: Date.now(),
      },
      {
        id: "s2",
        name: "Server B",
        port: 3002,
        url: "http://localhost:3002",
        isHealthy: true,
        weight: 10,
        baseWeight: 10,
        connections: 0,
        currentLoad: 0,
        lastCheck: Date.now(),
      },
      {
        id: "s3",
        name: "Server C",
        port: 3003,
        url: "http://localhost:3003",
        isHealthy: true,
        weight: 10,
        baseWeight: 10,
        connections: 0,
        currentLoad: 0,
        lastCheck: Date.now(),
      },
    ];

    setInterval(() => this.checkHealthAndUpdateWeights(), 3000);
    try {
      this.kafkaProducer = new KafkaProducerService();
    } catch (error) {
      console.warn("⚠️ Kafka not available");
    }
    this.servers.forEach((s) => {
      this.circuitBreakers.set(
        s.id,
        new CircuitBreaker({
          failureThreshold: 3,
          timeout: 10000,
        }),
      );
    });
  }

  private async checkHealthAndUpdateWeights() {
    for (const server of this.servers) {
      try {
        const response = await axios.get(`${server.url}/health`, {
          timeout: 1000,
        });
        if (response.data.status === "healthy") {
          server.isHealthy = true;
          server.lastCheck = Date.now();
          server.currentLoad = response.data.cpuLoad || 30;
        } else {
          server.isHealthy = false;
          server.connections = 0;
        }
      } catch {
        server.isHealthy = false;
        server.connections = 0;
        console.log(`❌ server ${server.name} not healthy`);
      }
      this.updateWeight(server);
    }
    if (this.io) {
      // ✅ بث البيانات الكاملة بدلاً من الخوادم فقط
      this.io.emit("full-status", this.getFullStatus());
    }
  }

  private updateWeight(server: RealServer) {
    if (!server.isHealthy) {
      server.weight = 0;
      return;
    }
    const loadRatio = server.currentLoad / 100;
    let newWeight = server.baseWeight * (1 - loadRatio * 0.8);
    newWeight = Math.max(1, Math.round(newWeight));
    server.weight = newWeight;
  }

  // ✅ دالة لحساب الإنتاجية (الطلبات في آخر 5 ثوانٍ)
  private calculateThroughput(): number {
    const now = Date.now();
    const recent = this.requestTimestamps.filter((t) => now - t < 5000);
    return recent.length;
  }

  // ✅ دالة لجلب الحزمة الكاملة للـ WebSocket
  getFullStatus() {
    const avgResponse =
      this.responseTimes.length > 0
        ? this.responseTimes.reduce((a, b) => a + b, 0) /
          this.responseTimes.length
        : 0;

    const errorRate =
      this.errors.length > 0
        ? (this.errors.filter((e) => e).length / this.errors.length) * 100
        : 0;

    return {
      servers: this.getServers(),
      stats: {
        totalRequests: this.requestCount,
        distribution: this.distribution,
        lastSelectedServer: this.lastSelectedServer,
        currentAlgorithm: this.activeAlgorithm,
      },
      metrics: {
        avgResponseTime: Math.round(avgResponse),
        throughput: this.calculateThroughput(),
        errorRate: Math.round(errorRate),
        totalErrors: this.errors.filter((e) => e).length,
      },
      system: {
        uptime: Math.floor((Date.now() - this.startTime) / 1000),
        timestamp: new Date().toISOString(),
      },
    };
  }

  // ✅ دالة لتحديث الخوارزمية النشطة
  setActiveAlgorithm(algorithm: string) {
    this.activeAlgorithm = algorithm;
  }

  async selectServer(
    request: LoadBalancerRequest,
  ): Promise<LoadBalancerResponse> {
    const { algorithm, key } = request;

    // ✅ تحديث الخوارزمية النشطة
    this.activeAlgorithm = algorithm;

    await this.checkHealthAndUpdateWeights();

    const healthyServers = this.servers.filter(
      (s) => s.isHealthy && s.weight > 0,
    );
    if (healthyServers.length === 0) {
      throw new Error("No healthy servers available");
    }

    let selectedServer: RealServer | null = null;
    const startTime = Date.now(); // ⏱️ بدء قياس زمن الاستجابة

    switch (algorithm) {
      case "round-robin":
        selectedServer = this.roundRobin(healthyServers);
        break;
      case "weighted-round-robin":
        selectedServer = this.weightedRoundRobin(healthyServers);
        break;
      case "least-connections":
        selectedServer = this.leastConnections(healthyServers);
        break;
      case "consistent-hashing":
        selectedServer = this.consistentHashing(
          healthyServers,
          key || "default",
        );
        break;
      default:
        selectedServer = healthyServers[0];
    }

    if (!selectedServer) {
      throw new Error("No server selected");
    }

    selectedServer.connections++;
    this.requestCount++;
    this.distribution[selectedServer.id] =
      (this.distribution[selectedServer.id] || 0) + 1;
    this.lastSelectedServer = selectedServer.name;

    // ✅ تخزين الطابع الزمني للطلب (للإنتاجية)
    this.requestTimestamps.push(Date.now());
    if (this.requestTimestamps.length > 50) this.requestTimestamps.shift();

    let isError = false;

    // =====================================================
    // 🔌 استخدم Circuit Breaker لتغليف الطلب
    // =====================================================
    const cb = this.circuitBreakers.get(selectedServer.id);

    // إذا لم يكن هناك Circuit Breaker للخادم (حالة نادرة)، ننشئ واحداً
    if (!cb) {
      console.warn(
        `⚠️ No Circuit Breaker found for ${selectedServer.name}, creating one`,
      );
      const newCB = new CircuitBreaker({
        failureThreshold: 3,
        timeout: 10000,
      });
      this.circuitBreakers.set(selectedServer.id, newCB);
    }

    const circuitBreaker = this.circuitBreakers.get(selectedServer.id)!;

    try {
      // ✅ استخدام Circuit Breaker لتنفيذ الطلب
      const response = await circuitBreaker.call(async () => {
        return await axios.post(
          `${selectedServer.url}/api/process`,
          {
            requestId: this.requestCount,
            timestamp: new Date().toISOString(),
            algorithm,
          },
          { timeout: 5000 },
        );
      });

      // ✅ نجاح الطلب - معالجة النتيجة
      if (this.kafkaProducer) {
        await this.kafkaProducer.publishEvent("server-request", {
          serverId: selectedServer.id,
          serverName: selectedServer.name,
          algorithm,
          requestId: this.requestCount,
          load: selectedServer.currentLoad,
        });
      }

      const endTime = Date.now();
      const responseTime = endTime - startTime;

      this.responseTimes.push(responseTime);
      if (this.responseTimes.length > 20) this.responseTimes.shift();

      this.errors.push(false);
      if (this.errors.length > 20) this.errors.shift();

      selectedServer.currentLoad = response.data.load || 50;
      this.updateWeight(selectedServer);

      if (this.io) {
        this.io.emit("full-status", this.getFullStatus());
      }

      const raftCommand = `REQUEST: ${selectedServer.name} (${algorithm})`;
      await axios
        .post("http://localhost:3001/raft/command", { command: raftCommand })
        .catch(() => console.warn("Raft not available"));

      return {
        selectedServer: {
          id: selectedServer.id,
          name: selectedServer.name,
          port: selectedServer.port,
          isHealthy: selectedServer.isHealthy,
          currentLoad: selectedServer.currentLoad,
          weight: selectedServer.weight,
          connections: selectedServer.connections,
        },
        algorithm,
        stats: {
          totalRequests: this.requestCount,
          distribution: this.distribution,
        },
      };
    } catch (error: any) {
      // ✅ فشل الطلب - نتعامل مع الأخطاء
      isError = true;

      // ❗ إذا كان الخطأ من Circuit Breaker (Open أو Half-Open)
      if (error.message?.includes("CircuitBreaker")) {
        console.log(
          `⛔ Circuit Breaker blocked request to ${selectedServer.name}`,
        );

        // ⚠️ نضع الخادم كـ "غير صحي" مؤقتاً لمنع إرسال طلبات أخرى له
        selectedServer.isHealthy = false;
        selectedServer.weight = 0;
        selectedServer.connections = 0;

        // 🚀 إعادة المحاولة مع خادم آخر (Fallback)
        const fallbackServer = this.findFallbackServer(selectedServer.id);
        if (fallbackServer) {
          console.log(
            `🔄 Retrying request on fallback server: ${fallbackServer.name}`,
          );
          // نعيد محاولة الطلب على الخادم البديل (يمكن استدعاء selectServer مرة أخرى ولكن بحذر لمنع الحلقات اللانهائية)
          // بدلاً من ذلك، نعيد توجيه المستخدم إلى إعادة المحاولة يدوياً
          throw new Error(
            `Service ${selectedServer.name} is currently unavailable (Circuit Breaker). Please try again.`,
          );
        }

        throw new Error(
          `Service ${selectedServer.name} is currently unavailable (Circuit Breaker)`,
        );
      }

      // ❗ أخطاء أخرى (شبكة، مهلة، إلخ)
      this.errors.push(true);
      if (this.errors.length > 20) this.errors.shift();

      // تحديث حالة الخادم
      selectedServer.isHealthy = false;
      selectedServer.weight = 0;
      selectedServer.connections = 0;

      // بث تحديث الحالة
      if (this.io) {
        this.io.emit("full-status", this.getFullStatus());
      }

      throw new Error(
        `Failed to reach server ${selectedServer.name}: ${error.message}`,
      );
    } finally {
      const server = this.servers.find((s) => s.id === selectedServer?.id);
      if (server && server.isHealthy) {
        server.connections = Math.max(0, server.connections - 1);
      }
    }
  }

  // =====================================================
  // 🆕 دالة مساعدة لإيجاد خادم بديل (Fallback)
  // =====================================================
  private findFallbackServer(excludeId: string): RealServer | null {
    const candidates = this.servers.filter(
      (s) => s.id !== excludeId && s.isHealthy && s.weight > 0,
    );
    if (candidates.length === 0) return null;
    // نستخدم Round Robin بسيط للاختيار
    return candidates[this.currentIndex % candidates.length];
  }

  private roundRobin(servers: RealServer[]): RealServer {
    const index = this.currentIndex % servers.length;
    this.currentIndex++;
    return servers[index];
  }

  private weightedRoundRobin(servers: RealServer[]): RealServer {
    const totalWeight = servers.reduce((sum, s) => sum + s.weight, 0);
    let random = Math.random() * totalWeight;
    for (const server of servers) {
      random -= server.weight;
      if (random <= 0) return server;
    }
    return servers[servers.length - 1];
  }

  private leastConnections(servers: RealServer[]): RealServer {
    const minConnections = Math.min(...servers.map((s) => s.connections));
    const candidates = servers.filter((s) => s.connections === minConnections);
    if (candidates.length > 1) {
      const index = this.currentIndex % candidates.length;
      this.currentIndex++;
      return candidates[index];
    }
    return candidates[0];
  }

  private consistentHashing(servers: RealServer[], key: string): RealServer {
    let hash = 0;
    for (let i = 0; i < key.length; i++) {
      hash = (hash << 5) - hash + key.charCodeAt(i);
      hash = hash & hash;
    }
    const index = Math.abs(hash) % servers.length;
    return servers[index];
  }

  reset() {
    this.requestCount = 0;
    this.distribution = {};
    this.currentIndex = 0;
    this.responseTimes = [];
    this.requestTimestamps = [];
    this.errors = [];
    this.lastSelectedServer = "";
    this.startTime = Date.now();
    this.servers.forEach((s) => {
      s.connections = 0;
      s.currentLoad = 0;
      s.isHealthy = true;
      s.weight = s.baseWeight;
    });
    if (this.io) {
      this.io.emit("full-status", this.getFullStatus());
    }
  }

  getServers() {
    return this.servers.map((s) => ({
      id: s.id,
      name: s.name,
      port: s.port,
      isHealthy: s.isHealthy,
      currentLoad: s.currentLoad,
      weight: s.weight,
      connections: s.connections,
    }));
  }
  getCircuitBreaker(serverId: string): CircuitBreaker | undefined {
    return this.circuitBreakers.get(serverId);
  }
  
}
