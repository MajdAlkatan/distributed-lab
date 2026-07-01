export interface Server {
  id: string;
  name: string;
  port: number;
  isHealthy: boolean;
  currentLoad: number;
  weight: number;
  connections: number;
}

export interface LoadBalancerRequest {
  algorithm:
    | "round-robin"
    | "weighted-round-robin"
    | "least-connections"
    | "consistent-hashing";
  servers?: Server[];
  clientId?: string;
  key?: string;
}

export interface LoadBalancerResponse {
  selectedServer: Server;
  algorithm: string;
  stats: {
    totalRequests: number;
    distribution: Record<string, number>;
  };
}

export interface CircuitBreakerStatus {
  serverId: string;
  state: "closed" | "open" | "half-open";
  failureCount: number;
  lastFailureTime: number | null;
}

// backend/src/types.ts

export interface SagaStep {
  id: string;
  name: string;
  action: () => Promise<any>;
  compensation: () => Promise<any>;
  status: "pending" | "completed" | "failed" | "compensated";
}

export interface SagaTransaction {
  id: string;
  steps: SagaStep[];
  currentStep: number;
  status: "running" | "completed" | "failed" | "compensating" | "compensated";
  error?: string;
}

// أنواع أحداث Saga
export interface SagaEvent {
  type:
    | "BOOK_TICKET"
    | "TICKET_BOOKED"
    | "PROCESS_PAYMENT"
    | "PAYMENT_SUCCESS"
    | "PAYMENT_FAILED"
    | "SEND_NOTIFICATION"
    | "NOTIFICATION_SENT"
    | "CANCEL_BOOKING"
    | "BOOKING_CANCELLED";
  transactionId: string;
  payload: any;
  timestamp: string;
}




export interface Shard {
  id: string;           // s1, s2, s3
  name: string;         // Server A, B, C
  port: number;
  rangeStart?: number;  // للـ Range-Based
  rangeEnd?: number;
  records: number;      // عدد السجلات المخزنة
  keys: string[];       // المفاتيح المخزنة (للتوضيح)
}

export interface ShardDistribution {
  shards: Shard[];
  totalRecords: number;
  shardingType: 'range' | 'hash' | 'consistent';
}

export interface ShardRequest {
  key: string;
  value: any;
  shardingType: 'range' | 'hash' | 'consistent';
}