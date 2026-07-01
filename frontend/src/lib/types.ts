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
  algorithm: 'round-robin' | 'weighted-round-robin' | 'least-connections' | 'consistent-hashing';
  servers: Server[];
  clientId?: string; // للـ Sticky Sessions
  key?: string; // للـ Consistent Hashing
}

export interface LoadBalancerResponse {
  selectedServer: Server;
  algorithm: string;
  stats: {
    totalRequests: number;
    distribution: Record<string, number>;
  };
}