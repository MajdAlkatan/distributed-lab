import type { Server } from '../types';

export interface LoadBalancingStrategy {
  selectServer(servers: Server[], key?: string): Server | null;
  getName(): string;
}