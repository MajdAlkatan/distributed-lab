/* eslint-disable @typescript-eslint/no-unused-vars */
import type { Server } from '../types';
import type { LoadBalancingStrategy } from './base-strategy';

export class RoundRobinStrategy implements LoadBalancingStrategy {
  private currentIndex = 0;

  selectServer(servers: Server[], key?: string): Server | null {
    const healthyServers = servers.filter(s => s.isHealthy);
    if (healthyServers.length === 0) return null;

    this.currentIndex = this.currentIndex % healthyServers.length;
    const selected = healthyServers[this.currentIndex];
    this.currentIndex++;
    return selected;
  }

  getName(): string {
    return 'Round Robin';
  }
}