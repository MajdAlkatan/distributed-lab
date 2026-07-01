/* eslint-disable @typescript-eslint/no-unused-vars */
/* eslint-disable prefer-const */
import type { Server } from '../types';
import type { LoadBalancingStrategy } from './base-strategy';

export class WeightedRoundRobinStrategy implements LoadBalancingStrategy {
  private currentIndex = 0;
  private gcd = 0;
  private maxWeight = 0;

  selectServer(servers: Server[], key?: string): Server | null {
    const healthyServers = servers.filter(s => s.isHealthy && s.weight > 0);
    if (healthyServers.length === 0) return null;

    // حساب GCD لإنتاج توزيع متساوي (Smooth WRR)
    this.gcd = this.calculateGCD(healthyServers.map(s => s.weight));
    this.maxWeight = Math.max(...healthyServers.map(s => s.weight));

    let totalWeight = healthyServers.reduce((sum, s) => sum + s.weight, 0);
    if (totalWeight === 0) return null;

    // Smooth Weighted Round Robin (Nginx style)
    while (true) {
      const server = healthyServers[this.currentIndex % healthyServers.length];
      if (server.weight >= this.gcd) {
        const selected = server;
        this.currentIndex++;
        return selected;
      }
      this.currentIndex++;
    }
  }

  private calculateGCD(weights: number[]): number {
    const gcd = (a: number, b: number): number => (b === 0 ? a : gcd(b, a % b));
    return weights.reduce((a, b) => gcd(a, b));
  }

  getName(): string {
    return 'Weighted Round Robin';
  }
}