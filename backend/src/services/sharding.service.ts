// backend/src/services/sharding.service.ts

import axios from 'axios';
import { Shard, ShardDistribution, ShardRequest } from '../types';
import { Server as SocketServer } from 'socket.io';

export class ShardingService {
  private shards: Shard[] = [];
  private io?: SocketServer;

  constructor(io?: SocketServer) {
    this.io = io;
    // تهيئة الشاردات بناءً على خوادمنا الثلاثة
    this.shards = [
      { id: 's1', name: 'Server A', port: 3001, rangeStart: 0, rangeEnd: 333, records: 0, keys: [] },
      { id: 's2', name: 'Server B', port: 3002, rangeStart: 334, rangeEnd: 666, records: 0, keys: [] },
      { id: 's3', name: 'Server C', port: 3003, rangeStart: 667, rangeEnd: 999, records: 0, keys: [] },
    ];
    // تحديث الإحصائيات كل 5 ثوانٍ
    setInterval(() => this.refreshStats(), 5000);
  }

  // تحديث إحصائيات السجلات من كل خادم
  private async refreshStats() {
    for (const shard of this.shards) {
      try {
        const response = await axios.get(`http://localhost:${shard.port}/shard/stats`);
        shard.records = response.data.records || 0;
        shard.keys = response.data.keys || [];
      } catch (error) {
        console.log(`⚠️ Shard ${shard.name} not available`);
      }
    }
    if (this.io) {
      this.io.emit('shard-distribution', this.getDistribution());
    }
  }

  // اختيار الشارد بناءً على نوع التجزئة
  selectShard(request: ShardRequest): Shard {
    const { key, shardingType } = request;

    switch (shardingType) {
      case 'range':
        return this.rangeBasedShard(key);
      case 'hash':
        return this.hashBasedShard(key);
      case 'consistent':
        return this.consistentShard(key);
      default:
        return this.shards[0];
    }
  }

  // Range-Based: تقسيم حسب النطاق العددي للمفتاح
  private rangeBasedShard(key: string): Shard {
    const numericKey = this.extractNumericKey(key);
    for (const shard of this.shards) {
      if (shard.rangeStart !== undefined && shard.rangeEnd !== undefined) {
        if (numericKey >= shard.rangeStart && numericKey <= shard.rangeEnd) {
          return shard;
        }
      }
    }
    return this.shards[0];
  }

  // Hash-Based: استخدام دالة تجزئة مع modulo
  private hashBasedShard(key: string): Shard {
    let hash = 0;
    for (let i = 0; i < key.length; i++) {
      hash = (hash << 5) - hash + key.charCodeAt(i);
      hash = hash & hash;
    }
    const index = Math.abs(hash) % this.shards.length;
    return this.shards[index];
  }

  // Consistent Hashing (محاكاة باستخدام hash ثم اختيار الأقرب)
  private consistentShard(key: string): Shard {
    // نستخدم نفس دالة التجزئة ثم نختار حسب النطاق (محاكاة للحلقة)
    const hash = this.hashString(key);
    const ringSize = 360; // حلقة من 0-359
    const step = ringSize / this.shards.length;
    const position = hash % ringSize;
    const shardIndex = Math.floor(position / step) % this.shards.length;
    return this.shards[shardIndex];
  }

  private extractNumericKey(key: string): number {
    // استخراج الرقم من المفتاح (مثلاً "user-123" → 123)
    const match = key.match(/\d+/);
    return match ? parseInt(match[0], 10) : 0;
  }

  private hashString(str: string): number {
    let hash = 0;
    for (let i = 0; i < str.length; i++) {
      hash = (hash << 5) - hash + str.charCodeAt(i);
      hash = hash & hash;
    }
    return Math.abs(hash);
  }

  // كتابة سجل في الشارد
  async writeRecord(key: string, value: any, shardingType: 'range' | 'hash' | 'consistent' = 'hash'): Promise<any> {
    const shard = this.selectShard({ key, value, shardingType });
    try {
      const response = await axios.post(`http://localhost:${shard.port}/shard/write`, {
        key,
        value,
        shardingType,
      });
      // تحديث الإحصائيات
      await this.refreshStats();
      return response.data;
    } catch (error) {
      console.error(`❌ Failed to write to shard ${shard.name}:`, error);
      throw error;
    }
  }

  // قراءة سجل من الشارد
  async readRecord(key: string, shardingType: 'range' | 'hash' | 'consistent' = 'hash'): Promise<any> {
    const shard = this.selectShard({ key, value: null, shardingType });
    try {
      const response = await axios.get(`http://localhost:${shard.port}/shard/read/${key}`);
      return response.data;
    } catch (error) {
      console.error(`❌ Failed to read from shard ${shard.name}:`, error);
      throw error;
    }
  }

  // الحصول على توزيع الشاردات
  getDistribution(): ShardDistribution {
    return {
      shards: this.shards,
      totalRecords: this.shards.reduce((sum, s) => sum + s.records, 0),
      shardingType: 'hash', // يمكن تغييرها ديناميكياً
    };
  }

  // إعادة ضبط البيانات
  async reset() {
    for (const shard of this.shards) {
      try {
        await axios.post(`http://localhost:${shard.port}/shard/reset`);
      } catch (error) {
        // تجاهل
      }
    }
    await this.refreshStats();
  }
}