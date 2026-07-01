// backend/src/services/kafka-consumer.service.ts

import { Kafka, Consumer } from 'kafkajs';
import { Server as SocketServer } from 'socket.io';

const TOPIC = 'distributed-events';
const GROUP_ID = 'distributed-lab-consumer';

export type EventHandler = (eventType: string, payload: any) => Promise<void>;

export class KafkaConsumerService {
  private consumer: Consumer | null = null;
  private isConnected = false;
  private isEnabled = true;
  private handlers: Map<string, EventHandler[]> = new Map();
  private io?: SocketServer;

  constructor(io?: SocketServer) {
    this.io = io;
    if (process.env.DISABLE_KAFKA === 'true') {
      this.isEnabled = false;
      console.log('⚠️ Kafka disabled by environment variable');
      return;
    }

    try {
      const kafka = new Kafka({
        clientId: 'distributed-lab-backend-consumer',
        brokers: ['localhost:9092'],
      });
      this.consumer = kafka.consumer({ groupId: GROUP_ID });
      this.connect();
    } catch (error) {
      console.warn('⚠️ Kafka Consumer not available, events disabled');
      this.isEnabled = false;
    }
  }

  private async connect() {
    if (!this.isEnabled || !this.consumer) return;
    try {
      await this.consumer.connect();
      this.isConnected = true;
      console.log('✅ Kafka Consumer connected');
      await this.subscribe();
    } catch (error) {
      console.warn('⚠️ Kafka Consumer connection failed, events disabled');
      this.isEnabled = false;
    }
  }

  private async subscribe() {
    if (!this.isConnected || !this.consumer) return;

    await this.consumer.subscribe({ 
      topic: TOPIC, 
      fromBeginning: false 
    });

    await this.consumer.run({
      eachMessage: async ({ topic, partition, message }) => {
        try {
          const value = message.value?.toString();
          if (!value) return;
          const data = JSON.parse(value);
          const { eventType, payload } = data;
          
          console.log(`📥 Kafka event received: ${eventType}`, payload);
          
          // ✅ بث الحدث عبر WebSocket
          if (this.io) {
            this.io.emit('kafka-event', {
              eventType,
              payload,
              timestamp: new Date().toISOString(),
              topic,
            });
          }

          const handlers = this.handlers.get(eventType) || [];
          for (const handler of handlers) {
            try {
              await handler(eventType, payload);
            } catch (error) {
              console.error(`❌ Handler error for ${eventType}:`, error);
            }
          }
        } catch (error) {
          console.error('❌ Failed to process message:', error);
        }
      },
    });

    console.log('📡 Kafka Consumer subscribed and running');
  }

  on(eventType: string, handler: EventHandler) {
    if (!this.handlers.has(eventType)) {
      this.handlers.set(eventType, []);
    }
    this.handlers.get(eventType)!.push(handler);
    console.log(`📋 Registered handler for: ${eventType}`);
  }

  async disconnect() {
    if (this.consumer && this.isConnected) {
      await this.consumer.disconnect();
      this.isConnected = false;
      console.log('🔌 Kafka Consumer disconnected');
    }
  }

  getStatus() {
    return {
      isConnected: this.isConnected,
      isEnabled: this.isEnabled,
      groupId: GROUP_ID,
      topic: TOPIC,
      handlers: Array.from(this.handlers.keys()),
    };
  }
}