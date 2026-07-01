// backend/src/services/kafka-producer.service.ts

import { Kafka, Producer, Partitioners } from 'kafkajs';

const TOPIC = 'distributed-events';

export class KafkaProducerService {
  private producer: Producer | null = null;
  private isConnected = false;
  private isEnabled = true;

  constructor() {
    if (process.env.DISABLE_KAFKA === 'true') {
      this.isEnabled = false;
      console.log('⚠️ Kafka disabled by environment variable');
      return;
    }

    try {
      const kafka = new Kafka({
        clientId: 'distributed-lab-backend',
        brokers: ['localhost:9092'],
      });
      this.producer = kafka.producer({
        createPartitioner: Partitioners.DefaultPartitioner,
      });
      this.connect();
    } catch (error) {
      console.warn('⚠️ Kafka not available, events will be disabled');
      this.isEnabled = false;
    }
  }

  private async connect() {
    if (!this.isEnabled || !this.producer) return;
    try {
      await this.producer.connect();
      this.isConnected = true;
      console.log('✅ Kafka Producer connected');
    } catch (error) {
      console.warn('⚠️ Kafka Producer connection failed, events disabled');
      this.isEnabled = false;
    }
  }

  async publishEvent(eventType: string, payload: any): Promise<void> {
    if (!this.isEnabled || !this.isConnected || !this.producer) {
      return;
    }

    try {
      await this.producer.send({
        topic: TOPIC,
        messages: [
          {
            key: eventType,
            value: JSON.stringify({
              eventType,
              payload,
              timestamp: new Date().toISOString(),
              source: 'load-balancer',
            }),
          },
        ],
      });
      console.log(`📤 Kafka event published: ${eventType}`);
    } catch (error) {
      console.error('❌ Failed to publish event:', error);
    }
  }

  async disconnect() {
    if (this.producer && this.isConnected) {
      await this.producer.disconnect();
      this.isConnected = false;
      console.log('🔌 Kafka Producer disconnected');
    }
  }
}