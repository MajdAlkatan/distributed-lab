// backend/src/services/rabbitmq-producer.service.ts

import amqp from 'amqplib';
import { Server as SocketServer } from 'socket.io';

const RABBITMQ_URL = 'amqp://admin:admin@localhost:5672';
const MAIN_QUEUE = 'main_queue';
const DLX_EXCHANGE = 'dlx_exchange';
const DLX_QUEUE = 'dlx_queue';

export class RabbitMQProducerService {
  private connection: amqp.Connection | null = null;
  private channel: amqp.Channel | null = null;
  private isConnected = false;
  private io?: SocketServer;

  constructor(io?: SocketServer) {
    this.io = io;
    this.connect();
  }

  private async connect() {
    try {
      this.connection = await amqp.connect(RABBITMQ_URL);
      this.channel = await this.connection?.createChannel();

      // ✅ إنشاء التبادل الرئيسي (Direct Exchange)
      await this.channel.assertExchange('main_exchange', 'direct', { durable: true });

      // ✅ إنشاء الطابور الرئيسي مع DLX
      await this.channel.assertQueue(MAIN_QUEUE, {
        durable: true,
        arguments: {
          'x-dead-letter-exchange': DLX_EXCHANGE,
          'x-dead-letter-routing-key': DLX_QUEUE,
        },
      });

      // ✅ ربط الطابور بالتبادل
      await this.channel.bindQueue(MAIN_QUEUE, 'main_exchange', 'main_routing_key');

      // ✅ إنشاء DLX Exchange و DLX Queue
      await this.channel.assertExchange(DLX_EXCHANGE, 'fanout', { durable: true });
      await this.channel.assertQueue(DLX_QUEUE, { durable: true });
      await this.channel.bindQueue(DLX_QUEUE, DLX_EXCHANGE, '');

      this.isConnected = true;
      console.log('✅ RabbitMQ Producer connected');
    } catch (error) {
      console.error('❌ RabbitMQ Producer connection failed:', error);
      setTimeout(() => this.connect(), 5000);
    }
  }

  // نشر رسالة إلى الطابور الرئيسي
  async publish(message: any, routingKey: string = 'main_routing_key'): Promise<boolean> {
    if (!this.isConnected || !this.channel) {
      console.warn('⚠️ RabbitMQ not connected');
      return false;
    }

    try {
      const content = Buffer.from(JSON.stringify({
        ...message,
        timestamp: new Date().toISOString(),
      }));

      const result = this.channel.publish('main_exchange', routingKey, content, {
        persistent: true,
        headers: {
          'x-retry-count': 0,
        },
      });

      if (result) {
        console.log(`📤 RabbitMQ message published: ${message.type || 'unknown'}`);
        if (this.io) {
          this.io.emit('rabbitmq-message', {
            type: 'published',
            message,
            timestamp: new Date().toISOString(),
          });
        }
      }
      return result;
    } catch (error) {
      console.error('❌ Failed to publish message:', error);
      return false;
    }
  }

  // إرسال رسالة إلى DLX (لفشل يدوي)
  async sendToDLX(message: any) {
    if (!this.isConnected || !this.channel) {
      console.warn('⚠️ RabbitMQ not connected');
      return;
    }

    try {
      const content = Buffer.from(JSON.stringify({
        ...message,
        deadLetterReason: 'Manual',
        timestamp: new Date().toISOString(),
      }));

      this.channel.publish(DLX_EXCHANGE, '', content, { persistent: true });
      console.log(`💀 Message sent to DLX: ${message.type || 'unknown'}`);
      
      if (this.io) {
        this.io.emit('rabbitmq-dlx', {
          message,
          timestamp: new Date().toISOString(),
        });
      }
    } catch (error) {
      console.error('❌ Failed to send to DLX:', error);
    }
  }

  async disconnect() {
    if (this.channel) await this.channel.close();
    if (this.connection) await this.connection.close();
    this.isConnected = false;
    console.log('🔌 RabbitMQ Producer disconnected');
  }

  getStatus() {
    return {
      isConnected: this.isConnected,
      queue: MAIN_QUEUE,
      dlxQueue: DLX_QUEUE,
    };
  }
}