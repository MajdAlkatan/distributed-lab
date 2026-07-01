// backend/src/services/rabbitmq-consumer.service.ts

import * as amqp from 'amqplib';
import { Server as SocketServer } from 'socket.io';
import { KafkaProducerService } from './kafka-producer.service';

const RABBITMQ_URL = 'amqp://admin:admin@localhost:5672';
const MAIN_QUEUE = 'main_queue';
const DLX_QUEUE = 'dlx_queue';
const MAX_RETRIES = 3;

export class RabbitMQConsumerService {
  private connection: amqp.Connection | null = null;
  private channel: amqp.Channel | null = null;
  private isConnected = false;
  private io?: SocketServer;
  private kafkaProducer?: KafkaProducerService;

  constructor(io?: SocketServer, kafkaProducer?: KafkaProducerService) {
    this.io = io;
    this.kafkaProducer = kafkaProducer;
    this.connect();
  }

  private async connect() {
    try {
      this.connection = await amqp.connect(RABBITMQ_URL);
      this.channel = await this.connection.createChannel();

      // ✅ إنشاء الطابور الرئيسي مع DLX (آمن حتى لو كان Producer لم ينشئه)
      await this.channel.assertQueue(MAIN_QUEUE, {
        durable: true,
        arguments: {
          'x-dead-letter-exchange': 'dlx_exchange',
          'x-dead-letter-routing-key': DLX_QUEUE,
        },
      });

      // ✅ إنشاء DLX Queue
      await this.channel.assertQueue(DLX_QUEUE, { durable: true });

      // ✅ ربط الطابور بالتبادل (آمن)
      await this.channel.bindQueue(MAIN_QUEUE, 'main_exchange', 'main_routing_key');

      console.log('✅ RabbitMQ Queues asserted successfully');

      // استهلاك الرسائل من الطابور الرئيسي
      await this.channel.consume(MAIN_QUEUE, async (msg) => {
        if (!msg) return;

        try {
          const content = JSON.parse(msg.content.toString());
          const retryCount = msg.properties.headers?.['x-retry-count'] || 0;

          console.log(`📥 RabbitMQ message received:`, content);

          const success = await this.processMessage(content);

          if (success) {
            this.channel!.ack(msg);
            console.log(`✅ Message processed successfully`);

            if (this.io) {
              this.io.emit('rabbitmq-message', {
                type: 'processed',
                message: content,
                status: 'success',
                timestamp: new Date().toISOString(),
              });
            }

            if (this.kafkaProducer) {
              await this.kafkaProducer.publishEvent('rabbitmq-processed', {
                message: content,
                timestamp: new Date().toISOString(),
              });
            }
          } else {
            if (retryCount < MAX_RETRIES) {
              const newRetryCount = retryCount + 1;
              console.log(`🔄 Retry ${newRetryCount}/${MAX_RETRIES} for message`);

              this.channel!.publish(
                'main_exchange',
                'main_routing_key',
                msg.content,
                {
                  persistent: true,
                  headers: { 'x-retry-count': newRetryCount },
                }
              );
              this.channel!.ack(msg);
            } else {
              console.log(`💀 Message sent to DLX (max retries exceeded)`);
              this.channel!.nack(msg, false, false);

              if (this.io) {
                this.io.emit('rabbitmq-dlx', {
                  message: content,
                  reason: 'max_retries_exceeded',
                  timestamp: new Date().toISOString(),
                });
              }

              if (this.kafkaProducer) {
                await this.kafkaProducer.publishEvent('rabbitmq-failed', {
                  message: content,
                  reason: 'max_retries_exceeded',
                  timestamp: new Date().toISOString(),
                });
              }
            }
          }
        } catch (error) {
          console.error('❌ Error processing message:', error);
          this.channel!.nack(msg, false, false);
        }
      }, { noAck: false });

      // استهلاك رسائل DLX
      await this.channel.consume(DLX_QUEUE, async (msg) => {
        if (!msg) return;

        try {
          const content = JSON.parse(msg.content.toString());
          console.log(`💀 DLX message received:`, content);

          if (this.io) {
            this.io.emit('rabbitmq-dlx', {
              message: content,
              timestamp: new Date().toISOString(),
            });
          }

          this.channel!.ack(msg);
        } catch (error) {
          console.error('❌ Error processing DLX message:', error);
          this.channel!.ack(msg);
        }
      }, { noAck: false });

      this.isConnected = true;
      console.log('✅ RabbitMQ Consumer connected and listening');
    } catch (error) {
      console.error('❌ RabbitMQ Consumer connection failed:', error);
      setTimeout(() => this.connect(), 5000);
    }
  }

  private async processMessage(message: any): Promise<boolean> {
    if (Math.random() < 0.2) {
      console.log(`❌ Simulated processing failure for:`, message);
      return false;
    }
    await new Promise(resolve => setTimeout(resolve, 100));
    return true;
  }

  async disconnect() {
    if (this.channel) await this.channel.close();
    if (this.connection) await this.connection.close();
    this.isConnected = false;
    console.log('🔌 RabbitMQ Consumer disconnected');
  }

  getStatus() {
    return {
      isConnected: this.isConnected,
      queue: MAIN_QUEUE,
      dlxQueue: DLX_QUEUE,
      maxRetries: MAX_RETRIES,
    };
  }
}