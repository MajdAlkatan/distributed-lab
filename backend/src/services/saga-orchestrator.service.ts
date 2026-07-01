// backend/src/services/saga-orchestrator.service.ts

import axios from 'axios';
import { KafkaProducerService } from './kafka-producer.service';
import { Server as SocketServer } from 'socket.io';

export interface SagaStep {
  name: string;
  action: () => Promise<any>;
  compensation: () => Promise<any>;
  status: 'pending' | 'completed' | 'failed';
}

export interface SagaTransaction {
  id: string;
  status: 'running' | 'completed' | 'failed' | 'compensating' | 'compensated';
  steps: SagaStep[];
  currentStepIndex: number;
  error?: string;
}

export class SagaOrchestratorService {
  private transactions: Map<string, SagaTransaction> = new Map();
  private io?: SocketServer;
  private kafkaProducer?: KafkaProducerService;

  constructor(io?: SocketServer, kafkaProducer?: KafkaProducerService) {
    this.io = io;
    this.kafkaProducer = kafkaProducer;
  }

  // بدء معاملة جديدة
  async startSaga(userId: string, ticketId: string): Promise<SagaTransaction> {
    const transactionId = `saga-${Date.now()}-${Math.random().toString(36).slice(2, 6)}`;
    
    console.log(`🚀 Starting Saga: ${transactionId}`);
    
    // تعريف خطوات Saga مع عملياتها التعويضية
    const steps: SagaStep[] = [
      {
        name: 'book_ticket',
        action: async () => {
          return await this.callServer('/saga/book', { userId, ticketId, transactionId });
        },
        compensation: async () => {
          return await this.callServer('/saga/cancel-booking', { userId, ticketId, transactionId });
        },
        status: 'pending',
      },
      {
        name: 'process_payment',
        action: async () => {
          return await this.callServer('/saga/payment', { userId, ticketId, transactionId, amount: 100 });
        },
        compensation: async () => {
          return await this.callServer('/saga/refund', { userId, ticketId, transactionId, amount: 100 });
        },
        status: 'pending',
      },
      {
        name: 'send_notification',
        action: async () => {
          return await this.callServer('/saga/notification', { userId, ticketId, transactionId });
        },
        compensation: async () => {
          // لا حاجة لتعويض الإشعار (غير حرج)
          return Promise.resolve({ success: true });
        },
        status: 'pending',
      },
    ];

    const transaction: SagaTransaction = {
      id: transactionId,
      status: 'running',
      steps,
      currentStepIndex: 0,
    };

    this.transactions.set(transactionId, transaction);
    await this.broadcastTransaction(transaction);

    // تنفيذ Saga
    await this.executeSaga(transactionId);

    return transaction;
  }

  // تنفيذ Saga خطوة بخطوة
  private async executeSaga(transactionId: string): Promise<void> {
    const transaction = this.transactions.get(transactionId);
    if (!transaction) return;

    const { steps } = transaction;

    for (let i = transaction.currentStepIndex; i < steps.length; i++) {
      const step = steps[i];
      
      try {
        console.log(`📍 Executing step: ${step.name} (${transactionId})`);
        step.status = 'pending';
        await this.broadcastTransaction(transaction);

        const result = await step.action();
        
        step.status = 'completed';
        transaction.currentStepIndex = i + 1;
        await this.broadcastTransaction(transaction);

        // نشر حدث نجاح عبر Kafka
        await this.publishEvent(`${step.name}_success`, {
          transactionId,
          step: step.name,
          result,
        });

        console.log(`✅ Step ${step.name} completed (${transactionId})`);
        
      } catch (error: any) {
        console.error(`❌ Step ${step.name} failed (${transactionId}):`, error.message);
        step.status = 'failed';
        transaction.status = 'failed';
        transaction.error = error.message;
        await this.broadcastTransaction(transaction);

        // ✅ تنفيذ عملية التعويض (Compensation)
        await this.compensate(transactionId);
        return;
      }
    }

    // كل الخطوات نجحت
    transaction.status = 'completed';
    await this.broadcastTransaction(transaction);
    console.log(`🎉 Saga ${transactionId} completed successfully!`);
    
    await this.publishEvent('saga_completed', {
      transactionId,
      status: 'completed',
    });
  }

  // التعويض: تنفيذ العمليات التعويضية بالترتيب العكسي
  private async compensate(transactionId: string): Promise<void> {
    const transaction = this.transactions.get(transactionId);
    if (!transaction) return;

    console.log(`🔄 Compensating Saga: ${transactionId}`);
    transaction.status = 'compensating';
    await this.broadcastTransaction(transaction);

    const { steps } = transaction;
    
    // نبدأ من الخطوة الفاشلة ونتجه للخلف
    const failedIndex = steps.findIndex(s => s.status === 'failed');
    const stepsToCompensate = steps.slice(0, failedIndex + 1).reverse();

    for (const step of stepsToCompensate) {
      try {
        console.log(`↩️ Compensating step: ${step.name} (${transactionId})`);
        await step.compensation();
        await this.publishEvent(`${step.name}_compensated`, {
          transactionId,
          step: step.name,
        });
        console.log(`✅ Step ${step.name} compensated (${transactionId})`);
      } catch (error: any) {
        console.error(`❌ Compensation failed for ${step.name}:`, error.message);
        // في حالة فشل التعويض، نُسجل خطأ ونستمر (لن نوقف النظام)
      }
    }

    transaction.status = 'compensated';
    await this.broadcastTransaction(transaction);
    console.log(`🔄 Saga ${transactionId} compensated`);

    await this.publishEvent('saga_compensated', {
      transactionId,
      status: 'compensated',
    });
  }

  // استدعاء خادم عشوائي من الخوادم الثلاثة (موزع)
  private async callServer(endpoint: string, data: any): Promise<any> {
    // اختيار خادم عشوائي (Round Robin بسيط)
    const ports = [3001, 3002, 3003];
    const port = ports[Math.floor(Math.random() * ports.length)];
    const url = `http://localhost:${port}${endpoint}`;
    
    const response = await axios.post(url, data, { timeout: 5000 });
    return response.data;
  }

  private async publishEvent(type: string, data: any) {
    if (this.kafkaProducer) {
      await this.kafkaProducer.publishEvent(`saga-${type}`, data);
    }
  }

  private async broadcastTransaction(transaction: SagaTransaction) {
    if (this.io) {
      this.io.emit('saga-transaction', transaction);
    }
  }

  getTransaction(id: string): SagaTransaction | undefined {
    return this.transactions.get(id);
  }

  getAllTransactions(): SagaTransaction[] {
    return Array.from(this.transactions.values());
  }
}