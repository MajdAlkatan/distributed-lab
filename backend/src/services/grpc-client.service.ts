// backend/src/services/grpc-client.service.ts

import * as grpc from '@grpc/grpc-js';
import * as protoLoader from '@grpc/proto-loader';
import * as path from 'path';
import { Server as SocketServer } from 'socket.io';

const PROTO_PATH = path.join(__dirname, '../../proto/calculator.proto');

export class GrpcClientService {
  private client: any;
  private io?: SocketServer;

  constructor(io?: SocketServer) {
    this.io = io;
    
    const packageDefinition = protoLoader.loadSync(PROTO_PATH, {
      keepCase: true,
      longs: String,
      enums: String,
      defaults: true,
      oneofs: true,
    });

    const proto = grpc.loadPackageDefinition(packageDefinition) as any;
    
    this.client = new proto.calculator.Calculator(
      'localhost:50051',
      grpc.credentials.createInsecure()
    );
    
    console.log('✅ gRPC Client connected to localhost:50051');
  }

  // Unary Call: جمع رقمين
  async add(a: number, b: number): Promise<number> {
    return new Promise((resolve, reject) => {
      this.client.add({ a, b }, (error: any, response: any) => {
        if (error) {
          reject(error);
          return;
        }
        resolve(response.result);
      });
    });
  }

  // Server Streaming: فيبوناتشي
  async fibonacci(n: number): Promise<number[]> {
    return new Promise((resolve, reject) => {
      const result: number[] = [];
      const call = this.client.fibonacci({ n });
      
      call.on('data', (response: any) => {
        result.push(response.number);
        if (this.io) {
          this.io.emit('grpc-fibonacci', { number: response.number, n });
        }
      });
      
      call.on('end', () => {
        resolve(result);
      });
      
      call.on('error', (error: any) => {
        reject(error);
      });
    });
  }

  // Client Streaming: حساب المتوسط
  async average(values: number[]): Promise<{ average: number; count: number }> {
    return new Promise((resolve, reject) => {
      const call = this.client.average((error: any, response: any) => {
        if (error) {
          reject(error);
          return;
        }
        resolve({ average: response.average, count: response.count });
      });
      
      for (const value of values) {
        call.write({ value });
      }
      call.end();
    });
  }

  // Bidirectional Streaming: الدردشة
  async chat(messages: Array<{ user: string; message: string }>): Promise<string[]> {
    return new Promise((resolve, reject) => {
      const replies: string[] = [];
      const call = this.client.chat();
      
      call.on('data', (response: any) => {
        replies.push(`${response.user}: ${response.message}`);
        if (this.io) {
          this.io.emit('grpc-chat', { user: response.user, message: response.message });
        }
      });
      
      call.on('end', () => {
        resolve(replies);
      });
      
      call.on('error', (error: any) => {
        reject(error);
      });
      
      for (const msg of messages) {
        call.write({ user: msg.user, message: msg.message, timestamp: new Date().toISOString() });
      }
      call.end();
    });
  }

  getStatus() {
    return {
      connected: true,
      endpoint: 'localhost:50051',
    };
  }
}