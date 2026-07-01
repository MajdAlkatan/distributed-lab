// servers/src/grpc-server.ts

import * as grpc from '@grpc/grpc-js';
import * as protoLoader from '@grpc/proto-loader';
import * as path from 'path';

// تحميل ملف proto
const PROTO_PATH = path.join(__dirname, '../../proto/calculator.proto');

const packageDefinition = protoLoader.loadSync(PROTO_PATH, {
  keepCase: true,
  longs: String,
  enums: String,
  defaults: true,
  oneofs: true,
});

const proto = grpc.loadPackageDefinition(packageDefinition) as any;

// تنفيذ الخدمات
const server = new grpc.Server();

// 1. Unary RPC: جمع رقمين
const add = (call: any, callback: any) => {
  const { a, b } = call.request;
  const result = a + b;
  console.log(`📐 [gRPC] Add: ${a} + ${b} = ${result}`);
  callback(null, { result });
};

// 2. Server Streaming: فيبوناتشي
const fibonacci = (call: any) => {
  const { n } = call.request;
  console.log(`🌀 [gRPC] Fibonacci: n=${n}`);
  let a = 0, b = 1;
  for (let i = 0; i < n; i++) {
    call.write({ number: a });
    [a, b] = [b, a + b];
  }
  call.end();
};

// 3. Client Streaming: حساب المتوسط
const average = (call: any, callback: any) => {
  let sum = 0;
  let count = 0;
  
  call.on('data', (request: any) => {
    sum += request.value;
    count++;
    console.log(`📊 [gRPC] Average: received ${request.value} (${count} values)`);
  });
  
  call.on('end', () => {
    const avg = count > 0 ? sum / count : 0;
    console.log(`📊 [gRPC] Average: ${avg} (${count} values)`);
    callback(null, { average: avg, count });
  });
};

// 4. Bidirectional Streaming: دردشة
const chat = (call: any) => {
  console.log('💬 [gRPC] Chat started');
  
  call.on('data', (request: any) => {
    const { user, message } = request;
    console.log(`💬 [gRPC] ${user}: ${message}`);
    
    // الرد على الرسالة
    call.write({
      user: 'Server',
      message: `Received: "${message}"`,
      timestamp: new Date().toISOString(),
    });
  });
  
  call.on('end', () => {
    console.log('💬 [gRPC] Chat ended');
    call.end();
  });
};

// تسجيل الخدمات
server.addService(proto.calculator.Calculator.service, {
  add,
  fibonacci,
  average,
  chat,
});

// بدء الخادم
const PORT = 50051;
server.bindAsync(
  `0.0.0.0:${PORT}`,
  grpc.ServerCredentials.createInsecure(),
  (error, port) => {
    if (error) {
      console.error('❌ gRPC server failed:', error);
      return;
    }
    server.start();
    console.log(`🚀 gRPC server running on port ${port}`);
  }
);