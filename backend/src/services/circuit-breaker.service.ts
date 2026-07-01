// backend/src/services/circuit-breaker.service.ts

export type CircuitBreakerState = 'closed' | 'open' | 'half-open';

export interface CircuitBreakerConfig {
  failureThreshold: number;   // عدد الفشل المتتالي لفتح الدائرة
  timeout: number;            // مدة الانتظار قبل المحاولة مرة أخرى (ms)
  halfOpenMaxAttempts: number; // عدد المحاولات في حالة Half-Open
}

export class CircuitBreaker {
  private state: CircuitBreakerState = 'closed';
  private failureCount = 0;
  private successCount = 0;
  private lastFailureTime: number | null = null;
  private config: CircuitBreakerConfig;

  constructor(config?: Partial<CircuitBreakerConfig>) {
    this.config = {
      failureThreshold: 3,
      timeout: 10000,          // 10 ثوانٍ
      halfOpenMaxAttempts: 1,
      ...config,
    };
  }

  // الحصول على الحالة الحالية
  getState(): CircuitBreakerState {
    // إذا كانت Open ومر الوقت، ننتقل إلى Half-Open تلقائياً
    if (this.state === 'open' && this.lastFailureTime) {
      const elapsed = Date.now() - this.lastFailureTime;
      if (elapsed > this.config.timeout) {
        this.state = 'half-open';
        this.successCount = 0;
        console.log(`🔓 Circuit Breaker → HALF-OPEN (after timeout)`);
      }
    }
    return this.state;
  }

  // تنفيذ طلب (يُستدعى قبل إرسال الطلب الفعلي)
  async call<T>(fn: () => Promise<T>): Promise<T> {
    const currentState = this.getState();

    // Open: رفض فوري
    if (currentState === 'open') {
      throw new Error('CircuitBreaker is OPEN');
    }

    // Half-Open: نسمح بطلب واحد فقط (إذا كان هناك طلب قيد التنفيذ، نرفض)
    if (currentState === 'half-open') {
      // نسمح بطلب واحد فقط في كل مرة
      if (this.successCount >= this.config.halfOpenMaxAttempts) {
        throw new Error('CircuitBreaker HALF-OPEN: only one attempt allowed');
      }
      this.successCount++;
    }

    try {
      const result = await fn();
      // نجاح الطلب
      this.onSuccess();
      return result;
    } catch (error) {
      // فشل الطلب
      this.onFailure();
      throw error;
    }
  }

  private onSuccess() {
    if (this.state === 'half-open') {
      // إذا نجح في Half-Open → نغلق الدائرة
      console.log('✅ Circuit Breaker → CLOSED (recovered)');
      this.state = 'closed';
      this.failureCount = 0;
      this.successCount = 0;
      this.lastFailureTime = null;
    } else {
      // في Closed: نعيد ضبط عداد الفشل
      this.failureCount = 0;
    }
  }

  private onFailure() {
    if (this.state === 'half-open') {
      // فشل في Half-Open → نفتح الدائرة مرة أخرى
      console.log('❌ Circuit Breaker → OPEN (failed in half-open)');
      this.state = 'open';
      this.lastFailureTime = Date.now();
      this.successCount = 0;
      return;
    }

    // في Closed: نزيد عداد الفشل
    this.failureCount++;
    if (this.failureCount >= this.config.failureThreshold) {
      console.log(`🚨 Circuit Breaker → OPEN (failures: ${this.failureCount})`);
      this.state = 'open';
      this.lastFailureTime = Date.now();
    }
  }

  // إعادة ضبط يدوي (مثلاً عند إعادة تشغيل النظام)
  reset() {
    this.state = 'closed';
    this.failureCount = 0;
    this.successCount = 0;
    this.lastFailureTime = null;
    console.log('🔄 Circuit Breaker reset to CLOSED');
  }

  // الحصول على معلومات الحالة (للـ WebSocket)
  getStatus() {
    return {
      state: this.getState(),
      failureCount: this.failureCount,
      lastFailureTime: this.lastFailureTime,
    };
  }
}