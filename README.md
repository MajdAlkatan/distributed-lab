# 📦 Distributed Systems Lab - المشروع النهائي

## 🎯 نظرة عامة (Overview)

هذا المشروع هو **منصة مختبرية متكاملة (Full Lab Platform)** لمادة "الأنظمة الموزعة"، تم تطويره لتطبيق جميع المفاهيم الأساسية التي تم دراستها في المادة عملياً. المشروع يحاكي بيئة إنتاجية حقيقية تحتوي على خوادم موزعة، موازن أحمال، أنظمة توافق (Consensus)، وسيط رسائل، ومعاملات موزعة.

**الفكرة الأساسية:** بدلاً من كتابة أكاديمية نظرية، قمنا ببناء نظام حقيقي يتكون من:
- **3 خوادم حقيقية** (Server A, B, C) تعمل على منافذ منفصلة (3001, 3002, 3003).
- **خادم مركزي (Backend)** يعمل كموازن أحمال، منسق، ووسيط.
- **واجهة مستخدم (Frontend)** تعرض جميع المقاييس والتحديثات في الوقت الفعلي عبر WebSocket.

---

## 🛠️ التقنيات المستخدمة (Tech Stack)

| الطبقة | التقنية |
| :--- | :--- |
| **الواجهة الأمامية** | React 18 + TypeScript + Vite |
| **الخادم الخلفي** | Node.js + Express + TypeScript |
| **الخوادم الموزعة** | Node.js (3 نسخ مستقلة) |
| **الاتصال الفوري** | Socket.IO (WebSocket) |
| **وسيط الرسائل** | Apache Kafka + Zookeeper (Docker) |
| **طوابير المهام** | RabbitMQ + DLX (Docker) |
| **الاتصال عالي الأداء** | gRPC + Protobuf |
| **التنسيق والإدارة** | Docker Compose |
| **اللغة** | TypeScript (كامل المشروع) |

---

## 📁 هيكل المشروع (Project Structure)

```
distributed-lab/
├── backend/                      # الخادم الخلفي (موازن الأحمال، Orchestrator)
│   ├── proto/                    # ملفات Protobuf لـ gRPC
│   ├── src/
│   │   ├── routes/               # نقاط نهاية REST API
│   │   ├── services/             # الخدمات الأساسية
│   │   │   ├── load-balancer.service.ts
│   │   │   ├── circuit-breaker.service.ts
│   │   │   ├── saga-orchestrator.service.ts
│   │   │   ├── sharding.service.ts
│   │   │   ├── kafka-producer.service.ts
│   │   │   ├── kafka-consumer.service.ts
│   │   │   ├── rabbitmq-producer.service.ts
│   │   │   ├── rabbitmq-consumer.service.ts
│   │   │   └── grpc-client.service.ts
│   │   ├── server.ts             # نقطة الدخول الرئيسية
│   │   └── types.ts              # تعريفات الأنواع
│   ├── package.json
│   └── tsconfig.json
│
├── servers/                      # الخوادم الحقيقية (3 عقد)
│   └── src/
│       ├── server.ts             # خادم HTTP مع Health Check
│       ├── raft.ts               # منطق خوارزمية Raft
│       └── grpc-server.ts        # خادم gRPC
│
├── frontend/                     # واجهة المستخدم (React)
│   └── src/
│       ├── hooks/
│       │   └── useWebSocket.ts   # اتصال WebSocket
│       ├── App.tsx               # المكون الرئيسي
│       └── App.css               # التصميم العصري
│
├── postman/                      # مجموعة اختبارات Postman
│   └── Distributed_Systems_Lab_API.postman_collection.json
│
├── docker-compose.yml            # تشغيل Kafka, Zookeeper, RabbitMQ
└── README.md                     # هذا الملف
```

---

## ✅ ما الذي أنجزناه؟ (قائمة التاسكات المكتملة)

لقد قمنا بتنفيذ **10 تاسكات رئيسية** من قائمة المهام، تغطي جميع جوانب الأنظمة الموزعة:

### 1. 🔄 #FE-1: موازن الأحمال التكيفي (Load Balancer)
- **الخوارزميات المنفذة:**
  - **Round Robin:** توزيع الطلبات بالتساوي بالتناوب.
  - **Weighted Round Robin:** توزيع حسب الوزن (الخادم الأقوى وزنه أكبر).
  - **Least Connections:** إرسال الطلب للخادم الأقل اتصالات نشطة (مع `Tie-breaker`).
  - **Consistent Hashing:** توزيع بناءً على مفتاح (مثلاً `user-id`) مع حلقة تجزئة وهمية.
- **الميزات الإضافية:**
  - **الأوزان الديناميكية:** يتغير وزن الخادم تلقائياً حسب حمله (Load).
  - **توزيع الطلبات:** يعرض الرسم البياني عدد الطلبات لكل خادم.

### 2. 📡 #FE-6 + #FE-7: WebSocket والمراقبة (Real-time & Heartbeat)
- **اتصال WebSocket فوري:** بدلاً من Polling التقليدي، يتم بث تحديثات الخوادم كل 2 ثانية.
- **مؤشر الاتصال:** يعرض `🟢 متصل مباشرة` عند نجاح الاتصال.
- **نبضات القلب (Heartbeat):** الخادم الخلفي يفحص صحة الخوادم كل 3 ثوانٍ عبر `/health`.
- **المقاييس المعروضة:**
  - متوسط زمن الاستجابة (Avg Response Time).
  - الإنتاجية (Throughput) - عدد الطلبات في آخر 5 ثوانٍ.
  - نسبة الأخطاء (Error Rate).

### 3. 👑 #BE-5: خوارزمية Raft (الإجماع الموزع)
- **انتخاب القائد (Leader Election):** الخوادم تنتخب قائداً تلقائياً عند بدء التشغيل أو عند فشل القائد.
- **تكرار السجل (Log Replication):** القائد يوزع الأوامر (مثل `REQUEST: Server A`) على جميع التوابع.
- **حالات العقد:** `Follower`، `Candidate`، `Leader` معروضة في الواجهة.
- **المصطلح (Term):** يظهر رقم المصطلح الحالي ويزداد عند إعادة الانتخاب.
- **عدد الإدخالات:** يعرض عدد الأوامر المسجلة في السجل الموزع.

### 4. 📨 #BE-1: Kafka (وسيط الرسائل)
- **Producer:** ينشر أحداث `server-request` عند كل طلب يمر عبر موازن الأحمال.
- **Consumer:** يستهلك الأحداث ويعالجها (يسجلها في الكونسول).
- **التكامل مع WebSocket:** يتم بث الأحداث مباشرة إلى الواجهة تحت قسم `📨 أحداث Kafka`.
- **الموضوع (Topic):** `distributed-events`.
- **Kafka UI:** واجهة رسومية لعرض المواضيع والرسائل على `http://localhost:8080`.

### 5. 🛡️ #BE-3: Circuit Breaker (قاطع الدائرة)
- **آلة الحالات (State Machine):**
  - **Closed:** الخادم يعمل طبيعياً، يتم إرسال الطلبات.
  - **Open:** بعد 3 محاولات فاشلة، يتم إيقاف إرسال الطلبات للخادم لمدة 10 ثوانٍ (Fail Fast).
  - **Half-Open:** بعد انتهاء المهلة، يُسمح بطلب اختبار واحد. إذا نجح → `Closed`، وإلا → `Open`.
- **العرض:** يظهر حالة كل خادم (`CLOSED`, `OPEN`, `HALF-OPEN`) مع عدد مرات الفشل في الواجهة.

### 6. 🎯 #BE-4: Saga (المعاملة الموزعة)
- **النمط المستخدم:** Orchestration (وجود منسق مركزي) في الـ Backend.
- **خطوات المعاملة (ثلاث خطوات):**
  1. **حجز التذكرة** (Booking) → على Server A.
  2. **معالجة الدفع** (Payment) → على Server B.
  3. **إرسال إشعار** (Notification) → على Server C.
- **التعويض (Compensation):** إذا فشلت أي خطوة، يتم تنفيذ العمليات العكسية بالترتيب العكسي (إلغاء الحجز، استرداد المبلغ).
- **المحاكاة:** نسبة فشل عشوائية (10%-15%) لتوضيح آلية التراجع.
- **العرض:** تظهر المعاملات وحالتها (`Running`, `Completed`, `Compensated`) في الواجهة.

### 7. 🗂️ #BE-2: Sharding (تجزئة البيانات)
- **ثلاث استراتيجيات لتوزيع البيانات:**
  - **Range-Based:** توزيع حسب نطاق المفتاح الرقمي (مثلاً 0-333 على Server A، 334-666 على Server B...).
  - **Hash-Based:** استخدام `hash(key) % N` لتوزيع متساوي.
  - **Consistent Hashing:** محاكاة توزيع على حلقة (لتقليل إعادة التوزيع عند إضافة عقد).
- **التخزين:** كل خادم يخزن البيانات محلياً في الذاكرة (`shardData`).
- **العرض:** يعرض عدد السجلات والمفاتيح المخزنة في كل خادم.

### 8. 🐰 #BE-11: RabbitMQ و Dead Letter Exchange (DLX)
- **الطابور الرئيسي (Main Queue):** يستقبل الرسائل للمعالجة.
- **إعادة المحاولة:** في حال فشل المعالجة، تُعاد المحاولة حتى 3 مرات.
- **Dead Letter Exchange (DLX):** بعد تجاوز الحد الأقصى للمحاولات، تُنقل الرسالة تلقائياً إلى طابور DLX.
- **التكامل:** يتم بث حالة الرسائل (منشورة، معالجة، فاشلة) إلى الواجهة عبر WebSocket.
- **واجهة الإدارة:** RabbitMQ Management UI على `http://localhost:15672` (admin/admin).

### 9. 🚀 #BE-9: gRPC (الاتصال عالي الأداء)
- **الخدمات المنفذة (4 أنواع من الـ RPC):**
  1. **Unary:** `Add(a, b)` → جمع رقمين (طلب/رد واحد).
  2. **Server Streaming:** `Fibonacci(n)` → تدفق أرقام فيبوناتشي.
  3. **Client Streaming:** `Average(values)` → حساب متوسط مجموعة أرقام مرسلة بشكل تدفق.
  4. **Bidirectional Streaming:** `Chat(messages)` → دردشة ثنائية الاتجاه بين العميل والخادم.
- **البروتوكول:** Protobuf (ملف `calculator.proto`).
- **النقل:** HTTP/2.
- **العرض:** تظهر نتائج العمليات في الواجهة.

### 10. 📊 واجهة المستخدم (UI/UX) الاحترافية
- **تصميم داكن عصري** (Dark Theme) مع ألوان متدرجة.
- **شريط جانبي (Sidebar)** قابل للطي يحتوي على جميع الإحصائيات.
- **بطاقات الخوادم:** تعرض الحمل، الاتصالات، الوزن، والحالة مع مؤشر دائري (Circular Progress).
- **رسوم بيانية:** توزيع الطلبات على الخوادم بشكل شريطي.
- **سجل الأحداث (Logs):** يعرض جميع العمليات مع تمييز الألوان (نجاح، خطأ، إعادة ضبط).
- **أقسام منفصلة:** Raft، Kafka، Circuit Breaker، Saga، Sharding، RabbitMQ، gRPC.
- **أزرار تحكم:** إرسال طلب، إرسال 5/10 طلبات، بدء Saga، إعادة ضبط النظام.

---

## 🧪 كيف تختبر كل تاسك؟ (سيناريوهات العرض)

### اختبار موازن الأحمال:
1. اختر خوارزمية (Round Robin).
2. اضغط "إرسال طلب" عدة مرات.
3. لاحظ توزيع الطلبات على الخوادم في الرسم البياني.

### اختبار Raft:
1. لاحظ من هو القائد الحالي في قسم `👑 حالة Raft`.
2. أوقف الخادم القائد (Ctrl+C في الطرفية الخاصة به).
3. خلال 2-4 ثوانٍ، سيتم انتخاب قائد جديد وستتغير الواجهة تلقائياً.

### اختبار Kafka:
1. أرسل طلباً من الواجهة.
2. لاحظ ظهور حدث جديد تحت `📨 أحداث Kafka` فوراً.
3. افتح `http://localhost:8080` (Kafka UI) وابحث عن الموضوع `distributed-events`.

### اختبار Circuit Breaker:
1. أوقف Server A (Ctrl+C).
2. أرسل 3 طلبات (ستفشل).
3. لاحظ تغير حالة Circuit Breaker لـ Server A إلى `OPEN` في الواجهة.
4. انتظر 10 ثوانٍ → تتحول إلى `HALF-OPEN`، ثم `CLOSED` عند النجاح.

### اختبار Saga:
1. اضغط على زر `🚀 بدء Saga`.
2. لاحظ ظهور معاملة جديدة في قسم `🔄 معاملات Saga`.
3. شاهد الخطوات تتنفذ (`pending` → `completed`).
4. في حال فشل عشوائي، شاهد عملية التعويض (`compensating` → `compensated`).

### اختبار Sharding:
1. استخدم `curl` أو Postman لإرسال طلب كتابة:
   ```bash
   curl -X POST http://localhost:5000/api/shard/write \
     -H "Content-Type: application/json" \
     -d '{"key":"user-123", "value":{"name":"Ahmed"},"shardingType":"hash"}'
   ```
2. لاحظ زيادة عدد السجلات في أحد الخوادم في قسم `🗂️ توزيع البيانات`.

### اختبار RabbitMQ:
1. أرسل رسالة عبر API:
   ```bash
   curl -X POST http://localhost:5000/api/rabbitmq/publish \
     -H "Content-Type: application/json" \
     -d '{"message": {"type":"test", "data":"Hello"}}'
   ```
2. لاحظ ظهور الرسالة في قسم `🐰 RabbitMQ`.
3. إذا فشلت المعالجة (20% احتمال)، ستظهر في `💀 رسائل DLX`.

### اختبار gRPC:
1. استخدم API Gateway:
   ```bash
   curl -X POST http://localhost:5000/api/grpc/add \
     -H "Content-Type: application/json" \
     -d '{"a":10, "b":20}'
   ```
2. أو جرب فيبوناتشي:
   ```bash
   curl -X POST http://localhost:5000/api/grpc/fibonacci \
     -H "Content-Type: application/json" \
     -d '{"n":10}'
   ```
3. شاهد النتائج في سجلات الـ Backend والواجهة.

---

## 🚀 كيفية تشغيل المشروع (خطوة بخطوة)

### المتطلبات الأساسية:
- Node.js (v18+)
- Docker Desktop (مع WSL2 على Windows)

### 1️⃣ تشغيل البنية التحتية (Docker)
```bash
cd C:\MAJD\distributed-lab
docker-compose up -d
```
سيتم تشغيل: Zookeeper (2181)، Kafka (9092)، Kafka UI (8080)، RabbitMQ (5672, 15672).

### 2️⃣ تشغيل الخوادم الثلاثة (في 3 نوافذ منفصلة)
```bash
cd servers

# نافذة 1 - Server A
$env:SERVER_ID="server-a"; $env:PORT=3001; npm run dev

# نافذة 2 - Server B
$env:SERVER_ID="server-b"; $env:PORT=3002; npm run dev

# نافذة 3 - Server C
$env:SERVER_ID="server-c"; $env:PORT=3003; npm run dev
```
*ملاحظة: لتشغيل خادم gRPC بشكل منفصل: `npm run grpc`*

### 3️⃣ تشغيل الـ Backend
```bash
cd backend
npm run dev
```

### 4️⃣ تشغيل الـ Frontend
```bash
cd frontend
npm run dev
```

### 5️⃣ فتح المتصفح
- **الواجهة الرئيسية:** `http://localhost:3000`
- **Kafka UI:** `http://localhost:8080`
- **RabbitMQ Management:** `http://localhost:15672` (admin/admin)

---

## 📮 مجموعة Postman (للاختبار السريع)

قم باستيراد ملف `Distributed_Systems_Lab_API.postman_collection.json` الموجود في مجلد `postman/`.

**يحتوي على:**
- `Load Balancer` (Select, Get Servers, Reset)
- `Saga` (Start, Get Transactions, Get by ID)
- `Sharding` (Write, Read, Distribution, Reset)
- `RabbitMQ` (Publish, Send to DLX, Status)
- `gRPC Gateway` (Add, Fibonacci, Average, Chat, Status)

---

## 🧩 أنماط التصميم المستخدمة (Design Patterns)

| النمط | مكان الاستخدام |
| :--- | :--- |
| **Strategy Pattern** | خوارزميات موازنة الأحمال الأربع (قابلة للتبديل). |
| **Observer Pattern** | WebSocket لبث التحديثات الفورية للواجهة. |
| **State Machine Pattern** | Circuit Breaker (Closed/Open/Half-Open) و Raft (Follower/Candidate/Leader). |
| **Singleton Pattern** | إدارة الحالة المركزية في `LoadBalancerService`. |
| **Factory Pattern** | إنشاء خوارزميات موازنة الأحمال. |
| **Proxy Pattern** | Stub في gRPC و Client Interceptor. |
| **Saga Pattern (Orchestration)** | إدارة المعاملات الموزعة عبر منسق مركزي. |

---

## 📊 إحصاء التاسكات المنجزة

| القسم | التاسكات المنجزة |
| :--- | :--- |
| **Frontend (FE)** | #FE-1, #FE-6, #FE-7 |
| **Backend (BE)** | #BE-1, #BE-2, #BE-3, #BE-4, #BE-5, #BE-9, #BE-11 |
| **المجموع** | **10 تاسكات كاملة** |

---

## 🎓 الدروس المستفادة (Key Takeaways)

1. **الأنظمة الموزعة صعبة ولكنها قابلة للتنفيذ:** التحدي الأكبر هو إدارة الحالة والاتساق بين العقد، وقد تغلبنا عليه باستخدام Raft و Saga.
2. **أهمية المراقبة (Observability):** بدون WebSocket والتحديثات الفورية، كان من المستحيل فهم سلوك النظام.
3. **قوة وسائط الرسائل:** Kafka للبث (Pub/Sub) و RabbitMQ للطوابير (Task Queues) مع DLX يكملان بعضهما في سيناريوهات مختلفة.
4. **gRPC أسرع من REST:** بفضل Protobuf و HTTP/2، أداؤه أفضل بشكل ملحوظ في الاتصالات الداخلية.
5. **العرض مهم بقدر الكود:** التصميم الاحترافي للواجهة ساعد في إيصال الفكرة للأستاذ بسهولة.

---

**شكراً لمتابعة هذا المشروع الضخم!** 🚀
