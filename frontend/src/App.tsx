/* eslint-disable @typescript-eslint/no-unused-vars */
/* eslint-disable @typescript-eslint/no-explicit-any */
import { useState } from 'react';
import axios from 'axios';
import { useWebSocket } from './hooks/useWebSocket';
import './App.css';

const API_URL = 'http://localhost:5000/api';

function App() {

  const { servers, stats, metrics, system, isConnected, raftState, kafkaEvents, circuitBreakerStatus, sagaTransactions, shardDistribution, rabbitMQMessages, rabbitMQDLX, grpcFibonacci, grpcChat } = useWebSocket();
  const [algorithm, setAlgorithm] = useState('round-robin');
  const [logs, setLogs] = useState<string[]>([]);
  const [totalRequests, setTotalRequests] = useState(0);
  const [loading, setLoading] = useState(false);
  const [, setSelectedServerName] = useState('');
  const [isSidebarOpen, setIsSidebarOpen] = useState(true);
  // داخل App.tsx، بعد handleSendRequest

  const handleSendBulkRequests = async (count: number = 5) => {
    setLoading(true);
    const delay = (ms: number) => new Promise(resolve => setTimeout(resolve, ms));


    try {
      for (let i = 0; i < count; i++) {
        const payload = { algorithm, key: `client-bulk-${Date.now()}-${i}` };
        const response = await axios.post(`${API_URL}/lb/select`, payload);
        const data = response.data;

        setTotalRequests(data.stats.totalRequests);
        setSelectedServerName(data.selectedServer.name);

        setLogs(prev => [
          `✅ ${new Date().toLocaleTimeString()} → ${data.selectedServer.name} (${data.algorithm}) - حمل: ${Math.round(data.selectedServer.currentLoad)}%`,
          ...prev.slice(0, 49),
        ]);

        // تأخير 100ms بين الطلبات لمحاكاة حركة مرور حقيقية
        await delay(100);
      }
    } catch (error: any) {
      setLogs(prev => [`❌ ${new Date().toLocaleTimeString()} → خطأ: ${error.message}`, ...prev.slice(0, 49)]);
    }
    setLoading(false);
  };
  const handleSendRequest = async () => {
    setLoading(true);
    try {
      const payload = { algorithm, key: `client-${Date.now()}` };
      const response = await axios.post(`${API_URL}/lb/select`, payload);
      const data = response.data;

      setTotalRequests(data.stats.totalRequests);
      setSelectedServerName(data.selectedServer.name);

      setLogs(prev => [
        `✅ ${new Date().toLocaleTimeString()} → ${data.selectedServer.name} (${data.algorithm}) - حمل: ${Math.round(data.selectedServer.currentLoad)}%`,
        ...prev.slice(0, 49),
      ]);
    } catch (error: any) {
      setLogs(prev => [`❌ ${new Date().toLocaleTimeString()} → خطأ: ${error.message}`, ...prev.slice(0, 49)]);
    }
    setLoading(false);
  };
  const handleStartSaga = async () => {
    try {
      const userId = `user-${Date.now()}`;
      const ticketId = `ticket-${Math.floor(Math.random() * 1000)}`;
      const response = await axios.post(`${API_URL}/saga/start`, { userId, ticketId });
      console.log('Saga started:', response.data);
      setLogs(prev => [
        `🚀 ${new Date().toLocaleTimeString()} → بدأت Saga: ${response.data.transactionId}`,
        ...prev.slice(0, 49),
      ]);
    } catch (error: any) {
      setLogs(prev => [`❌ ${new Date().toLocaleTimeString()} → فشل بدء Saga: ${error.message}`, ...prev.slice(0, 49)]);
    }
  };

  const handleReset = async () => {
    await axios.post(`${API_URL}/lb/reset`);
    setLogs(['🔄 تم إعادة ضبط النظام']);
    setTotalRequests(0);
    setSelectedServerName('');
  };

  const healthyCount = servers.filter(s => s.isHealthy).length;
  const totalCount = servers.length;
  const healthPercentage = totalCount > 0 ? Math.round((healthyCount / totalCount) * 100) : 0;

  return (
    <div className="app">
      {/* الشريط الجانبي */}
      <aside className={`sidebar ${isSidebarOpen ? 'open' : 'closed'}`}>
        <button className="sidebar-toggle" onClick={() => setIsSidebarOpen(!isSidebarOpen)}>
          {isSidebarOpen ? '◀' : '▶'}
        </button>
        <div className="sidebar-content">
          <div className="sidebar-logo">
            <span className="logo-icon">⚡</span>
            <span className="logo-text">Distributed Lab</span>
          </div>

          <div className="connection-status" style={{
            marginBottom: '16px',
            padding: '8px 12px',
            borderRadius: '8px',
            background: isConnected ? 'rgba(76, 175, 80, 0.15)' : 'rgba(244, 67, 54, 0.15)',
            color: isConnected ? '#4caf50' : '#f44336',
            fontSize: '13px',
            textAlign: 'center'
          }}>
            {isConnected ? '🟢 متصل مباشرة' : '🔴 غير متصل'}
          </div>

          <div className="sidebar-stats">
            <div className="stat-card">
              <span className="stat-card-label">📊 الطلبات</span>
              <span className="stat-card-value">{totalRequests}</span>
            </div>
            <div className="stat-card">
              <span className="stat-card-label">⏱️ متوسط الاستجابة</span>
              <span className="stat-card-value">{metrics?.avgResponseTime || 0}ms</span>
            </div>
            <div className="stat-card">
              <span className="stat-card-label">📈 الإنتاجية</span>
              <span className="stat-card-value">{metrics?.throughput || 0} req/5s</span>
            </div>
            <div className="stat-card">
              <span className="stat-card-label">❌ نسبة الأخطاء</span>
              <span className="stat-card-value" style={{
                color: (metrics?.errorRate || 0) > 10 ? '#f44336' : '#4caf50'
              }}>
                {metrics?.errorRate || 0}%
              </span>
            </div>
            <div className="stat-card">
              <span className="stat-card-label">⏱️ مدة التشغيل</span>
              <span className="stat-card-value" style={{ fontSize: '14px' }}>
                {system?.uptime ? Math.floor(system.uptime / 60) : 0}m
              </span>
            </div>
            <div className="stat-card">
              <span className="stat-card-label">⚙️ الخوارزمية</span>
              <span className="stat-card-value" style={{ fontSize: '14px' }}>
                {algorithm.replace('-', ' ')}
              </span>
            </div>
            <div className="stat-card">
              <span className="stat-card-label">🟢 النشاط</span>
              <span className="stat-card-value">{healthPercentage}%</span>
            </div>
          </div>

          <div className="sidebar-actions">
            <button className="btn-primary full-width" onClick={handleSendRequest} disabled={loading}>
              {loading ? '⏳ جاري...' : '📤 إرسال طلب'}
            </button>
            <button className="btn-secondary" onClick={() => handleSendBulkRequests(5)} disabled={loading}>
              🚀 إرسال 5 طلبات
            </button>
            <button className="btn-secondary" onClick={() => handleSendBulkRequests(10)} disabled={loading}>
              🔥 إرسال 10 طلبات
            </button>

            <button className="btn-secondary full-width" onClick={handleReset}>
              🔄 إعادة ضبط
            </button>
            <button className="btn-primary" onClick={handleStartSaga}>
              🚀 بدء Saga
            </button>

          </div>
          <div className="sidebar-footer">
            <span>❤️ React + Express + WebSocket</span>
          </div>
        </div>
      </aside>

      {/* المحتوى الرئيسي */}
      <main className={`main-content ${isSidebarOpen ? 'shifted' : ''}`}>
        <header className="top-header">
          <h1>🚀 مختبر الأنظمة الموزعة</h1>
          <div className="header-controls">
            <div className="algo-selector">
              <label htmlFor="algo-select">اختر الخوارزمية</label>
              <select
                id="algo-select"
                value={algorithm}
                onChange={(e) => setAlgorithm(e.target.value)}
              >
                <option value="round-robin">🔄 Round Robin</option>
                <option value="weighted-round-robin">⚖️ Weighted RR</option>
                <option value="least-connections">🔗 Least Connections</option>
                <option value="consistent-hashing">🎯 Consistent Hashing</option>
              </select>
            </div>
          </div>
        </header>

        <section className="servers-grid">
          {servers.map((server) => {
            const load = server.currentLoad || 0;
            const isHealthy = server.isHealthy;
            const loadColor = load < 40 ? '#4caf50' : load < 70 ? '#ff9800' : '#f44336';
            const dashArray = 2 * Math.PI * 40;
            const dashOffset = dashArray * (1 - load / 100);

            return (
              <div
                key={server.id}
                className={`server-card ${isHealthy ? 'healthy' : 'unhealthy'}`}
              >
                <div className="server-card-inner">
                  <div className="server-status-icon">
                    {isHealthy ? '🟢' : '🔴'}
                  </div>
                  <h3>{server.name}</h3>
                  <div className="server-load-ring">
                    <svg width="100" height="100" viewBox="0 0 100 100">
                      <circle
                        cx="50"
                        cy="50"
                        r="40"
                        fill="none"
                        stroke="#e0e0e0"
                        strokeWidth="8"
                      />
                      <circle
                        cx="50"
                        cy="50"
                        r="40"
                        fill="none"
                        stroke={loadColor}
                        strokeWidth="8"
                        strokeDasharray={dashArray}
                        strokeDashoffset={dashOffset}
                        strokeLinecap="round"
                        transform="rotate(-90 50 50)"
                      />
                      <text x="50" y="55" fontSize="18" fontWeight="bold" fill="#fff" textAnchor="middle">
                        {Math.round(load)}%
                      </text>
                    </svg>
                  </div>
                  <div className="server-meta">
                    <div className="meta-item"><span>المنفذ</span><span>{server.port}</span></div>
                    <div className="meta-item"><span>الاتصالات</span><span>{server.connections}</span></div>
                    <div className="meta-item"><span>الوزن</span><span>{server.weight}</span></div>
                    <div className="meta-item"><span>طلباتك</span><span>{stats?.distribution?.[server.id] || 0}</span></div>
                  </div>
                  <span className={`status-badge ${isHealthy ? 'healthy' : 'unhealthy'}`}>
                    {isHealthy ? 'نشط' : 'معطل'}
                  </span>
                </div>
              </div>
            );
          })}
        </section>

        <section className="chart-section">
          <h4>📊 توزيع الطلبات على الخوادم</h4>
          <div className="chart-bars">
            {servers.map((server) => {
              const count = stats?.distribution?.[server.id] || 0;
              const max = Math.max(1, ...servers.map(s => stats?.distribution?.[s.id] || 0));
              const height = max > 0 ? (count / max) * 100 : 0;
              return (
                <div key={server.id} className="chart-bar-wrapper">
                  <div className="chart-bar" style={{ height: `${height}%` }}>
                    <span className="chart-bar-value">{count}</span>
                  </div>
                  <span className="chart-bar-label">{server.name}</span>
                </div>
              );
            })}
          </div>
        </section>

        <section className="logs-section">
          <div className="logs-header">
            <h4>📜 سجل الأحداث</h4>
            <span className="log-count">{logs.length} حدث</span>
          </div>
          <div className="logs-container">
            {logs.length === 0 ? (
              <div className="log-empty">لا توجد أحداث بعد، أرسل طلباً!</div>
            ) : (
              logs.map((log, i) => {
                const isError = log.includes('❌');
                const isSuccess = log.includes('✅');
                const isReset = log.includes('🔄');
                let logClass = 'log-entry';
                if (isError) logClass += ' log-error';
                else if (isSuccess) logClass += ' log-success';
                else if (isReset) logClass += ' log-info';
                return (
                  <div key={i} className={logClass}>{log}</div>
                );
              })
            )}
          </div>
        </section>

        <section className="raft-section">
          <h4>👑 حالة Raft</h4>
          <div className="raft-info">
            <div className="raft-item">
              <span>القائد الحالي</span>
              <span style={{ fontWeight: 'bold', color: '#4fc3f7' }}>
                {raftState?.leaderId || 'غير معروف'}
              </span>
            </div>
            <div className="raft-item">
              <span>المصطلح</span>
              <span>{raftState?.currentTerm || 0}</span>
            </div>
            <div className="raft-item">
              <span>حالتي</span>
              <span style={{
                color: raftState?.state === 'leader' ? '#4caf50' :
                  raftState?.state === 'candidate' ? '#ff9800' : '#e0e0e0'
              }}>
                {raftState?.state || 'غير معروف'}
              </span>
            </div>
            <div className="raft-item">
              <span>عدد الإدخالات</span>
              <span>{raftState?.log?.length || 0}</span>
            </div>
          </div>
        </section>

        <section className="kafka-section">
          <h4>📨 أحداث Kafka</h4>
          <div className="kafka-events">
            {kafkaEvents.length === 0 ? (
              <div className="kafka-empty">في انتظار الأحداث...</div>
            ) : (
              kafkaEvents.map((event, i) => (
                <div key={i} className="kafka-event">
                  <span className="kafka-type">{event.eventType}</span>
                  <span className="kafka-payload">{JSON.stringify(event.payload).slice(0, 50)}...</span>
                  <span className="kafka-time">{new Date(event.timestamp).toLocaleTimeString()}</span>
                </div>
              ))
            )}
          </div>
        </section>
        <section className="circuit-breaker-section">
          <h4>🔌 حالة Circuit Breaker</h4>
          <div className="cb-grid">
            {circuitBreakerStatus.map((cb) => (
              <div key={cb.serverId} className="cb-item">
                <span className="cb-server">{cb.serverId}</span>
                <span className={`cb-state ${cb.state}`}>
                  {cb.state.toUpperCase()}
                </span>
                <span className="cb-failures">فشل: {cb.failureCount}</span>
              </div>
            ))}
          </div>
        </section>

        <section className="saga-section">
          <h4>🔄 معاملات Saga</h4>
          <div className="saga-list">
            {sagaTransactions.length === 0 ? (
              <div className="saga-empty">لا توجد معاملات بعد</div>
            ) : (
              sagaTransactions.map((tx) => (
                <div key={tx.id} className={`saga-item ${tx.status}`}>
                  <div className="saga-id">{tx.id}</div>
                  <div className="saga-status">{tx.status}</div>
                  <div className="saga-steps">
                    {tx.steps.map((step: any, i: number) => (
                      <span key={i} className={`step-badge ${step.status}`}>
                        {step.name}
                      </span>
                    ))}
                  </div>
                  {tx.error && <div className="saga-error">❌ {tx.error}</div>}
                </div>
              ))
            )}
          </div>
        </section>
        <section className="shard-section">
          <h4>🗂️ توزيع البيانات (Sharding)</h4>
          <div className="shard-grid">
            {shardDistribution?.shards?.map((shard: any) => (
              <div key={shard.id} className="shard-item">
                <div className="shard-name">{shard.name}</div>
                <div className="shard-records">📄 {shard.records} سجل</div>
                <div className="shard-range">
                  النطاق: {shard.rangeStart} - {shard.rangeEnd}
                </div>
                <div className="shard-keys">
                  {shard.keys.slice(0, 3).join(', ')}
                  {shard.keys.length > 3 && ` ... +${shard.keys.length - 3}`}
                </div>
              </div>
            ))}
            <div className="shard-total">
              إجمالي السجلات: <strong>{shardDistribution?.totalRecords || 0}</strong>
            </div>
          </div>
        </section>

        <section className="rabbitmq-section">
          <h4>🐰 RabbitMQ</h4>
          <div className="rabbitmq-grid">
            <div className="rabbitmq-col">
              <h5>📨 الرسائل المنشورة</h5>
              <div className="rabbitmq-list">
                {rabbitMQMessages.length === 0 ? (
                  <div className="rabbitmq-empty">لا توجد رسائل</div>
                ) : (
                  rabbitMQMessages.map((msg, i) => (
                    <div key={i} className="rabbitmq-item">
                      <span className="rabbitmq-type">{msg.type || 'unknown'}</span>
                      <span className="rabbitmq-status">{msg.status || 'sent'}</span>
                    </div>
                  ))
                )}
              </div>
            </div>
            <div className="rabbitmq-col">
              <h5>💀 رسائل DLX (الفاشلة)</h5>
              <div className="rabbitmq-list">
                {rabbitMQDLX.length === 0 ? (
                  <div className="rabbitmq-empty">لا توجد رسائل فاشلة</div>
                ) : (
                  rabbitMQDLX.map((msg, i) => (
                    <div key={i} className="rabbitmq-item dlx">
                      <span className="rabbitmq-type">{msg.message?.type || 'unknown'}</span>
                      <span className="rabbitmq-reason">{msg.reason || 'failed'}</span>
                    </div>
                  ))
                )}
              </div>
            </div>
          </div>
        </section>
        <section className="grpc-section">
          <h4>🚀 gRPC</h4>
          <div className="grpc-grid">
            <div className="grpc-col">
              <h5>🌀 فيبوناتشي</h5>
              <div className="grpc-list">
                {grpcFibonacci.length === 0 ? (
                  <div className="grpc-empty">في انتظار...</div>
                ) : (
                  grpcFibonacci.map((item, i) => (
                    <div key={i} className="grpc-item">
                      <span>F({item.n}) = {item.number}</span>
                    </div>
                  ))
                )}
              </div>
            </div>
            <div className="grpc-col">
              <h5>💬 الدردشة</h5>
              <div className="grpc-list">
                {grpcChat.length === 0 ? (
                  <div className="grpc-empty">في انتظار...</div>
                ) : (
                  grpcChat.map((item, i) => (
                    <div key={i} className="grpc-item">
                      <strong>{item.user}:</strong> {item.message}
                    </div>
                  ))
                )}
              </div>
            </div>
          </div>
        </section>
      </main>
    </div>
  );
}

export default App;