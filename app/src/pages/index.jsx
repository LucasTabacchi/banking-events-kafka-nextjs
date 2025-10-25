import { useEffect, useMemo, useRef, useState } from 'react';
import { api } from '../lib/api';

export default function Home() {
  const [form, setForm] = useState({
    userId: 'user-1234',
    currency: 'USD',
    fromAccount: 'ACC-001',
    toAccount: 'ACC-002',
    amount: 100,
    description: 'Payment for services',
  });

  // >>> NUEVO: userId estable para el WS (no cambia en cada tecla)
  const [wsUserId, setWsUserId] = useState('user-1234');

  const [transactionId, setTransactionId] = useState('');
  const [events, setEvents] = useState([]);
  const [wsConnected, setWsConnected] = useState(false);
  const wsRef = useRef(null);

  // >>> CAMBIO: el WS depende de wsUserId (estable) y transactionId
  const wsUrl = useMemo(() => {
    const base = process.env.NEXT_PUBLIC_GATEWAY_WS_URL || 'ws://localhost:3003/ws';
    const qp = new URLSearchParams();
    if (transactionId) qp.set('transactionId', transactionId);
    qp.set('userId', wsUserId);
    return `${base}?${qp.toString()}`;
  }, [transactionId, wsUserId]);

  useEffect(() => {
    const ws = new WebSocket(wsUrl);
    wsRef.current = ws;
    ws.onopen = () => setWsConnected(true);
    ws.onclose = () => setWsConnected(false);
    ws.onmessage = (msg) => {
      try {
        const evt = JSON.parse(msg.data);
        // >>> NUEVO: no muestres WELCOME en el timeline
        if (evt.type === 'WELCOME') return;
        setEvents((prev) => [...prev, evt]);
      } catch {}
    };
    return () => ws.close();
  }, [wsUrl]);

  async function submit(e) {
    e.preventDefault();
    // >>> NUEVO: al enviar, sincronizá el user del WS con el del formulario
    setWsUserId(form.userId);

    try {
      const payload = {
        userId: form.userId,
        fromAccount: form.fromAccount,
        toAccount: form.toAccount,
        amount: Number(form.amount),
        currency: form.currency,
        description: form.description,
      };
      const { data } = await api.post('/transactions', payload);
      setTransactionId(data.transactionId);
      setEvents((prev) => [
        ...prev,
        { type: 'Client', note: 'Transaction created', transactionId: data.transactionId, timestamp: new Date().toISOString() },
      ]);
    } catch (err) {
      const msg = err?.response?.data?.error || err?.message || 'request_failed';
      setEvents((prev) => [...prev, { type: 'ClientError', note: `API error: ${msg}`, timestamp: new Date().toISOString() }]);
      alert(`No se pudo crear la transacción: ${msg}`);
    }
  }

  function clearTimeline() {
    setEvents([]);
    setTransactionId('');
  }

  return (
    <>
      <div className="wrap">
        <header className="topbar">
          <div className="brand">
            <div className="logo">λ</div>
            <div>
              <h1>Banking Events System</h1>
              <p>Real-time transaction processing with Kafka</p>
            </div>
          </div>
          <span className={`badge ${wsConnected ? 'ok' : 'err'}`}>
            {wsConnected ? 'Connected' : 'Disconnected'}
          </span>
        </header>

        <main className="grid">
          <section className="card">
            <h2>New Transaction</h2>
            <p className="muted">Initiate a new banking transaction</p>

            <form onSubmit={submit} className="form">
              <div className="grid2">
                <label>
                  <span>User ID</span>
                  <input
                    value={form.userId}
                    onChange={(e) => setForm({ ...form, userId: e.target.value })}
                    placeholder="user-123"
                  />
                </label>
                <label>
                  <span>Currency</span>
                  <input
                    value={form.currency}
                    onChange={(e) => setForm({ ...form, currency: e.target.value })}
                    placeholder="USD"
                  />
                </label>

                <label>
                  <span>From Account</span>
                  <input
                    value={form.fromAccount}
                    onChange={(e) => setForm({ ...form, fromAccount: e.target.value })}
                    placeholder="ACC-001"
                  />
                </label>
                <label>
                  <span>To Account</span>
                  <input
                    value={form.toAccount}
                    onChange={(e) => setForm({ ...form, toAccount: e.target.value })}
                    placeholder="ACC-002"
                  />
                </label>

                <label>
                  <span>Amount</span>
                  <input
                    type="number"
                    step="0.01"
                    value={form.amount}
                    onChange={(e) => setForm({ ...form, amount: e.target.value })}
                    placeholder="100.00"
                  />
                </label>
                <label>
                  <span>Description (Optional)</span>
                  <input
                    value={form.description}
                    onChange={(e) => setForm({ ...form, description: e.target.value })}
                    placeholder="Payment for services"
                  />
                </label>
              </div>

              <button className="primary" type="submit">Initiate Transaction</button>

              <div className="footerRow">
                <button className="ghost" type="button" onClick={() => window.open('/api/events', '_blank')} disabled>
                  View All Events
                </button>
                <button className="ghost danger" type="button" onClick={clearTimeline}>
                  Clear
                </button>
              </div>
            </form>
          </section>

          <section className="card">
            <h2>Transaction Timeline</h2>
            <p className="muted">Real-time event stream</p>

            {events.length === 0 ? (
              <div className="empty">
                <div className="clock">🕑</div>
                <p>No events yet. Create a transaction to see the timeline.</p>
              </div>
            ) : (
              <ul className="timeline">
                {events.map((e, i) => (
                  <li key={i} className="item">
                    <div className={`dot ${e.type === 'Committed' ? 'ok' : e.type === 'Reversed' ? 'warn' : ''}`} />
                    <div className="row">
                      <div className="rowTop">
                        <code className="etype">{e.type}</code>
                        {e.transactionId && <span className="tid">{e.transactionId}</span>}
                        <span className="time">{new Date(e.timestamp || Date.now()).toLocaleTimeString()}</span>
                      </div>
                      <div className="payload">
                        {e?.payload ? JSON.stringify(e.payload) : (e.note || '')}
                      </div>
                    </div>
                  </li>
                ))}
              </ul>
            )}
          </section>
        </main>
      </div>

      <style jsx>{`
        :global(html, body, #__next) { height: 100%; background:#0b0c10; color:#e8eaed; }
        .wrap { max-width: 1100px; margin: 28px auto; padding: 0 20px; }
        .topbar { display:flex; align-items:center; justify-content:space-between; margin-bottom:16px; }
        .brand { display:flex; gap:14px; align-items:center; }
        .logo { width:36px; height:36px; border-radius:10px; background:#2563eb; display:grid; place-items:center; font-weight:700; }
        h1 { font-size:24px; margin:0; line-height:1.1; }
        h2 { font-size:22px; margin:0 0 4px 0; }
        p { margin:0; }
        .muted { color:#9aa0a6; margin-bottom:16px; }

        .badge { padding:6px 10px; border-radius:999px; font-size:12px; font-weight:600; }
        .badge.ok { background:#113b1c; color:#4ade80; border:1px solid #1f7a33; }
        .badge.err { background:#3b1111; color:#f87171; border:1px solid #842929; }

        .grid { display:grid; grid-template-columns: 1fr 1fr; gap:24px; }
        @media (max-width: 900px) { .grid { grid-template-columns: 1fr; } }

        .card { background:#111318; border:1px solid #1f2026; border-radius:16px; padding:20px; box-shadow: 0 6px 20px rgba(0,0,0,.25); }

        .form { display:flex; flex-direction:column; gap:14px; }
        .grid2 { display:grid; grid-template-columns: 1fr 1fr; gap:12px 16px; }
        @media (max-width: 700px) { .grid2 { grid-template-columns: 1fr; } }

        label { display:flex; flex-direction:column; gap:6px; font-size:13px; color:#cbd5e1; }
        input {
          background:#0f1116; border:1px solid #2a2d39; color:#e6edf3;
          padding:12px 12px; border-radius:10px; outline:none;
        }
        input:focus { border-color:#2563eb; box-shadow: 0 0 0 3px rgba(37,99,235,.2); }

        .primary {
          background:#2563eb; color:white; border:none; padding:12px 14px; border-radius:10px;
          font-weight:600; cursor:pointer; transition:.15s transform ease;
        }
        .primary:hover { transform: translateY(-1px); }
        .ghost {
          background:transparent; color:#e8eaed; border:1px solid #2a2d39; padding:10px 12px; border-radius:10px; cursor:pointer;
        }
        .ghost.danger { border-color:#4a1f1f; color:#f87171; }
        .footerRow { display:flex; gap:10px; justify-content:space-between; margin-top:4px; }

        .empty { display:grid; place-items:center; padding:40px 10px; color:#9aa0a6; border:1px dashed #2a2d39; border-radius:12px; }
        .clock { font-size:28px; margin-bottom:8px; }

        .timeline { list-style:none; margin:0; padding:6px 4px 4px 0; display:flex; flex-direction:column; gap:12px; max-height:390px; overflow:auto; }
        .item { display:flex; gap:12px; align-items:flex-start; }
        .dot { width:10px; height:10px; background:#525866; border-radius:999px; margin-top:8px; }
        .dot.ok { background:#22c55e; }
        .dot.warn { background:#f97316; }
        .row { flex:1; }
        .rowTop { display:flex; align-items:center; gap:8px; }
        .etype { background:#0f172a; border:1px solid #2a2d39; padding:2px 6px; border-radius:6px; font-size:12px; }
        .tid { color:#9aa0a6; font-size:12px; }
        .time { margin-left:auto; color:#9aa0a6; font-size:12px; }
        .payload { margin-top:4px; color:#cbd5e1; word-break:break-word; opacity:.95; }
      `}</style>
    </>
  );
}
