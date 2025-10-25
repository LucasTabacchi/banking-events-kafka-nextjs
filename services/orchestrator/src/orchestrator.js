import { startKafka, consumer, producer, TOPIC_EVENTS, TOPIC_DLQ } from './kafka.js';

function wait(ms) { return new Promise(r => setTimeout(r, ms)); }

// --- Configurables por ENV (con defaults seguros) ---
const SUPPORTED_CURRENCIES = (process.env.SUPPORTED_CURRENCIES || 'USD,ARS,EUR').split(',').map(s => s.trim());
const AMOUNT_MAX           = Number(process.env.AMOUNT_MAX || 100000); // límite AML
const DESC_MAX_LEN         = Number(process.env.DESC_MAX_LEN || 200);
// fallos/timeout simulados para demo (pueden dejarse en 0)
const FAIL_RATE            = Number(process.env.FAIL_RATE || 0);       // 0..1
const FUNDS_TIMEOUT_MS     = Number(process.env.FUNDS_TIMEOUT_MS || 0); // 0 = sin timeout

async function emit(key, evt) {
  console.log('[orch] emit', evt.type, '->', TOPIC_EVENTS, 'key=', key);
  // Simular fallo al publicar (opcional)
  if (FAIL_RATE > 0 && Math.random() < FAIL_RATE) {
    throw new Error('SIMULATED_PUBLISH_FAILURE');
  }
  await producer.send({ topic: TOPIC_EVENTS, messages: [{ key, value: JSON.stringify(evt) }] });
}

async function sendDLQ(key, payload) {
  console.warn('[orch] → DLQ', payload?.error || 'UNKNOWN');
  await producer.send({ topic: TOPIC_DLQ, messages: [{ key, value: Buffer.from(JSON.stringify(payload)) }] });
}

async function handleInitiated(evt) {
  const { transactionId, userId, payload } = evt || {};
  const amount = Number(payload?.amount);

  // ==== VALIDACIONES DE NEGOCIO (desde la app) ====
  // Campos obligatorios
  for (const f of ['fromAccount','toAccount','currency']) {
    if (!payload?.[f]) {
      await sendDLQ(transactionId, { error: `MISSING_FIELD_${f.toUpperCase()}`, original: evt });
      return;
    }
  }
  if (!userId) {
    await sendDLQ(transactionId, { error: 'MISSING_FIELD_USERID', original: evt });
    return;
  }

  // Monto válido (>0)
  if (!Number.isFinite(amount) || amount <= 0) {
    await sendDLQ(transactionId, { error: 'INVALID_AMOUNT', original: evt });
    return;
  }

  // Cuentas iguales
  if (payload.fromAccount === payload.toAccount) {
    await sendDLQ(transactionId, { error: 'SAME_ACCOUNT', original: evt });
    return;
  }

  // Moneda soportada
  if (!SUPPORTED_CURRENCIES.includes(payload.currency)) {
    await sendDLQ(transactionId, { error: 'UNSUPPORTED_CURRENCY', currency: payload.currency, supported: SUPPORTED_CURRENCIES, original: evt });
    return;
  }

  // Límite de monto
  if (amount > AMOUNT_MAX) {
    await sendDLQ(transactionId, { error: 'AMOUNT_LIMIT_EXCEEDED', limit: AMOUNT_MAX, original: evt });
    return;
  }

  // Descripción muy larga
  if ((payload.description || '').length > DESC_MAX_LEN) {
    await sendDLQ(transactionId, { error: 'DESCRIPTION_TOO_LONG', max: DESC_MAX_LEN, original: evt });
    return;
  }
  // =================================================

  // ----- Paso: FundsReserved (con timeout simulado opcional) -----
  if (FUNDS_TIMEOUT_MS > 0) {
    // simulamos una dependencia que puede tardar más de lo permitido
    try {
      await Promise.race([
        wait(500), // “servicio de fondos” tarda 500ms
        new Promise((_, rej) => setTimeout(() => rej(new Error('FUNDS_SERVICE_TIMEOUT')), FUNDS_TIMEOUT_MS))
      ]);
    } catch (e) {
      await sendDLQ(transactionId, { error: e.message, stage: 'FundsReserved', original: evt });
      return;
    }
  } else {
    await wait(300);
  }

  await emit(transactionId, {
    type: 'FundsReserved',
    transactionId,
    userId,
    timestamp: new Date().toISOString(),
    payload: { ok: true, holdId: `HOLD-${transactionId.slice(0,8)}`, amount }
  });

  // ----- Paso: FraudChecked -----
  await wait(300);
  const risk = Math.random() < 0.2 ? 'HIGH' : 'LOW';
  await emit(transactionId, {
    type: 'FraudChecked',
    transactionId,
    userId,
    timestamp: new Date().toISOString(),
    payload: { risk }
  });

  // ----- Paso: Commit/Reversal -----
  await wait(300);
  if (risk === 'HIGH') {
    await emit(transactionId, {
      type: 'Reversed',
      transactionId,
      userId,
      timestamp: new Date().toISOString(),
      payload: { reason: 'SUSPECTED_FRAUD' }
    });
  } else {
    await emit(transactionId, {
      type: 'Committed',
      transactionId,
      userId,
      timestamp: new Date().toISOString(),
      payload: { ledgerTxId: `LED-${transactionId.slice(0,8)}` }
    });
  }

  // ----- Paso: Notified -----
  await wait(200);
  await emit(transactionId, {
    type: 'Notified',
    transactionId,
    userId,
    timestamp: new Date().toISOString(),
    payload: { channels: ['PUSH','EMAIL'] }
  });
}

startKafka().then(async () => {
  await consumer.run({
    eachMessage: async ({ message }) => {
      try {
        const raw = message.value.toString();
        console.log('[orch] received:', raw);
        const evt = JSON.parse(raw);

        if (evt.type === 'TransactionInitiated') {
          console.log('[orch] handling TransactionInitiated', evt.transactionId);
          await handleInitiated(evt);
        } else {
          // Tipo desconocido → DLQ
          await sendDLQ(message.key?.toString() || 'unknown', { error: 'UNKNOWN_TYPE', raw });
        }
      } catch (err) {
        console.error('[orch] error processing message:', err?.message || err);
        // Mensaje malformado u otro error inesperado → DLQ con el valor original
        try {
          await producer.send({
            topic: TOPIC_DLQ,
            messages: [{ key: message.key?.toString() || 'unknown', value: message.value }]
          });
        } catch (e2) {
          console.error('[orch] DLQ failed:', e2?.message || e2);
        }
      }
    }
  });
  console.log('Orchestrator running');
});
