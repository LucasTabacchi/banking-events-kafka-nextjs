import 'dotenv/config';
import { WebSocketServer } from 'ws';
import { startKafka, consumer } from './kafka.js';

const port = process.env.GATEWAY_PORT || 3003;
const wssPath = process.env.GATEWAY_WS_PATH || '/ws';

const server = new WebSocketServer({ port, path: wssPath });

// Subscriptions by transactionId and/or userId
const subsByTxn = new Map(); // txnId -> Set(ws)
const subsByUser = new Map(); // userId -> Set(ws)

function addSub(map, key, ws) {
  if (!key) return;
  if (!map.has(key)) map.set(key, new Set());
  map.get(key).add(ws);
}

function removeWs(ws) {
  for (const set of subsByTxn.values()) set.delete(ws);
  for (const set of subsByUser.values()) set.delete(ws);
}

server.on('connection', (ws, req) => {
  const url = new URL(req.url, `http://localhost`);
  const transactionId = url.searchParams.get('transactionId');
  const userId = url.searchParams.get('userId');
  addSub(subsByTxn, transactionId, ws);
  addSub(subsByUser, userId, ws);
  ws.send(JSON.stringify({ type: 'WELCOME', transactionId, userId }));
  ws.on('close', () => removeWs(ws));
});

function broadcast(evt) {
  const targets = new Set();
  const { transactionId, userId } = evt;
  if (transactionId && subsByTxn.has(transactionId)) {
    for (const ws of subsByTxn.get(transactionId)) targets.add(ws);
  }
  if (userId && subsByUser.has(userId)) {
    for (const ws of subsByUser.get(userId)) targets.add(ws);
  }
  const msg = JSON.stringify(evt);
  for (const ws of targets) {
    if (ws.readyState === 1) ws.send(msg);
  }
}

startKafka().then(async () => {
  await consumer.run({ eachMessage: async ({ message }) => {
    try {
      const evt = JSON.parse(message.value.toString());
      broadcast(evt);
    } catch (e) {
      console.error('Gateway parse error', e);
    }
  }});
  console.log(`WS Gateway on :${port}${wssPath}`);
});
