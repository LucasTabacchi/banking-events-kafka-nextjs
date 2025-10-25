import express from 'express';
import cors from 'cors';
import { v4 as uuid } from 'uuid';
import { startKafka, publishCommand } from './kafka.js';
import { envelope } from './envelope.js';
import 'dotenv/config';

const app = express();
app.use(cors());
app.use(express.json());

app.post('/transactions', async (req, res) => {
  try {
    const { fromAccount, toAccount, amount, currency = 'ARS', userId } = req.body;
    const transactionId = uuid();
    const evt = envelope({
      type: 'TransactionInitiated',
      transactionId,
      userId,
      payload: { fromAccount, toAccount, amount, currency, userId }
    });

    await publishCommand(transactionId, evt);
    res.status(202).json({ ok: true, transactionId });
  } catch (e) {
    console.error(e);
    res.status(500).json({ ok: false, error: 'failed_to_publish' });
  }
});

app.get('/health', (_, res) => res.json({ ok: true }));

const port = process.env.API_PORT || 3001;
startKafka().then(() => app.listen(port, () => console.log(`API on :${port}`)));
