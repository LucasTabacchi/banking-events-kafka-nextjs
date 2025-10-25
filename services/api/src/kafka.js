// Cargar .env desde la raíz del proyecto
import * as dotenv from 'dotenv';
import { fileURLToPath } from 'url';
import path from 'path';
const __dirname = path.dirname(fileURLToPath(import.meta.url));
dotenv.config({ path: path.resolve(__dirname, '../../.env') });

import { Kafka } from 'kafkajs';

const brokers = (process.env.KAFKA_BROKERS || 'localhost:9092').split(',');
const TOPIC_COMMANDS = process.env.TOPIC_COMMANDS || 'txn.commands';

// Client con id explícito (útil para logs)
const kafka = new Kafka({ clientId: 'tp7-api', brokers });

export const producer = kafka.producer();

// (opcional) admin para verificar/crear topic al inicio
const admin = kafka.admin();

export async function startKafka() {
  console.log('[api] brokers =', brokers, 'topic =', TOPIC_COMMANDS);
  await producer.connect();
  await admin.connect();
  // crea el topic si no existe
  const topics = await admin.listTopics();
  if (!topics.includes(TOPIC_COMMANDS)) {
    console.log(`[api] creating topic ${TOPIC_COMMANDS} ...`);
    await admin.createTopics({
      topics: [{ topic: TOPIC_COMMANDS, numPartitions: 1, replicationFactor: 1 }],
      waitForLeaders: true,
    });
    console.log(`[api] topic ${TOPIC_COMMANDS} created`);
  }
  await admin.disconnect();
}

export async function publishCommand(key, message) {
  try {
    await producer.send({
      topic: TOPIC_COMMANDS,
      messages: [{ key, value: JSON.stringify(message) }],
    });
  } catch (err) {
    console.error('[api] publish failed:', err?.message || err);
    throw err;
  }
}

export { TOPIC_COMMANDS };
