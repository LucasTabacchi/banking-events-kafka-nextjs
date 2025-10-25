// Cargar .env desde la raíz
import * as dotenv from 'dotenv';
import { fileURLToPath } from 'url';
import path from 'path';
const __dirname = path.dirname(fileURLToPath(import.meta.url));
dotenv.config({ path: path.resolve(__dirname, '../../.env') });

import { Kafka } from 'kafkajs';

const brokers = (process.env.KAFKA_BROKERS || 'localhost:9092').split(',');
export const TOPIC_COMMANDS = process.env.TOPIC_COMMANDS || 'txn.commands';
export const TOPIC_EVENTS   = process.env.TOPIC_EVENTS   || 'txn.events';
export const TOPIC_DLQ      = process.env.TOPIC_DLQ      || 'txn.dlq';

const kafka = new Kafka({ clientId: 'tp7-orchestrator', brokers });
export const consumer = kafka.consumer({ groupId: 'tp7-orchestrator' });
export const producer = kafka.producer();
const admin = kafka.admin();

export async function startKafka() {
  console.log('[orch] brokers =', brokers, 'cmd=', TOPIC_COMMANDS, 'evt=', TOPIC_EVENTS, 'dlq=', TOPIC_DLQ);

  await producer.connect();
  await consumer.connect();
  await admin.connect();

  const topics = await admin.listTopics();
  const toCreate = [];
  for (const t of [TOPIC_COMMANDS, TOPIC_EVENTS, TOPIC_DLQ]) {
    if (!topics.includes(t)) toCreate.push({ topic: t, numPartitions: 1, replicationFactor: 1 });
  }
  if (toCreate.length) {
    console.log('[orch] creating topics:', toCreate.map(t => t.topic));
    await admin.createTopics({ topics: toCreate, waitForLeaders: true });
  }
  await admin.disconnect();

  await consumer.subscribe({ topic: TOPIC_COMMANDS, fromBeginning: true });
}
