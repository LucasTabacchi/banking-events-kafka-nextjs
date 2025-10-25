// Cargar .env desde la raíz
import * as dotenv from 'dotenv';
import { fileURLToPath } from 'url';
import path from 'path';
const __dirname = path.dirname(fileURLToPath(import.meta.url));
dotenv.config({ path: path.resolve(__dirname, '../../.env') });

import { Kafka } from 'kafkajs';

const brokers = (process.env.KAFKA_BROKERS || 'localhost:9092').split(',');
const kafka = new Kafka({ brokers });

// Fallbacks por si las envs no están
export const TOPIC_EVENTS = process.env.TOPIC_EVENTS || 'txn.events';

export const consumer = kafka.consumer({ groupId: 'tp7-gateway' });

export async function startKafka() {
  if (!TOPIC_EVENTS) {
    throw new Error('TOPIC_EVENTS no definido');
  }
  await consumer.connect();
  console.log('[gateway] subscribe to', TOPIC_EVENTS);
  await consumer.subscribe({ topic: TOPIC_EVENTS, fromBeginning: true });
}
