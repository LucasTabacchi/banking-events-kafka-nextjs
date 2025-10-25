export function envelope({ type, transactionId, userId, payload }) {
  return { type, transactionId, userId, timestamp: new Date().toISOString(), payload };
}
