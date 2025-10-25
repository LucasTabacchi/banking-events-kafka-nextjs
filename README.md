# TP7 — Sistema de eventos bancarios con Kafka → React/NextJS

## Cómo correr
1. `docker compose up -d` (Kafka + Kafka UI opcional en http://localhost:8088)
2. `cd services/api && npm i && npm start`
3. `cd services/orchestrator && npm i && npm start`
4. `cd services/gateway && npm i && npm start`
5. `cd app && npm i && npm run dev` → http://localhost:3000

## Variables de entorno
- `.env` en la raíz (ya creado) para brokers y tópicos.
- `.env.local` en `app/` (opcional) para URLs públicas de API/WS.
