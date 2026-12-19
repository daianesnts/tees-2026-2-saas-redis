import json
import os
from datetime import datetime, timezone

import redis
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel

# Configuração do Redis 
REDIS_HOST = os.getenv("REDIS_HOST", "localhost")
REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))
RATE_LIMIT_MAX = 10
RATE_LIMIT_WINDOW_SECONDS = 60
CACHE_TTL_SECONDS = 120
STREAM_NAME = "alerts:events"
STREAM_MAXLEN = 1000

app = FastAPI(title="Mini-SaaS de Alertas Multi-Tenant (API Central)")

# Conexão com o Redis
r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)


class AlertRequest(BaseModel):
    empresa: str
    servico: str
    nivel: str
    mensagem: str


@app.post("/api/alerts")
def criar_alerta(alerta: AlertRequest):
    empresa = alerta.empresa.strip().upper()
    servico = alerta.servico.strip()
    nivel = alerta.nivel.strip().lower()
    mensagem = alerta.mensagem.strip()

    # 1. Rate Limit atômico por empresa
    chave_rl = f"ratelimit:tenant:{empresa}:minuto"
    hits = r.incr(chave_rl)
    if hits == 1:
        r.expire(chave_rl, RATE_LIMIT_WINDOW_SECONDS)
    if hits > RATE_LIMIT_MAX:
        raise HTTPException(
            status_code=429,
            detail=f"Limite de {RATE_LIMIT_MAX} alertas/min atingido para a Empresa {empresa}",
        )

    # 2. Cache em RAM com TTL de 120s
    chave_cache = f"cache:status:{empresa}:{servico}"
    r.set(chave_cache, nivel, ex=CACHE_TTL_SECONDS)

    # Monta o payload padronizado com timestamp
    timestamp = datetime.now(timezone.utc).isoformat()
    payload = {
        "empresa": empresa,
        "servico": servico,
        "nivel": nivel,
        "mensagem": mensagem,
        "timestamp": timestamp,
    }

    # 3. Stream
    msg_id = r.xadd(STREAM_NAME, payload, maxlen=STREAM_MAXLEN, approximate=True)

    # 4. Pub/Sub isolado por empresa
    canal_pubsub = f"tenant:{empresa}:live"
    evento_ao_vivo = {"id": msg_id, **payload}
    ouvintes = r.publish(canal_pubsub, json.dumps(evento_ao_vivo))

    return {
        "status": "aceito",
        "msg_id": msg_id,
        "empresa": empresa,
        "canal_pubsub": canal_pubsub,
        "ouvintes_ao_vivo": ouvintes,
        "rate_limit_hits": hits,
    }