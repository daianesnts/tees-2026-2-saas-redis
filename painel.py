"""
python painel.py --empresa A --port 8001
python painel.py --empresa B --port 8002
"""
import argparse
import os
import sqlite3
from pathlib import Path

import redis
import redis.asyncio as aioredis
import uvicorn
from fastapi import FastAPI
from fastapi.responses import FileResponse, StreamingResponse

REDIS_HOST = os.getenv("REDIS_HOST", "localhost")
REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))
HISTORICO_LIMITE = 500

BASE_DIR = Path(__file__).resolve().parent

# Preenchido no __main__
cfg = {"empresa": "", "port": 0}

app = FastAPI(title="Painel de Alertas")

# Conexão comum (cache e /config) e conexão assíncrona usada só para criar
# os objetos de Pub/Sub. Cada cliente SSE ganha o seu próprio PubSub, ou seja,
# uma conexão dedicada ao SUBSCRIBE (o Redis não aceita GET/XADD nela).
r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)
ra = aioredis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)


def canal() -> str:
    return f"tenant:{cfg['empresa']}:live"


def db_nome() -> str:
    return f"alertas_{cfg['empresa']}.db"

# GET /         -> static/index.html
@app.get("/")
def index():
    return FileResponse(BASE_DIR / "static" / "index.html")

# GET /config   -> dados da empresa (título e subtítulo da página)
@app.get("/config")
def config():
    return {
        "empresa": cfg["empresa"],
        "port": cfg["port"],
        "canal_pubsub": canal(),
        "db_file": db_nome(),
    }


async def eventos_live():
    """Gerador SSE: um SUBSCRIBE dedicado por navegador conectado."""
    pubsub = ra.pubsub()
    try:
        await pubsub.subscribe(canal())
        await pubsub.get_message(timeout=5)
        yield "event: connected\ndata: ok\n\n"
        while True:
            msg = await pubsub.get_message(ignore_subscribe_messages=True, timeout=15)
            if msg is None:
                yield ": keepalive\n\n"
            else:
                yield f"data: {msg['data']}\n\n"
    finally:
        await pubsub.unsubscribe()
        fechar = getattr(pubsub, "aclose", None) or pubsub.close
        await fechar()

# GET /live       -> SSE com os avisos ao vivo do canal tenant:<empresa>:live
@app.get("/live")
async def live():
    return StreamingResponse(
        eventos_live(),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )


def ler_alertas() -> list[dict]:
    """Lê o SQLite da empresa. Antes do worker gravar algo, devolve lista vazia."""
    caminho = BASE_DIR / db_nome()
    if not caminho.exists():
        return []
    try:
        con = sqlite3.connect(caminho, timeout=5)
        con.row_factory = sqlite3.Row
        try:
            linhas = con.execute(
                "SELECT msg_id, servico, nivel, mensagem, timestamp, processed_by "
                "FROM alertas ORDER BY timestamp DESC, msg_id DESC LIMIT ?",
                (HISTORICO_LIMITE,),
            ).fetchall()
        finally:
            con.close()
    except sqlite3.OperationalError:  # arquivo existe, mas a tabela ainda não
        return []
    return [dict(linha) for linha in linhas]

# GET /historico  -> status em cache (Redis) + alertas gravados no SQLite
@app.get("/historico")
def historico():
    prefixo = f"cache:status:{cfg['empresa']}:"
    chaves = list(r.scan_iter(match=prefixo + "*"))
    valores = r.mget(chaves) if chaves else []
    cache = {
        chave.removeprefix(prefixo): valor
        for chave, valor in zip(chaves, valores)
        if valor is not None  # a chave pode expirar entre o SCAN e o MGET
    }
    return {"cache": cache, "alertas": ler_alertas()}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Painel de uma empresa")
    parser.add_argument("--empresa", required=True, help="A ou B")
    parser.add_argument("--port", type=int, required=True, help="8001 (A) ou 8002 (B)")
    args = parser.parse_args()

    cfg["empresa"] = args.empresa.strip().upper()
    cfg["port"] = args.port
    uvicorn.run(app, host="127.0.0.1", port=args.port)
