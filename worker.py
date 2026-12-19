"""
Lê o Stream em Consumer Group e grava cada alerta no SQLite da empresa.

python worker.py worker_1
python worker.py worker_2
"""
import os
import re
import sqlite3
import sys
import time
from pathlib import Path

import redis

REDIS_HOST = os.getenv("REDIS_HOST", "localhost")
REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))

STREAM_NAME = "alerts:events"
GROUP_NAME = "alert-workers"
PAUSA_SEGUNDOS = 4      # simula processamento lento
IDLE_MS = 10_000        # tempo parado na PEL antes de outro worker assumir
BLOCK_MS = 2000         # espera por novos alertas (sem gastar CPU)

BASE_DIR = Path(__file__).resolve().parent

r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)


def garantir_grupo():
    """Cria o grupo (e o Stream, se não existir). BUSYGROUP = já existe, tudo bem."""
    try:
        # id="0": o grupo começa do início do Stream, então alertas enviados
        # antes do primeiro worker subir também são processados.
        r.xgroup_create(STREAM_NAME, GROUP_NAME, id="0", mkstream=True)
        print(f"Grupo '{GROUP_NAME}' criado.")
    except redis.ResponseError as erro:
        if "BUSYGROUP" not in str(erro):
            raise


def salvar_sqlite_empresa(empresa, msg_id, dados, worker_id) -> bool:
    """Grava no banco da empresa. Devolve False se o msg_id já existia."""
    nome = re.sub(r"[^A-Za-z0-9_-]", "_", empresa)  # nome de arquivo seguro
    con = sqlite3.connect(BASE_DIR / f"alertas_{nome}.db", timeout=10)
    try:
        con.execute("PRAGMA journal_mode=WAL")  # painel lê enquanto o worker escreve
        con.execute(
            """CREATE TABLE IF NOT EXISTS alertas (
                   msg_id       TEXT PRIMARY KEY,
                   empresa      TEXT,
                   servico      TEXT,
                   nivel        TEXT,
                   mensagem     TEXT,
                   timestamp    TEXT,
                   processed_by TEXT
               )"""
        )
        cur = con.execute(
            "INSERT OR IGNORE INTO alertas VALUES (?, ?, ?, ?, ?, ?, ?)",
            (
                msg_id,
                empresa,
                dados["servico"],
                dados["nivel"],
                dados["mensagem"],
                dados["timestamp"],
                worker_id,
            ),
        )
        con.commit()
        return cur.rowcount == 1
    finally:
        con.close()


def processar(worker_id, msg_id, dados, origem):
    if not dados:
        r.xack(STREAM_NAME, GROUP_NAME, msg_id)
        return

    print(f"[{worker_id}] {origem}: {msg_id} ({dados['empresa']} / {dados['servico']})")
    print(f"[{worker_id}] processando por {PAUSA_SEGUNDOS}s...")
    time.sleep(PAUSA_SEGUNDOS)

    novo = salvar_sqlite_empresa(dados["empresa"], msg_id, dados, worker_id)
    print(f"[{worker_id}] {'gravado no SQLite' if novo else 'já existia, ignorado (idempotência)'}")

    r.xack(STREAM_NAME, GROUP_NAME, msg_id)
    print(f"[{worker_id}] XACK {msg_id}")


def iteracao(worker_id):
    _, reivindicadas, *_ = r.xautoclaim(
        STREAM_NAME, GROUP_NAME, worker_id, min_idle_time=IDLE_MS, start_id="0-0", count=5
    )
    for msg_id, dados in reivindicadas:
        processar(worker_id, msg_id, dados, "XAUTOCLAIM (alerta órfão assumido)")

    resposta = r.xreadgroup(
        GROUP_NAME, worker_id, {STREAM_NAME: ">"}, count=1, block=BLOCK_MS
    )
    for _, mensagens in resposta:
        for msg_id, dados in mensagens:
            processar(worker_id, msg_id, dados, "XREADGROUP (alerta novo)")


def main():
    if len(sys.argv) != 2:
        sys.exit("Uso: python worker.py <worker_1|worker_2>")
    worker_id = sys.argv[1]

    garantir_grupo()
    print(f"[{worker_id}] aguardando alertas em '{STREAM_NAME}'...")
    try:
        while True:
            iteracao(worker_id)
    except KeyboardInterrupt:
        print(f"\n[{worker_id}] encerrado.")


if __name__ == "__main__":
    main()
