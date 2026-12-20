# Mini-SaaS de Alertas Multi-Tenant com Redis

Projeto de demonstração de um sistema de alertas multi-tenant utilizando **FastAPI**, **Redis** (Rate Limit, Cache, Streams com Consumer Groups e Pub/Sub) e **SQLite** isolado por empresa.

## Arquitetura

- **API Central (`api.py`)**: recebe alertas via `POST /api/alerts`, aplica rate limit por empresa (10 req/min), atualiza cache de status (TTL 120s), publica no Stream `alerts:events` e notifica em tempo real via Pub/Sub (`tenant:<EMPRESA>:live`).
- **Workers (`worker.py`)**: consomem o Stream `alerts:events` usando Consumer Group (`alert-workers`), simulam processamento, gravam os alertas de forma idempotente em bancos SQLite separados por empresa (`alertas_<EMPRESA>.db`) e enviam `XACK`.
- **Painéis (`painel.py`)**: interface web (`static/index.html`) por empresa com atualizações ao vivo via SSE (`/live`) e consulta de histórico/cache (`/historico`).

## Pré-requisitos

- **Docker** e **Docker Compose** (para subir o Redis `7-alpine`)
- **Python 3.10+** e `pip`
- *(Opcional)* **Bruno** (coleção pronta na pasta `bruno/`) ou `curl` / PowerShell para enviar requisições de teste

## Passos para reproduzir

### 1. Subir o Redis

Na pasta do projeto (`tees-2026-2-saas-redis`), execute:

```bash
docker compose up -d
```

Verifique se o container `mini-saas-redis` está rodando:

```bash
docker compose ps
```

### 2. Configurar variáveis de ambiente (opcional)

Por padrão, a aplicação usa `REDIS_HOST=localhost` e `REDIS_PORT=6379`. Se quiser personalizar, copie o arquivo de exemplo:

```bash
cp .env.example .env
```

### 3. Instalar dependências Python

Crie e ative um ambiente virtual e instale os pacotes necessários:

**Windows (PowerShell):**
```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

**Linux / macOS:**
```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

### 4. Iniciar os serviços

Abra **terminais separados** (com o ambiente virtual ativado) na pasta `tees-2026-2-saas-redis` e execute cada componente:

**Terminal 1 — API Central (porta 8000):**
```bash
uvicorn api:app --reload --port 8000
```

**Terminal 2 — Worker 1:**
```bash
python worker.py worker_1
```

**Terminal 3 — Worker 2 (opcional, para testar divisão de carga e failover):**
```bash
python worker.py worker_2
```

**Terminal 4 — Painel Empresa A (porta 8001):**
```bash
python painel.py --empresa A --port 8001
```

**Terminal 5 — Painel Empresa B (porta 8002):**
```bash
python painel.py --empresa B --port 8002
```

### 5. Acessar os painéis

Abra no navegador:
- Empresa A: `http://localhost:8001`
- Empresa B: `http://localhost:8002`

### 6. Enviar alertas de teste

Você pode usar a coleção do **Bruno** na pasta `bruno/` (`Alerta Empresa A.bru` e `Alerta Empresa B.bru`) ou enviar diretamente via terminal:

**PowerShell:**
```powershell
Invoke-RestMethod -Uri "http://localhost:8000/api/alerts" -Method Post -ContentType "application/json" -Body '{"empresa":"A","servico":"checkout","nivel":"critico","mensagem":"Falha no gateway de pagamento"}'
```

**curl:**
```bash
curl -X POST http://localhost:8000/api/alerts \
  -H "Content-Type: application/json" \
  -d '{"empresa":"A","servico":"checkout","nivel":"critico","mensagem":"Falha no gateway de pagamento"}'
```

## Encerrando o ambiente

- Pressione `Ctrl+C` nos terminais da API, workers e painéis.
- Para parar o container do Redis:
  ```bash
  docker compose down
  ```
- Para remover também o volume de dados do Redis:
  ```bash
  docker compose down -v
  ```
