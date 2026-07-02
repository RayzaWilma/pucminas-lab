# Lab — Orquestração de Workflows: ShopBrasil Pricing Pipeline

> Pipeline ETL completo: FakeStore API → Pandas → PostgreSQL com Dynamic Task Mapping

---

## 📋 Visão Geral

O **ShopBrasil Pricing Pipeline** é um DAG Apache Airflow modular que:
- Extrai dados de produtos da **FakeStore API** (sem autenticação)
- Calcula **métricas de preço por categoria** (min, max, média, quantidade)
- Persiste os resultados em **PostgreSQL analítico** (idempotente)
- Executa **paralelamente** usando Dynamic Task Mapping (fan-out/fan-in)
- Limita concorrência com **pool customizado** (`ecommerce_pool`)

**Características:**
- ✅ Execução diária às 06:00 (fuso horário: America/Sao_Paulo)
- ✅ Retry automático com backoff exponencial
- ✅ TaskFlow API para comunicação entre tasks
- ✅ Callbacks para monitoramento (sucesso, falha, retry)
- ✅ Carga idempotente (DELETE + INSERT por data)

---

## 📁 Estrutura do Projeto

```
lab-airflow/
├── docker-compose.yml                    ← ambiente completo (Airflow + 2 bancos + pool)
├── dags/
│   ├── shopbrasil_pricing_pipeline.py   ← DAG principal (TaskGroups + Dynamic Mapping)
│   └── clima_etl.py                     ← (legacy, não usado neste lab)
├── plugins/
│   └── shopbrasil/
│       ├── __init__.py
│       ├── bootstrap.py                 ← cria pool automaticamente
│       ├── config.py                    ← configurações centralizadas
│       ├── schemas.py                   ← schemas tipados (Pydantic)
│       ├── callbacks.py                 ← on_success, on_failure, on_retry
│       ├── api.py                       ← integração com FakeStore API
│       ├── validate.py                  ← validação de produtos
│       ├── categories.py                ← descoberta dinâmica de categorias
│       ├── transform.py                 ← cálculo de métricas
│       └── load.py                      ← carga idempotente no PostgreSQL
├── scripts/
│   ├── testar_dag_local.py             ← testa as funções sem o Airflow
│   └── inspecionar_resultado.py        ← consulta o banco após a execução
├── sql/
│   └── init.sql                        ← cria as tabelas no postgres-lab
├── logs/                               ← criada automaticamente pelo Airflow
└── README.md
```

---

## 🔧 Pré-requisitos

| Ferramenta | Versão Mínima | Verificar com |
|------------|---------------|---------------|
| Docker Desktop | 4.x | `docker --version` |
| Docker Compose | v2 (embutido) | `docker compose version` |
| Python | 3.9+ (opcional, para scripts locais) | `python --version` |

> **RAM mínima:** 4 GB livres para o Docker. O Airflow com LocalExecutor usa ~1.5 GB.

---

## 🚀 Passo 1 — Subir o Ambiente

```bash
# Clone o repositório
cd lab-airflow

# Subir todos os serviços em background
docker compose up -d

# Acompanhar a inicialização
docker compose ps

# Ver logs em tempo real (opcional)
docker compose logs -f airflow-webserver
```

Aguarde até ver `healthy` em todos os containers:

```
NAME                   STATUS
airflow-meta-db        healthy
airflow-lab-db         healthy
airflow-scheduler      healthy
airflow-webserver      healthy
```

> ⏱️ Primeira vez: pode levar 2-3 minutos para baixar as imagens.

### ✅ O que ocorre automaticamente:
- ✓ Banco de metadados do Airflow é criado
- ✓ Usuário admin (`admin`/`admin`) é criado
- ✓ Connection `postgres_lab` é configurada
- ✓ **Pool `ecommerce_pool` é criado** (2 slots para limitar concorrência)
- ✓ DAG `shopbrasil_pricing_pipeline` fica disponível

---

## 🌐 Passo 2 — Acessar a UI

Abra no navegador: **http://localhost:8080**

| Campo | Valor |
|-------|-------|
| Usuário | `admin` |
| Senha | `admin` |

---

## ▶️ Passo 3 — Ativar e Executar o DAG

1. Na lista de DAGs, localize **`shopbrasil_pricing_pipeline`**
2. Clique no **toggle à esquerda** para ativar (passa de cinza para azul)
3. Clique em **▶ Trigger DAG** (ícone de play) e confirme
4. Observe as tasks no **Grid View**:
   - `ingestao.buscar_produtos` → coleta catálogo da API
   - `ingestao.validar_produtos` → valida integridade
   - `ingestao.listar_categorias` → descobre categorias
   - `analise.calcular_metricas[electronics]`, `[jewelery]`, etc. → **fan-out paralelo**
   - `analise.consolidar` → fan-in
   - `analise.carregar` → persiste no PostgreSQL
   - `analise.verificar` → valida pós-carga

> 💡 As tasks de `calcular_metricas` executam **em paralelo** (limitadas a 2 simultâneas pelo pool).

---

## 📊 Passo 4 — Explorar a Interface

### Grid View
- Mostra a topologia completa com as tasks mapeadas
- A cor das tasks indica status:
  - 🟢 Verde = sucesso
  - 🟠 Laranja = retry em andamento
  - 🔴 Vermelho = falha
  - 🔵 Azul = em execução

### Logs de uma Task
- Clique em qualquer task no Grid View
- Selecione **Log** no painel direito
- Veja os detalhes da execução (incluindo pool utilizado)

### TaskGroups
- Clique em `ingestao` ou `analise` para expandir/colapsar
- Visualize a hierarquia de tasks

### Gantt Chart
- Na página do DAG, abra uma run específica
- Selecione a aba **Gantt**
- Observe o tempo de cada task — qual foi a mais lenta?
- **Dica:** As tasks de `calcular_metricas` rodam em paralelo (máx 2 simultâneas)

### XComs (comunicação entre tasks)
- Menu superior: **Admin → XComs**
- Filtre por `dag_id = shopbrasil_pricing_pipeline`
- Veja os dados trocados:
  - `buscar_produtos` → lista de produtos
  - `validar_produtos` → produtos validados
  - `listar_categorias` → lista de categorias (alimenta o fan-out)
  - `calcular_metricas` → métricas por categoria

### Pools
- Menu superior: **Admin → Pools**
- Localize **`ecommerce_pool`** (2 slots)
- Veja quantas tasks estão aguardando por slot disponível

### Connection
- Menu superior: **Admin → Connections**
- Localize **`postgres_lab`** — criada pelo `airflow-init`
- Detalhes:
  - Host: `postgres-lab`
  - Port: `5432`
  - Database: `labdb`
  - User: `lab`

---

## 💾 Passo 5 — Inspecionar os Dados no Banco

O banco de destino está acessível em `localhost:5433`:

```bash
# Usando psql (se instalado)
psql -h localhost -p 5433 -U lab -d labdb

# Ou usando o container diretamente
docker exec -it airflow-lab-db psql -U lab -d labdb

# Consultas úteis:
SELECT categoria, COUNT(*) as total_produtos, 
       ROUND(AVG(preco_medio)::numeric, 2) as media_precos
FROM precos_categoria
GROUP BY categoria
ORDER BY media_precos DESC;

SELECT * FROM precos_categoria 
WHERE data_referencia = CURRENT_DATE 
ORDER BY categoria;
```

Ou usando o script Python:

```bash
python scripts/inspecionar_resultado.py
python scripts/inspecionar_resultado.py --data 2026-07-01
```

---

## 🔄 Passo 6 — Dynamic Task Mapping e Paralelismo

A DAG demonstra dois recursos avançados:

### Dynamic Task Mapping (Fan-out)
```python
metricas_por_categoria = calcular_metricas.partial(
    produtos=produtos_validados,
).expand(categoria=categorias)
```
- Uma task é criada **para cada categoria** descoberta em runtime
- Sem necessidade de conhecer as categorias antecipadamente

### Pool (Limitar Concorrência)
```python
@task(task_id="calcular_metricas", pool=ECOMMERCE_POOL)
```
- Máximo **2 tasks de `calcular_metricas` rodando simultaneamente**
- Evita sobrecarga da API FakeStore
- Outras tasks aguardam em fila

**Para observar:**
1. Abra o Gantt Chart
2. Veja que não há mais de 2 tasks de `calcular_metricas` rodando ao mesmo tempo
3. Menu **Admin → Pools** mostra quantas tasks estão na fila

---

## ⚙️ Configuração Customizável

As configurações estão centralizadas em `plugins/shopbrasil/config.py`:

```python
# Agendamento
SCHEDULE_CRON = "0 6 * * *"        # 06:00 diariamente
START_DATE = pendulum.parse("2026-01-01")
TZ = "America/Sao_Paulo"
CATCHUP = False

# Pool
ECOMMERCE_POOL = "ecommerce_pool"
ECOMMERCE_POOL_SLOTS = 2

# Connection
POSTGRES_CONN_ID = "postgres_lab"

# API
FAKESTORE_PRODUCTS_URL = "https://fakestoreapi.com/products"
API_REQUEST_TIMEOUT = 30
```

**Para alterar:**
1. Edite `plugins/shopbrasil/config.py`
2. Salve o arquivo
3. O Airflow recarrega automaticamente em ~30s
4. A próxima execução usará as novas configurações

---

## 🧪 Testar as Funções Localmente

Para testar transformações sem o Airflow:

```bash
pip install requests pandas psycopg2-binary

python scripts/testar_dag_local.py
python scripts/testar_dag_local.py --step fetch
python scripts/testar_dag_local.py --step transform
```

---

## 🧬 Simular Falhas e Observar Retry

1. Edite `plugins/shopbrasil/api.py`
2. Na função `fetch_products()`, altere a URL:
   ```python
   url = "https://api.open-meteo.com/ROTA_INVALIDA"
   ```
3. Salve o arquivo — o Airflow detecta em ~30s
4. Acione o DAG novamente
5. Observe no Grid View:
   - Task ficando **laranja** (retry em andamento)
   - Logs mostrando tentativas com backoff exponencial
   - Task ficando **vermelha** após esgotar os 3 retries

6. Corrija a URL, salve, reexecute → tasks ficam verdes

---

## 🛑 Derrubar o Ambiente

```bash
# Para os containers (mantém os dados)
docker compose down

# Para e apaga tudo (volumes incluídos — CUIDADO!)
docker compose down -v
```

---

## 📝 Entregável

Ao final do lab, entregar evidências:

- [ ] Print do **Grid View** mostrando a execução completa (ingestao + analise)
- [ ] Print do **Gantt Chart** mostrando paralelismo de `calcular_metricas`
- [ ] Print do **XComs** mostrando lista de categorias (entrada do fan-out)
- [ ] Print do **Pools** mostrando `ecommerce_pool` com slots ocupados
- [ ] Output do comando SQL mostrando métricas no PostgreSQL
- [ ] Print de **logs** mostrando sucesso de uma task (incluindo pool utilizado)

---

## 🆘 Troubleshooting

| Problema | Solução |
|----------|---------|
| `localhost:8080` não abre | `docker compose ps` — verificar se `airflow-webserver` está `healthy` |
| DAG não aparece na UI | `docker compose logs airflow-scheduler \| grep shopbrasil` |
| "references non-existent pools" | Pool `ecommerce_pool` não foi criado — `docker logs airflow-init \| grep pool` |
| Task travada em "running" | Clique na task → **Clear** → Confirm |
| Erro de Connection | **Admin → Connections** → verificar `postgres_lab` (host, port, user, password) |
| Pool sempre em fila | Aumentar `ECOMMERCE_POOL_SLOTS` em `plugins/shopbrasil/config.py` |
| API retornando erro | FakeStore pode estar indisponível — tentar novamente ou aguardar |
| Sem espaço em disco | `docker system prune` para liberar imagens antigas |
| Erro de memória | Aumentar RAM do Docker Desktop (Settings → Resources) |

---

## 📚 Referências

- [Apache Airflow Docs](https://airflow.apache.org/docs/)
- [TaskFlow API](https://airflow.apache.org/docs/apache-airflow/stable/tutorial/taskflow.html)
- [Dynamic Task Mapping](https://airflow.apache.org/docs/apache-airflow/stable/concepts/dynamic-task-mapping.html)
- [Pools & Concurrency](https://airflow.apache.org/docs/apache-airflow/stable/concepts/pools.html)
- [FakeStore API Docs](https://fakestoreapi.com/docs)

