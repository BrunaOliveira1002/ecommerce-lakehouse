# ecommerce-lakehouse

![CI](https://github.com/BrunaOliveira1002/ecommerce-lakehouse/actions/workflows/ci.yml/badge.svg)

Pipeline de dados **end-to-end** com os dados reais de e-commerce do [Olist](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce):
três bancos de origem → Data Lake no **AWS S3** → Lakehouse no **Databricks** (arquitetura medalhão) → dashboards no **Databricks** e no **Power BI**,
com orquestração no **Airflow**, checagens de qualidade de dados, histórico SCD2 e testes automatizados no GitHub Actions.

## Arquitetura

```mermaid
flowchart LR
    subgraph Origem["Origem (Docker)"]
        PG[(PostgreSQL<br/>vendas e logística)]
        MY[(MySQL<br/>catálogo)]
        MG[(MongoDB<br/>avaliações)]
    end

    AF{{Airflow<br/>DAG diária}}

    subgraph Lake["Data Lake"]
        S3[(AWS S3<br/>raw / Parquet)]
    end

    subgraph Lakehouse["Databricks · Delta Lake"]
        BZ[Bronze<br/>cópia fiel]
        SV[Silver<br/>limpa e padronizada]
        GD[Gold<br/>modelo estrela]
        DQ[Qualidade de dados<br/>15 regras]
    end

    subgraph BI["Consumo"]
        DB[Dashboard<br/>Databricks]
        PBI[Power BI]
    end

    PG & MY & MG --> AF --> S3 --> BZ --> SV --> GD --> DB & PBI
    GD -.-> DQ
```

| Camada | O que acontece |
|---|---|
| **Origem** | O dataset do Olist foi dividido em 3 bancos para simular os sistemas de uma loja: PostgreSQL (pedidos, itens, pagamentos, clientes, geolocalização), MySQL (produtos, vendedores) e MongoDB (avaliações). |
| **Ingestão** | [`extract_to_s3.py`](ingestion/extract_to_s3.py) extrai cada tabela para Parquet em `raw/{fonte}/{tabela}/ingestion_date=AAAA-MM-DD/`. Valores monetários são mantidos como decimal. |
| **Orquestração** | A DAG [`extract_sources_to_s3`](airflow/dags/extract_sources_to_s3.py) roda diariamente as 3 extrações em paralelo, com retry. |
| **Bronze** | Cópia fiel do S3 em tabelas Delta, com colunas de auditoria (`_ingestion_date`, `_source_system`, `_ingested_at`). Idempotente por data. |
| **Silver** | Tipos corrigidos, nomes padronizados, categorias traduzidas, geolocalização deduplicada (1 linha por CEP) e coordenadas fora do Brasil removidas. |
| **Gold** | Modelo estrela: `fact_sales` (112.650 itens) + `dim_customers`, `dim_products`, `dim_sellers`, `dim_date` e `dim_sellers_history` (SCD2). |

## Dashboards

**Databricks AI/BI**

![Dashboard no Databricks](docs/images/dashboard_databricks.png)

**Power BI** (conectado ao SQL Warehouse do Databricks)

![Dashboard no Power BI](docs/images/dashboard_powerbi.png)

As consultas do dashboard estão em [`dashboard_queries.sql`](sql/databricks/dashboard_queries.sql) e o modelo do relatório (sem dados) em [`ecommerce_olist.pbit`](powerbi/ecommerce_olist.pbit).

## Insights de negócio

- **Atraso derruba a satisfação:** pedidos entregues no prazo têm nota média **4,29**; pedidos atrasados, **2,27**.
- **93% das entregas chegam no prazo** (contando pedidos entregues, não itens).
- **São Paulo concentra o faturamento:** mais de R$ 5 milhões, cerca de 3 vezes o segundo estado (RJ).
- **Black Friday:** o pico de vendas é em nov/2017, perto de R$ 1 milhão no mês.
- **Saúde e beleza** é a categoria que mais fatura, seguida de relógios/presentes e cama/mesa/banho.

## Destaques técnicos

- **Qualidade de dados:** [15 regras SQL](databricks/04_data_quality_checks.py) (chaves únicas, integridade referencial, faixas de valores, datas incoerentes). Os resultados são gravados em `quality.check_results`, e o notebook falha se uma regra crítica falhar. Encontrou, por exemplo, 166 pedidos com data de envio anterior à compra.
- **SCD2:** [`dim_sellers_history`](databricks/05_scd2_sellers.py) guarda o histórico de endereço dos vendedores, com `valid_from`, `valid_to` e `is_current`, montado a partir dos snapshots diários da Bronze. Testado com uma mudança de endereço simulada na origem.
- **Validação entre ferramentas:** os números do Power BI foram conferidos contra o Databricks. A média de nota no Power BI saía **4,21** em vez de **4,29**, porque a fato é por item, e um pedido com vários itens "votava" várias vezes. Foi corrigido com uma medida DAX que calcula a média por pedido.
- **Segurança:** nenhuma senha ou chave no código. Usamos `.env` local (no `.gitignore`), secret scope no Databricks e um usuário IAM com acesso só ao bucket do projeto.
- **Custo zero na nuvem:** bancos e Airflow rodam no Docker local; na AWS só existe o bucket S3.
- **CI:** cada push roda os testes no GitHub Actions.

## Próximos passos

O que eu faria para levar o projeto adiante:

- **Usar o histórico SCD2 na fato:** hoje a `fact_sales` liga com a `dim_sellers`
  (endereço atual). O próximo passo é um *join point-in-time* com a `dim_sellers_history`,
  para cada venda pegar o endereço do vendedor **na data da compra**.
- **Mais testes:** testar o `upload_parquet` com um S3 simulado (mock) e checar se
  a DAG do Airflow carrega sem erros.
- **Orquestração completa:** fazer o Airflow disparar também os notebooks do
  Databricks (Bronze → Gold) depois da extração.
- **CD:** publicar os notebooks no Databricks automaticamente a cada push na `main`.
- **Carga incremental:** hoje cada extração copia as tabelas inteiras. Com volumes
  maiores, o ideal é extrair só o que mudou.

## Tecnologias

Python · Pandas · SQL · PostgreSQL · MySQL · MongoDB · Docker · Apache Airflow · AWS S3 · Databricks (PySpark, Delta Lake, Unity Catalog) · Power BI (DAX) · pytest · GitHub Actions

## Estrutura de pastas

```
airflow/dags/     DAG de extração diária
databricks/       notebooks Bronze, Silver, Gold, qualidade e SCD2 (rodar em ordem)
docker/           docker-compose dos bancos e do Airflow
docs/images/      prints dos dashboards
ingestion/        extração dos bancos para o S3
notebooks/        exploração dos dados com Pandas (Jupyter)
powerbi/          modelo do relatório Power BI (.pbit)
seeds/            carga dos CSVs do Olist nos bancos de origem
sql/              DDL dos bancos e consultas do dashboard
tests/            testes automatizados (pytest)
```

## Como rodar

**Pré-requisitos:** Python 3.12, Docker Desktop, conta AWS com um bucket S3, Databricks (Free Edition serve) e Power BI Desktop (opcional).

1. **Configurar os segredos**
   ```powershell
   copy .env.example .env   # depois preencha os valores
   ```

2. **Instalar as dependências**
   ```powershell
   python -m venv .venv
   .venv\Scripts\Activate.ps1
   pip install -r requirements-dev.txt
   ```

3. **Subir os bancos e carregar os dados**
   Baixe o dataset do Olist no Kaggle, extraia os CSVs em `data/raw/` e rode:
   ```powershell
   docker compose --env-file .env -f docker/docker-compose.yml up -d
   python seeds/load_postgres.py
   python seeds/load_mysql.py
   python seeds/load_mongo.py
   ```

4. **Extrair para o S3** (manualmente ou pelo Airflow)
   ```powershell
   python ingestion/extract_to_s3.py --source all
   # ou, com o Airflow (UI em http://127.0.0.1:8080):
   docker compose --env-file .env -f docker/docker-compose.yml --profile airflow up -d
   ```

5. **Databricks:** crie o secret scope `aws` (chaves `access-key-id` e `secret-access-key`), clone o repositório como Git folder e rode os notebooks de `databricks/` em ordem (01 → 05).

6. **Testes**
   ```powershell
   python -m pytest
   ```

---

Projeto de portfólio feito por **Bruna Oliveira** para aprender Engenharia de Dados na prática.
