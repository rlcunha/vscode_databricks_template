# Databricks Pipelines — Guia do Projeto

## Stack
- **Databricks Asset Bundles (DAB)** para IaC e deploy
- **Delta Live Tables (DLT)** para pipelines declarativos
- **Databricks Workflows** para orquestração de jobs
- **Unity Catalog** com arquitetura Medallion (Bronze / Silver / Gold)
- **Python 3.11+**, PySpark 3.5, Delta Lake 3.2

## Estrutura
```
src/pipelines/bronze/   — Ingestão raw (AutoLoader / Cloud Files)
src/pipelines/silver/   — Limpeza + validação de qualidade (DLT expectations)
src/pipelines/gold/     — Agregações para consumo analítico
src/jobs/               — Tasks de Workflows (não-DLT)
src/utils/              — SparkSession local, helpers de catálogo
resources/pipelines/    — YAML DAB para Delta Live Tables
resources/jobs/         — YAML DAB para Databricks Workflows
tests/unit/             — Testes PySpark locais (sem cluster)
tests/integration/      — Testes contra workspace real
```

## Padrões obrigatórios
- Todas as tabelas seguem o formato `{catalog}.{schema}.{table}`
- Variáveis de ambiente via `spark.conf.get()` nos pipelines DLT
- `@dlt.expect_or_drop` para validações críticas, `@dlt.expect` para métricas
- Testes unitários usam `get_local_spark()` — nunca instanciar SparkSession direto nos testes

## Deploy
```bash
# Validar bundle
databricks bundle validate

# Deploy no ambiente dev
databricks bundle deploy --target dev

# Executar pipeline
databricks bundle run medallion_pipeline --target dev

# Deploy produção
databricks bundle deploy --target prod
```

## Configuração inicial
1. Copiar `.env.example` → `.env` e preencher credenciais
2. `databricks configure --token`
3. Editar `databricks.yml` com o host do workspace
