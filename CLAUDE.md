# Databricks Pipelines — Guia do Projeto

## Stack
- **Databricks Asset Bundles (DAB)** para IaC e deploy
- **Delta Live Tables (DLT)** para pipelines declarativos
- **Databricks Workflows** para orquestração de jobs
- **Unity Catalog** com arquitetura Medallion (Bronze / Silver / Gold)
- **Python 3.13** (atenção: PySpark 3.5 pode ter incompatibilidades — usar Python 3.11 se houver erros)
- **PySpark 3.5**, Delta Lake 3.2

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
docs/                   — Guideline HTML com erros conhecidos e padrões
```

## Padrões obrigatórios
- Todas as tabelas seguem o formato `{catalog}.{schema}.{table}`
- Variáveis de ambiente via `spark.conf.get()` nos pipelines DLT
- `@dlt.expect_or_drop` para validações críticas, `@dlt.expect` para métricas
- Testes unitários usam `get_local_spark()` — nunca instanciar SparkSession direto nos testes
- `workspace.host` no `databricks.yml` deve ser literal — não usar `${var.*}` neste campo
- `mode: development` no target controla o flag DLT — não usar `development: bool` no pipeline YAML

## Deploy
```bash
# Alias PowerShell (executar uma vez por sessão)
Set-Alias databricks "$env:USERPROFILE\AppData\Local\databricks-cli\databricks.exe"

# Validar bundle
databricks bundle validate

# Deploy no ambiente dev
databricks bundle deploy --target dev

# Executar pipeline
databricks bundle run medallion_pipeline --target dev

# Deploy produção
databricks bundle deploy --target prod
```

## Configuração inicial (já executada em 2026-04-26)
1. CLI Go binary v0.298.0 instalada em `%USERPROFILE%\AppData\Local\databricks-cli\`
2. Token PAT gerado (comment: `vscode-local`, escopos: clusters/jobs/pipelines/workspace/files)
3. `databricks configure` executado — `Validation OK!` confirmado
4. Repositório publicado em `https://github.com/rlcunha/vscode_databricks_template`

## Status dos épicos

### ✅ ÉPICO 1 — Ambiente e estrutura local
- [x] Projeto criado com estrutura Medallion completa
- [x] VSCode configurado (Pylance basic, Ruff, pytest, Databricks extension)
- [x] Ambiente virtual Python criado
- [x] Databricks CLI nova (Go binary) instalada e no PATH
- [x] Token PAT gerado e CLI autenticada (`Validation OK!`)
- [x] Repositório no GitHub (`main` branch)

### ⏳ ÉPICO 2 — Fonte de dados real
- [ ] **Definir fonte de dados** (ADLS / SQL Server / PostgreSQL / API / Delta existente)
- [ ] Adaptar `src/pipelines/bronze/ingest_raw.py` para a fonte real
- [ ] Criar schemas no Unity Catalog (`dev.bronze`, `dev.silver`, `dev.gold`)
- [ ] Executar primeiro `bundle deploy --target dev`
- [ ] Validar pipeline rodando no workspace

### ⏳ ÉPICO 3 — Qualidade e testes
- [ ] Executar `pytest tests/unit/` localmente
- [ ] Definir regras de negócio para `@dlt.expect_or_drop` na Silver
- [ ] Adicionar testes unitários para as transformações Silver e Gold

### ⏳ ÉPICO 4 — Produção
- [ ] Criar schemas em `main` catalog
- [ ] Configurar agendamento no `workflow_medallion.yml`
- [ ] Deploy e validação em staging
- [ ] Deploy em prod

## Próximas ações imediatas
1. **Definir fonte de dados** — perguntar ao usuário qual fonte usa antes de qualquer código
2. **Criar catalogs no Unity Catalog** — executar no SQL Editor:
   ```sql
   CREATE CATALOG IF NOT EXISTS dev;
   CREATE SCHEMA IF NOT EXISTS dev.bronze;
   CREATE SCHEMA IF NOT EXISTS dev.silver;
   CREATE SCHEMA IF NOT EXISTS dev.gold;
   ```
3. **Executar primeiro deploy** após definir a fonte:
   ```powershell
   databricks bundle deploy --target dev
   databricks bundle run medallion_pipeline --target dev
   ```
