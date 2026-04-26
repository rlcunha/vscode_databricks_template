# Databricks Pipelines — Projeto de Engenharia de Dados

> **Para quem é este documento?**
> Este README foi escrito para profissionais de TI, analistas e treinadores que ainda não têm experiência com Databricks. Cada conceito novo é explicado antes de ser usado. Leia do começo ao fim na primeira vez.

---

## Índice

1. [O que é este projeto?](#1-o-que-é-este-projeto)
2. [Conceitos fundamentais — leia antes de tudo](#2-conceitos-fundamentais--leia-antes-de-tudo)
3. [Stack de tecnologias](#3-stack-de-tecnologias)
4. [Pré-requisitos](#4-pré-requisitos)
5. [Como configurar o ambiente pela primeira vez](#5-como-configurar-o-ambiente-pela-primeira-vez)
6. [Estrutura completa de arquivos e diretórios](#6-estrutura-completa-de-arquivos-e-diretórios)
7. [Como os dados fluem pelo pipeline](#7-como-os-dados-fluem-pelo-pipeline)
8. [Como fazer deploy e executar](#8-como-fazer-deploy-e-executar)
9. [Como escrever testes](#9-como-escrever-testes)
10. [Ambientes (dev / staging / prod)](#10-ambientes-dev--staging--prod)
11. [Perguntas frequentes](#11-perguntas-frequentes)

---

## 1. O que é este projeto?

Este projeto é um **pipeline de dados** — um sistema automatizado que busca dados brutos de diversas fontes (arquivos, bancos de dados, APIs), os limpa, valida e transforma em informações prontas para análise e tomada de decisão.

### Analogia do mundo real

Pense em uma fábrica de suco:

| Etapa da fábrica | Etapa do pipeline |
|---|---|
| Frutas chegando cruas, com casca e tudo | Dados brutos vindos das fontes |
| Lavagem e seleção — tira o que está podre | Limpeza e validação de qualidade |
| Suco pronto, engarrafado, no supermercado | Dados prontos para relatórios e dashboards |

No mundo de dados, essa fábrica se chama **arquitetura Medallion** (medalhão), com três camadas: **Bronze**, **Silver** e **Gold**.

### O que este projeto entrega

- Ingestão automática de dados de múltiplas fontes
- Validação de qualidade com regras de negócio
- Tabelas limpas e organizadas no Unity Catalog (o "banco de dados" do Databricks)
- Deploy automatizado para múltiplos ambientes (dev, staging, produção)
- Testes unitários que rodam no seu computador, sem precisar de cluster

---

## 2. Conceitos fundamentais — leia antes de tudo

Se você já conhece Databricks, pode pular esta seção. Se não, leia com atenção — ela é a chave para entender todo o resto.

### O que é Databricks?

**Databricks** é uma plataforma em nuvem para processar grandes volumes de dados. Imagine um computador extremamente poderoso rodando na nuvem (Azure, AWS ou GCP) que consegue processar bilhões de registros em minutos. Você não precisa instalar nada pesado na sua máquina — o Databricks cuida de toda a infraestrutura.

### O que é Apache Spark?

É o motor de processamento que o Databricks usa por baixo. Enquanto o Excel quebra com 1 milhão de linhas, o Spark processa bilhões de linhas distribuindo o trabalho em vários computadores ao mesmo tempo. Neste projeto, usamos **PySpark** — que é a API do Spark para Python.

### O que é Delta Lake?

É o formato de armazenamento de dados que usamos. Diferente de arquivos CSV comuns:
- Permite **atualizar e deletar** registros (como um banco de dados)
- Mantém **histórico de versões** — você pode voltar no tempo e ver como a tabela estava ontem
- Garante **consistência** — se uma gravação falhar no meio, os dados não ficam corrompidos

### O que é Delta Live Tables (DLT)?

É uma funcionalidade do Databricks que permite declarar pipelines de dados como código Python. Em vez de escrever scripts complexos de ETL com lógica de reprocessamento, checkpoints e tratamento de erros, você declora **o que** quer que aconteça e o Databricks gerencia **como** executar.

```python
# Com DLT, você escreve ISSO:
@dlt.table
def minha_tabela_limpa():
    return dlt.read("tabela_bruta").filter("valor > 0")

# E o Databricks cuida de: checkpoints, reprocessamento, paralelismo, erros...
```

### O que é Unity Catalog?

É o sistema de governança de dados do Databricks — funciona como um "catálogo central" onde todas as tabelas ficam organizadas em três níveis:

```
Catalog  (como um banco de dados no SQL)
  └── Schema  (como um schema/namespace no SQL)
        └── Table  (a tabela em si)

Exemplo: main.silver.clientes
          ↑     ↑       ↑
       catalog schema  tabela
```

### O que é Databricks Asset Bundles (DAB)?

É a forma moderna de fazer **infraestrutura como código** no Databricks. Em vez de criar pipelines e jobs manualmente pelo navegador, você os define em arquivos YAML e faz deploy com um único comando. Isso garante que dev, staging e produção sejam idênticos e rastreáveis no Git.

### O que é AutoLoader (Cloud Files)?

É uma funcionalidade do Databricks para ingestão contínua de arquivos. Ele monitora uma pasta no storage (Azure Data Lake, S3, etc.) e processa automaticamente cada arquivo novo que chega, sem duplicar os que já foram processados.

### Arquitetura Medallion — as três camadas

```
┌─────────────────────────────────────────────────────────────────┐
│                                                                 │
│  FONTE          BRONZE           SILVER           GOLD          │
│  (origem)   (dados brutos)   (dados limpos)  (dados prontos)    │
│                                                                 │
│  Arquivo  ──►  raw_events  ──►  events_clean ──►  daily_report  │
│  Banco    ──►  raw_pedidos ──►  pedidos_clean ──►  vendas_mes    │
│  API      ──►  raw_api     ──►  api_clean    ──►  kpis           │
│                                                                 │
│  • Cópia      • Sem perda      • Validado       • Pronto para   │
│    fiel         de dados         de dados         consumo BI     │
│  • Sem        • Adição de      • Tipos           • Agregado      │
│    mudança      metadados        corretos        • Performático  │
│                                                                 │
└─────────────────────────────────────────────────────────────────┘
```

---

## 3. Stack de tecnologias

| Tecnologia | Versão | Papel no projeto |
|---|---|---|
| **Python** | 3.11+ | Linguagem principal de todos os pipelines |
| **PySpark** | 3.5 | Processamento distribuído de dados |
| **Delta Lake** | 3.2 | Formato de armazenamento das tabelas |
| **Databricks** | Workspace | Plataforma de execução na nuvem |
| **Delta Live Tables** | — | Framework declarativo de pipelines |
| **Databricks Workflows** | — | Orquestração e agendamento de jobs |
| **Unity Catalog** | — | Governança e catálogo centralizado de dados |
| **Databricks Asset Bundles** | CLI v0.200+ | Infraestrutura como código (IaC) |
| **VSCode** | — | IDE de desenvolvimento local |
| **Ruff** | 0.4+ | Linter e formatter de código Python |
| **pytest** | 8.0+ | Framework de testes unitários |

---

## 4. Pré-requisitos

### No seu computador (local)

- **Python 3.11 ou 3.12** — [python.org/downloads](https://python.org/downloads)
  > ⚠️ Evite Python 3.13 — PySpark 3.5 ainda não é compatível
- **VSCode** — [code.visualstudio.com](https://code.visualstudio.com)
- **Git** — [git-scm.com](https://git-scm.com)
- **Databricks CLI v0.200+** — instalado pelo script de setup (Seção 5)

### Acesso ao Databricks

- URL do workspace (ex: `https://dbc-c6405402-d17c.cloud.databricks.com`)
- Permissão para criar clusters e pipelines
- Token de acesso pessoal (PAT) — gerado pelo setup

### Extensões VSCode obrigatórias

Ao abrir o projeto, o VSCode vai sugerir instalar as extensões listadas em `.vscode/extensions.json`. **Aceite todas.**

As principais são:
- `databricks.databricks` — integração completa com o workspace
- `ms-python.python` + `ms-python.vscode-pylance` — suporte Python
- `charliermarsh.ruff` — linting e formatação automática

---

## 5. Como configurar o ambiente pela primeira vez

Execute os passos abaixo **uma única vez** na sua máquina. Após isso, o ambiente estará pronto para uso.

### Passo 1 — Clonar o repositório

```bash
git clone <url-do-repositorio>
cd databricks-pipelines
```

### Passo 2 — Criar e ativar o ambiente virtual Python

```powershell
# Windows PowerShell
python -m venv .venv
.venv\Scripts\Activate.ps1
```

> **O que é um ambiente virtual?**
> É uma instalação Python isolada para este projeto. Assim, as bibliotecas instaladas aqui não interferem em outros projetos do seu computador.

### Passo 3 — Instalar as dependências Python

```powershell
pip install --upgrade pip
pip install -r requirements.txt
```

### Passo 4 — Instalar a Databricks CLI (nova versão)

> ⚠️ O `pip install databricks-cli` instala a versão **legada** que **não suporta** Asset Bundles. Instale a nova CLI com os comandos abaixo.

```powershell
# Baixar e instalar automaticamente (PowerShell)
$release = Invoke-RestMethod "https://api.github.com/repos/databricks/cli/releases/latest"
$asset   = $release.assets | Where-Object { $_.name -like "*windows_amd64*.zip" }
$dest    = "$env:USERPROFILE\AppData\Local\databricks-cli"
New-Item -ItemType Directory -Force -Path $dest | Out-Null
Invoke-WebRequest $asset.browser_download_url -OutFile "$dest\cli.zip" -UseBasicParsing
Expand-Archive "$dest\cli.zip" -DestinationPath $dest -Force

# Adicionar ao PATH permanentemente
$path = [Environment]::GetEnvironmentVariable("PATH","User")
[Environment]::SetEnvironmentVariable("PATH","$path;$dest","User")

# Verificar instalação
& "$dest\databricks.exe" version
# Deve mostrar: Databricks CLI v0.2xx.x
```

### Passo 5 — Gerar Token de Acesso no Databricks

1. Abra o workspace Databricks no browser
2. Clique no seu **avatar** (canto superior direito) → **Settings**
3. **Developer** → **Access tokens** → **Generate new token**
4. Preencha:
   - Comment: `vscode-local`
   - Lifetime: `90` dias
   - Aba: **Other APIs**
   - Escopos: marque `clusters`, `jobs`, `pipelines`, `workspace`, `files`
5. Clique **Generate** e **copie o token imediatamente** — ele não será exibido novamente

### Passo 6 — Conectar a CLI ao workspace

```powershell
& "$env:USERPROFILE\AppData\Local\databricks-cli\databricks.exe" configure
# Host: https://dbc-c6405402-d17c.cloud.databricks.com
# Token: dapi... (cole o token copiado)
```

### Passo 7 — Criar os ambientes no Unity Catalog

Execute no SQL Editor do Databricks (ou em um notebook):

```sql
-- Ambiente de desenvolvimento
CREATE CATALOG IF NOT EXISTS dev;
CREATE SCHEMA IF NOT EXISTS dev.bronze;
CREATE SCHEMA IF NOT EXISTS dev.silver;
CREATE SCHEMA IF NOT EXISTS dev.gold;

-- Produção (apenas se tiver permissão)
CREATE SCHEMA IF NOT EXISTS main.bronze;
CREATE SCHEMA IF NOT EXISTS main.silver;
CREATE SCHEMA IF NOT EXISTS main.gold;
```

### Passo 8 — Validar a configuração

```powershell
& "$env:USERPROFILE\AppData\Local\databricks-cli\databricks.exe" bundle validate
# Resultado esperado: Validation OK!
```

---

## 6. Estrutura completa de arquivos e diretórios

Abaixo está **cada arquivo e pasta** do projeto explicado em detalhes.

```
databricks-pipelines/
│
├── 📄 databricks.yml              ← Arquivo principal do bundle
├── 📄 requirements.txt            ← Lista de bibliotecas Python
├── 📄 pyproject.toml              ← Configurações de ferramentas
├── 📄 .env.example                ← Template de variáveis de ambiente
├── 📄 .gitignore                  ← O que o Git deve ignorar
├── 📄 CLAUDE.md                   ← Instruções para o assistente de IA
├── 📄 README.md                   ← Este arquivo
│
├── 📁 .vscode/                    ← Configurações do VSCode
├── 📁 src/                        ← Código-fonte dos pipelines
├── 📁 resources/                  ← Definições de infraestrutura (YAML)
├── 📁 tests/                      ← Testes automatizados
├── 📁 docs/                       ← Documentação adicional
└── 📁 scripts/                    ← Scripts utilitários
```

---

### `databricks.yml` — O coração do projeto

Este é o arquivo mais importante. Ele define **o que** vai ser implantado no Databricks e **como** se comporta em cada ambiente.

```yaml
bundle:
  name: databricks-pipelines        # Nome do projeto no Databricks

workspace:
  host: https://dbc-...             # URL do seu workspace Databricks
                                    # ⚠️ Não usar variáveis aqui — deve ser literal

variables:                          # Variáveis que mudam por ambiente
  catalog:
    default: "main"                 # Sobrescrito para "dev" no target dev

targets:                            # Ambientes de deploy
  dev:
    mode: development               # Modo desenvolvimento — mais barato, sem agendar
    default: true                   # Usado quando você não especifica --target
    variables:
      catalog: "dev"                # Usa o catalog "dev" — não afeta produção

  prod:
    mode: production                # Modo produção — completo, com agendamento
    variables:
      catalog: "main"
```

> **Por que isso é importante?**
> O mesmo código Python vai para dev e prod. A diferença entre ambientes é controlada apenas por este arquivo — não por `if/else` no código.

---

### `requirements.txt` — Bibliotecas Python

Lista todas as dependências do projeto. Quando você roda `pip install -r requirements.txt`, o Python baixa e instala tudo automaticamente.

```
databricks-sdk    ← SDK oficial para interagir com a API do Databricks via Python
pyspark           ← Motor de processamento distribuído (Spark para Python)
delta-spark       ← Suporte ao formato Delta Lake localmente
pytest            ← Framework de testes
chispa            ← Biblioteca para comparar DataFrames Spark em testes
ruff              ← Linter e formatter de código
```

---

### `pyproject.toml` — Configurações de ferramentas

Define o comportamento do formatter (Ruff), linter e do pytest. Você raramente precisa editar este arquivo.

```toml
[tool.ruff]
line-length = 100          # Máximo de 100 caracteres por linha

[tool.pytest.ini_options]
testpaths = ["tests"]      # Onde o pytest procura os testes
```

---

### `.env.example` — Template de variáveis sensíveis

Modelo do arquivo `.env` que você precisa criar localmente. **Nunca commite o `.env` real** — ele contém tokens e senhas.

```bash
DATABRICKS_HOST=https://dbc-XXXX.cloud.databricks.com
DATABRICKS_TOKEN=dapi...seu_token_aqui   # ← substituir pelo token real
DATABRICKS_CATALOG=main
```

> **Como usar:** Copie `.env.example` para `.env` e preencha com seus dados reais.
> O arquivo `.gitignore` garante que `.env` nunca seja enviado ao Git.

---

### `.gitignore` — Proteção do repositório

Lista o que o Git deve ignorar. As entradas mais importantes:

```
.env              ← CRÍTICO: nunca versionar tokens e senhas
.venv/            ← Ambiente virtual (cada dev tem o seu)
__pycache__/      ← Arquivos compilados Python (gerados automaticamente)
.databricks/      ← Cache local da CLI (gerado automaticamente)
```

---

### 📁 `.vscode/` — Configurações do VSCode

#### `.vscode/extensions.json`
Lista as extensões recomendadas. Quando outro desenvolvedor abrir o projeto, o VSCode pergunta se ele quer instalar todas. Responda sim.

#### `.vscode/settings.json`
Configurações automáticas do projeto no VSCode:

```json
{
  "python.defaultInterpreterPath": ".venv/Scripts/python.exe",
  // ↑ Aponta para o ambiente virtual do projeto

  "python.analysis.typeCheckingMode": "basic",
  // ↑ Pylance em modo básico — evita falsos positivos do PySpark

  "python.analysis.extraPaths": ["src"],
  // ↑ Permite imports como "from src.utils..." sem erros

  "editor.formatOnSave": true,
  // ↑ Formata o código automaticamente ao salvar

  "python.testing.pytestEnabled": true
  // ↑ Habilita a aba de testes no VSCode
}
```

---

### 📁 `src/` — Código-fonte dos pipelines

Contém todo o código Python que roda no Databricks.

---

#### 📁 `src/pipelines/` — Pipelines Delta Live Tables

Pipelines DLT são definidos como funções Python decoradas com `@dlt.table`. O Databricks cuida da execução, orquestração e checkpoints.

---

#### 📁 `src/pipelines/bronze/` — Camada de Ingestão

**Responsabilidade:** Copiar os dados da fonte original para dentro do Databricks, sem alterar nada. É o "backup fiel" dos dados brutos.

##### `src/pipelines/bronze/ingest_raw.py`

```python
@dlt.table(
    name=f"{catalog}.{bronze_schema}.raw_events",
    # ↑ Nome completo da tabela destino: catalog.schema.tabela
    comment="Ingestão bruta de eventos — sem transformações",
    table_properties={"quality": "bronze"},
    # ↑ Metadado que classifica esta tabela como Bronze
)
def raw_events():
    return (
        spark.readStream                          # Leitura contínua (streaming)
        .format("cloudFiles")                    # AutoLoader — monitora pasta no storage
        .option("cloudFiles.format", "json")     # Formato dos arquivos de entrada
        .option("cloudFiles.inferColumnTypes", "true")  # Detecta tipos automaticamente
        .load("/mnt/landing/events/")            # ← Substitua pelo seu caminho real
        .withColumn("_ingest_ts", F.current_timestamp())  # Marca quando foi ingerido
        .withColumn("_source_file", F.input_file_name())  # Marca qual arquivo originou
    )
```

**Regras da Bronze:**
- Nunca filtre, transforme ou descarte dados
- Sempre adicione `_ingest_ts` (timestamp de ingestão) e `_source_file` (arquivo de origem)
- Em caso de dúvida, guarde o dado bruto e deixe a Silver decidir

---

#### 📁 `src/pipelines/silver/` — Camada de Transformação e Qualidade

**Responsabilidade:** Limpar, tipar corretamente e validar os dados. Aplicar as regras de negócio que determinam o que é um dado válido.

##### `src/pipelines/silver/transform_cleaned.py`

```python
@dlt.table(
    name=f"{catalog}.{silver_schema}.events_cleaned",
    comment="Eventos limpos com validações de qualidade",
)
@dlt.expect_or_drop("event_id não nulo", "event_id IS NOT NULL")
# ↑ Se event_id for nulo → linha é DESCARTADA (dropped)
@dlt.expect_or_drop("timestamp válido", "event_timestamp IS NOT NULL")
@dlt.expect("valor positivo", "value >= 0")
# ↑ Se valor for negativo → linha é MANTIDA mas registrada como violação (métrica)
def events_cleaned():
    return (
        dlt.read_stream(f"{catalog}.{bronze_schema}.raw_events")
        # ↑ Lê da Bronze (não do storage diretamente)
        .withColumn("event_timestamp", F.col("event_timestamp").cast(TimestampType()))
        # ↑ Converte string "2024-01-15 10:00:00" para tipo Timestamp real
        .withColumn("event_date", F.to_date("event_timestamp"))
        .withColumn("value", F.col("value").cast("double"))
        .drop("_source_file")                    # Remove metadados da Bronze
    )
```

**Os três tipos de validação DLT:**

| Decorator | O que faz | Quando usar |
|---|---|---|
| `@dlt.expect` | Registra violação como métrica, **mantém a linha** | Campo opcional, você quer monitorar mas não perder dados |
| `@dlt.expect_or_drop` | **Remove a linha** inválida | Campo obrigatório — dado sem ele é inútil |
| `@dlt.expect_or_fail` | **Para o pipeline inteiro** | Zero tolerância — dados financeiros, compliance |

---

#### 📁 `src/pipelines/gold/` — Camada Analítica

**Responsabilidade:** Agregar e sumarizar os dados limpos da Silver em formatos prontos para consumo — dashboards, relatórios, modelos de ML.

##### `src/pipelines/gold/aggregate_business.py`

```python
@dlt.table(
    name=f"{catalog}.{gold_schema}.daily_summary",
    comment="Resumo diário de eventos para consumo analítico",
)
def daily_summary():
    return (
        dlt.read(f"{catalog}.{silver_schema}.events_cleaned")
        # ↑ Usa dlt.read (batch), não dlt.read_stream
        #   Na Gold, você quer re-agregar TUDO, não apenas os novos
        .groupBy("event_date", "event_type")
        .agg(
            F.count("event_id").alias("total_events"),
            F.sum("value").alias("total_value"),
            F.avg("value").alias("avg_value"),
        )
        .withColumn("_updated_at", F.current_timestamp())
    )
```

> **Diferença crucial:** Na Silver usamos `dlt.read_stream()` para processar apenas dados novos. Na Gold usamos `dlt.read()` (batch) para re-calcular agregações completas — necessário quando uma linha da Silver é corrigida retrospectivamente.

---

#### 📁 `src/jobs/` — Jobs de Workflow (não-DLT)

Tarefas Python avulsas que rodam como parte de um Databricks Workflow mas **não são** Delta Live Tables. Exemplos: ingestão via JDBC, chamadas de API, processos de carga inicial.

> Arquivos nesta pasta são notebooks Python comuns (sem `@dlt.table`).

---

#### 📁 `src/notebooks/` — Notebooks exploratórios

Pasta para notebooks de análise exploratória, prototipação e investigação de dados. **Não use em produção** — use apenas para desenvolvimento e investigação.

---

#### 📁 `src/utils/` — Funções utilitárias compartilhadas

Código reutilizável por múltiplos pipelines e testes.

##### `src/utils/spark_session.py`

```python
def get_local_spark(app_name: str = "DatabricksLocal") -> SparkSession:
    """Cria SparkSession local com suporte a Delta Lake para testes."""
    return (
        SparkSession.builder.appName(app_name)
        .master("local[*]")                      # Usa todos os CPUs da máquina local
        .config("spark.sql.extensions", "...")   # Habilita Delta Lake localmente
        .getOrCreate()
    )
```

> **Por que existe esta função?**
> Nos clusters Databricks, a `SparkSession` já existe automaticamente como variável `spark`. Localmente, precisamos criá-la manualmente. Esta função cria uma SparkSession configurada corretamente para rodar testes no seu computador.
>
> ⚠️ **Regra:** Sempre use `get_local_spark()` nos testes. Nunca escreva `SparkSession.builder...` diretamente nos testes.

##### `src/utils/catalog.py`

```python
def get_full_table_name(catalog: str, schema: str, table: str) -> str:
    return f"{catalog}.{schema}.{table}"
    # Exemplo: get_full_table_name("main", "silver", "clientes")
    # Retorna: "main.silver.clientes"
```

Helper simples para construir nomes completos de tabelas no padrão Unity Catalog.

---

### 📁 `resources/` — Definições de Infraestrutura (YAML)

Aqui ficam os arquivos YAML que descrevem os recursos do Databricks — pipelines, jobs e clusters. São lidos pelo `databricks.yml` e implantados pelo comando `bundle deploy`.

> **Analogia:** Se `src/` é o código da aplicação, `resources/` é o `docker-compose.yml` ou o `kubernetes manifest` — descreve como e onde executar.

---

#### `resources/pipelines/dlt_medallion.yml` — Configuração do Pipeline DLT

Define o pipeline Delta Live Tables que executa os scripts Bronze → Silver → Gold.

```yaml
resources:
  pipelines:
    medallion_pipeline:                          # Nome do recurso no bundle
      name: "[dev] Medallion Pipeline"          # Nome que aparece no UI do Databricks
      catalog: ${var.catalog}                   # Usa variável do target (dev ou main)
      channel: "CURRENT"                        # Versão do DLT runtime

      clusters:
        - label: "default"
          autoscale:
            min_workers: 1                       # Mínimo de workers no cluster
            max_workers: 4                       # Escala até 4 conforme a carga
            mode: ENHANCED                       # Modo de autoscaling otimizado

      libraries:
        # Arquivos Python que compõem o pipeline (Bronze → Silver → Gold)
        - notebook:
            path: .../src/pipelines/bronze/ingest_raw.py
        - notebook:
            path: .../src/pipelines/silver/transform_cleaned.py
        - notebook:
            path: .../src/pipelines/gold/aggregate_business.py

      configuration:
        # Variáveis passadas para os scripts Python via spark.conf.get()
        catalog: ${var.catalog}
        bronze_schema: ${var.schema_bronze}
```

---

#### `resources/jobs/workflow_medallion.yml` — Configuração do Workflow

Define o Databricks Workflow (job agendado) com múltiplas tasks encadeadas.

```yaml
resources:
  jobs:
    medallion_workflow:
      schedule:
        quartz_cron_expression: "0 0 6 * * ?"   # Todo dia às 06:00
        timezone_id: "America/Sao_Paulo"

      tasks:
        - task_key: "ingest_bronze"              # 1ª task: ingestão
          ...

        - task_key: "transform_silver"           # 2ª task: só roda após Bronze terminar
          depends_on:
            - task_key: "ingest_bronze"          # ← dependência declarada explicitamente
          ...

        - task_key: "aggregate_gold"             # 3ª task: só roda após Silver terminar
          depends_on:
            - task_key: "transform_silver"
```

> **Workflows vs DLT:** Use DLT para pipelines de dados contínuos com streaming. Use Workflows para orquestrar sequências de tarefas com dependências, incluindo ingestões batch e processamentos não-DLT.

---

#### 📁 `resources/clusters/` — Configurações de Cluster (vazia)

Pasta reservada para definições de clusters reutilizáveis entre múltiplos jobs.

---

### 📁 `tests/` — Testes automatizados

#### 📁 `tests/unit/` — Testes unitários (rodam localmente, sem cluster)

Testes que validam a lógica de transformação usando PySpark local. Rápidos, baratos e independentes de conexão com o Databricks.

##### `tests/unit/test_transform_silver.py`

```python
@pytest.fixture(scope="session")
def spark():
    # Cria UMA SparkSession para toda a sessão de testes
    # "session" = não recria a cada teste (muito mais rápido)
    return get_local_spark("TestSilver")

def test_drop_null_event_id(spark):
    # 1. Cria dados de entrada simulados
    raw = spark.createDataFrame([
        Row(event_id="1", event_timestamp="2024-01-15", value=10.0),
        Row(event_id=None, event_timestamp="2024-01-15", value=20.0),  # ← linha inválida
    ])

    # 2. Aplica a transformação
    result = raw.filter(F.col("event_id").isNotNull())

    # 3. Verifica o resultado
    assert result.count() == 1     # Apenas 1 linha deve ter sobrado
```

#### 📁 `tests/integration/` — Testes de integração (rodam contra o workspace real)

Testes que validam o pipeline end-to-end no Databricks real. Mais lentos e custosos — execute apenas antes de fazer merge para main/prod.

---

### 📁 `docs/` — Documentação adicional

#### `docs/databricks-vscode-guideline.html`

Guia completo de setup, erros conhecidos e padrões de código. Abra no browser para visualizar com formatação.

---

### 📁 `scripts/` — Scripts utilitários

#### `scripts/setup_env.sh`

Script shell que automatiza os passos de configuração inicial do ambiente (criar venv, instalar dependências, copiar `.env`). Útil para onboarding de novos desenvolvedores.

---

## 7. Como os dados fluem pelo pipeline

```
FONTE DE DADOS
     │
     │  (arquivos JSON/CSV chegam no storage)
     ▼
┌─────────────────────────────────────┐
│  BRONZE — ingest_raw.py             │
│  • AutoLoader lê cada arquivo novo  │
│  • Adiciona _ingest_ts e _source    │
│  • Salva em dev.bronze.raw_events   │
└─────────────────────────────────────┘
     │
     │  (DLT processa automaticamente)
     ▼
┌─────────────────────────────────────┐
│  SILVER — transform_cleaned.py      │
│  • Converte tipos (string→timestamp)│
│  • Aplica @dlt.expect_or_drop       │
│  • Linhas inválidas são descartadas │
│  • Salva em dev.silver.events_clean │
└─────────────────────────────────────┘
     │
     │  (DLT processa automaticamente)
     ▼
┌─────────────────────────────────────┐
│  GOLD — aggregate_business.py       │
│  • Agrega por data e tipo           │
│  • Calcula KPIs (soma, média, count)│
│  • Salva em dev.gold.daily_summary  │
└─────────────────────────────────────┘
     │
     ▼
 Power BI / SQL Analytics / ML Models
```

---

## 8. Como fazer deploy e executar

### Alias útil (execute uma vez por sessão PowerShell)

```powershell
Set-Alias databricks "$env:USERPROFILE\AppData\Local\databricks-cli\databricks.exe"
```

### Fluxo completo de deploy

```powershell
# 1. Validar sem subir nada (sempre faça isso primeiro)
databricks bundle validate

# 2. Subir o código para o workspace dev
databricks bundle deploy --target dev

# 3. Executar o pipeline DLT manualmente
databricks bundle run medallion_pipeline --target dev

# 4. Executar o Workflow manualmente
databricks bundle run medallion_workflow --target dev

# 5. Ver os recursos implantados
databricks bundle summary --target dev

# 6. Destruir os recursos de dev (útil para limpeza)
databricks bundle destroy --target dev
```

### Entendendo o `bundle deploy`

Quando você executa `bundle deploy`:
1. A CLI lê o `databricks.yml` e todos os arquivos `resources/*.yml`
2. Faz upload dos arquivos Python de `src/` para o workspace
3. Cria ou atualiza o pipeline DLT e o Workflow no Databricks
4. **Não executa nada** — apenas implanta. Para executar, use `bundle run`

---

## 9. Como escrever testes

### Executar testes localmente

```powershell
# Todos os testes unitários
pytest tests/unit/ -v

# Com relatório de cobertura de código
pytest tests/unit/ --cov=src --cov-report=html
# Abre htmlcov/index.html no browser para ver o relatório
```

### Estrutura de um teste

```python
# 1. Sempre importe get_local_spark — nunca crie SparkSession diretamente
from src.utils.spark_session import get_local_spark

# 2. Crie a SparkSession uma vez por sessão de testes
@pytest.fixture(scope="session")
def spark():
    return get_local_spark("NomeDoTeste")

# 3. Cada função de teste começa com test_
def test_nome_descritivo(spark):
    # ARRANGE — preparar dados de entrada
    df_entrada = spark.createDataFrame([Row(campo="valor")])

    # ACT — aplicar a transformação que você quer testar
    df_resultado = df_entrada.withColumn(...)

    # ASSERT — verificar o resultado
    assert df_resultado.count() == 1
```

---

## 10. Ambientes (dev / staging / prod)

| Aspecto | dev | staging | prod |
|---|---|---|---|
| **Catalog** | `dev` | `staging` | `main` |
| **DLT mode** | development | production | production |
| **Agendamento** | Desabilitado | Habilitado | Habilitado |
| **Custo** | Menor | Normal | Normal |
| **Quando usar** | Desenvolvimento diário | Validação final | Usuários reais |
| **Como ativar** | `--target dev` | `--target staging` | `--target prod` |

### Regra de ouro

> Nunca faça deploy direto em `prod` sem passar por `dev` e `staging`.
> O código em `prod` deve ser **exatamente** o mesmo que foi validado em `staging`.

---

## 11. Perguntas frequentes

**P: Preciso de internet para desenvolver?**
R: Para escrever código e rodar testes unitários, não. Para fazer deploy e executar no cluster, sim.

**P: O que acontece se eu errar um deploy?**
R: O Databricks mantém o estado anterior. Se algo der errado, execute `bundle deploy` novamente com o código corrigido. O `bundle destroy` remove tudo do workspace (use com cuidado).

**P: Por que o módulo `dlt` aparece como erro amarelo no VSCode?**
R: O módulo `dlt` só existe dentro do Databricks — não é instalável localmente. O erro amarelo é esperado e não impede o deploy. Os pipelines rodam corretamente no cluster.

**P: Posso usar notebooks `.ipynb` em vez de arquivos `.py`?**
R: Sim, o Databricks suporta notebooks. Mas para pipelines em produção, arquivos `.py` são preferíveis — são mais fáceis de versionar, fazer diff e testar.

**P: Como adicionar uma nova fonte de dados?**
R: Crie um novo arquivo em `src/pipelines/bronze/`, defina a tabela com `@dlt.table`, e adicione o caminho do arquivo no `resources/pipelines/dlt_medallion.yml` dentro da lista `libraries`.

**P: Como adiciono uma regra de validação nova na Silver?**
R: Adicione um decorator `@dlt.expect_or_drop("descrição", "condição SQL")` na função correspondente em `src/pipelines/silver/`.

**P: Qual a diferença entre `bundle run` e executar manualmente pelo UI?**
R: Nenhuma diferença no resultado — os dados processados são os mesmos. O `bundle run` é mais conveniente para CI/CD e automação.

---

## Convenções do projeto

- Nomes de tabelas: sempre `{catalog}.{schema}.{table}` — nunca nomes curtos
- Variáveis de configuração: sempre via `spark.conf.get("chave", "valor_default")` nos pipelines DLT
- Secrets: sempre via `dbutils.secrets.get("scope", "key")` — nunca em texto no código
- Testes: um arquivo `test_<nome_do_pipeline>.py` para cada pipeline
- Branches: `feature/*` → `dev` → `main` (nunca commitar direto na main)

---

*Projeto mantido pela equipe de Engenharia de Dados. Dúvidas: abra uma issue no repositório.*
