# VSCode vs. Databricks UI — Como o mercado trabalha com Databricks

> **Resumo executivo:** O mercado maduro usa os dois em fases diferentes.
> VSCode para escrever e versionar código. Databricks UI para explorar dados.
> DAB + CI/CD para promover para produção com segurança.

---

## O fluxo que equipes maduras adotam

```
DESENVOLVER          VALIDAR              PRODUÇÃO
──────────           ──────────           ──────────
VSCode local    →    Databricks UI   →    DAB + CI/CD
(escrever código)    (testar no cluster)  (deploy automatizado)
```

Nenhuma das duas abordagens substitui a outra — elas se complementam em etapas distintas do ciclo de desenvolvimento.

---

## Quando usar cada ambiente

| Situação | Onde fazer | Por quê |
|---|---|---|
| Escrever transformações e lógica de negócio | **VSCode** | IntelliSense, Git, refatoração, testes locais |
| Rodar testes unitários | **VSCode** (local, sem cluster) | Gratuito, rápido, sem consumir DBUs |
| Explorar dados novos, prototipar | **Databricks UI** (notebook interativo) | Feedback imediato, visualização inline |
| Debugar pipeline que falhou | **Databricks UI** | Logs detalhados, inspeção de DataFrames |
| Deploy de dev / staging / prod | **DAB via CLI** | Reproduzível, versionado, auditável |
| Consultas SQL analíticas e dashboards | **Databricks SQL Editor** | Interface otimizada para analistas |
| Revisão de código antes do merge | **GitHub / Pull Request** | Rastreabilidade e aprovação por pares |

---

## O que cada perfil de empresa usa hoje

### Empresas pequenas e médias (maioria no Brasil)

Trabalham quase inteiramente nos **notebooks interativos do Databricks UI**.

**Vantagens:**
- Sem setup — qualquer pessoa acessa pelo browser
- Fácil de compartilhar resultados na hora
- Feedback imediato dos dados

**Problemas:**
- Difícil de versionar corretamente no Git
- Sem testes automatizados
- Promoção para produção é manual e arriscada
- Código espalhado em notebooks sem estrutura ("notebook spaghetti")
- Ambientes dev e prod podem divergir sem que ninguém perceba

---

### Empresas maduras e times de engenharia estruturados

Usam **VSCode + Databricks Asset Bundles** para todo o código de produção.
Notebooks apenas para exploração e análise ad-hoc.
CI/CD via GitHub Actions — cada Pull Request executa `bundle validate` automaticamente.

**Vantagens:**
- Código versionado com histórico completo
- Testes unitários rodam localmente sem custo de cluster
- Dev, staging e prod são ambientes idênticos e rastreáveis
- Revisão de código obrigatória antes de qualquer deploy
- Rollback instantâneo via `git revert`

---

### O que o Databricks recomenda oficialmente

> *"Notebooks para exploração e análise ad-hoc.*
> *Asset Bundles com IDE para pipelines de produção."*
>
> — Databricks Engineering Best Practices

---

## Comparativo técnico detalhado

| Critério | Databricks UI (notebooks) | VSCode + DAB |
|---|---|---|
| **Curva de aprendizado** | Baixa — browser, sem setup | Média — requer CLI, Git, venv |
| **Versionamento** | Limitado (Git integrado básico) | Completo — Git nativo, PRs, branches |
| **Testes automatizados** | Não suporta nativamente | pytest local, sem cluster |
| **Ambientes (dev/prod)** | Configuração manual e sujeita a erro | Declarativo via YAML — idêntico garantido |
| **CI/CD** | Complexo de integrar | Nativo com GitHub Actions + `bundle validate` |
| **Exploração de dados** | Excelente — visualização inline | Limitado localmente |
| **Debug de falhas** | Excelente — logs e DAG visuais | Requer ir ao UI do Databricks |
| **Colaboração em equipe** | Difícil — conflitos de edição | Pull Requests com revisão de código |
| **Custo de desenvolvimento** | Alto — precisa de cluster rodando | Baixo — testes rodam no laptop |
| **Rastreabilidade de mudanças** | Baixa | Alta — cada deploy é um commit |
| **Padronização de código** | Manual | Automática — Ruff, Black, lint no CI |

---

## Por que o setup VSCode + DAB deste projeto é o padrão avançado

Este projeto já implementa o fluxo que equipes de engenharia de dados de alto nível usam:

```
Desenvolvedor escreve código no VSCode
        │
        ▼
pytest roda localmente (sem cluster, sem custo)
        │
        ▼
git push → Pull Request no GitHub
        │
        ▼
GitHub Actions: databricks bundle validate (automático)
        │
        ▼
Code review aprovado → merge na main
        │
        ▼
databricks bundle deploy --target staging
        │
        ▼
Validação em staging → deploy em prod
```

A maioria das empresas brasileiras ainda trabalha com notebooks sem este nível de estrutura. Adotar este fluxo desde o início coloca o projeto à frente do mercado nacional.

---

## O próximo passo natural: CI/CD com GitHub Actions

O único componente que falta para completar o ciclo profissional é um workflow de GitHub Actions que valide automaticamente cada Pull Request:

```yaml
# .github/workflows/validate.yml
name: Validate Bundle

on:
  pull_request:
    branches: [main]

jobs:
  validate:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4

      - name: Install Databricks CLI
        run: curl -fsSL https://raw.githubusercontent.com/databricks/setup-cli/main/install.sh | sh

      - name: Validate bundle
        env:
          DATABRICKS_HOST: ${{ secrets.DATABRICKS_HOST }}
          DATABRICKS_TOKEN: ${{ secrets.DATABRICKS_TOKEN }}
        run: databricks bundle validate
```

Com isso, nenhum código inválido chega à branch `main` — a CLI valida o YAML e a estrutura do bundle antes do merge.

---

## Recomendação por perfil de usuário

| Perfil | Recomendação |
|---|---|
| **Analista de dados / BI** | Databricks UI — notebooks e SQL Editor |
| **Engenheiro de dados júnior** | Começar no UI, migrar para VSCode + DAB |
| **Engenheiro de dados sênior** | VSCode + DAB + GitHub Actions (este projeto) |
| **Arquiteto de soluções** | VSCode + DAB + CI/CD + Unity Catalog policies |
| **Cientista de dados** | Notebooks para experimentação, VSCode para código de produção |

---

*Documento gerado em 2026-04-26 — Projeto `databricks-pipelines`*
