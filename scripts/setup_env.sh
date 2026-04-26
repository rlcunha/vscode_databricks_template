#!/usr/bin/env bash
# Configura o ambiente de desenvolvimento local

set -e

echo "==> Criando ambiente virtual Python..."
python -m venv .venv

echo "==> Ativando ambiente virtual..."
source .venv/Scripts/activate

echo "==> Instalando dependências..."
pip install --upgrade pip
pip install -r requirements.txt

echo "==> Instalando Databricks CLI..."
pip install databricks-cli

echo "==> Copiando .env de exemplo..."
if [ ! -f .env ]; then
  cp .env.example .env
  echo "     ATENÇÃO: edite o arquivo .env com suas credenciais"
fi

echo ""
echo "==> Ambiente pronto! Próximos passos:"
echo "  1. Edite .env com DATABRICKS_HOST e DATABRICKS_TOKEN"
echo "  2. Execute: databricks configure --token"
echo "  3. Execute: databricks bundle validate"
echo "  4. Execute: databricks bundle deploy --target dev"
