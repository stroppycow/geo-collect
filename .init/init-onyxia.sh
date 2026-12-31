#!/bin/bash

curl -LsSf https://mistral.ai/vibe/install.sh | bash
echo 'export PATH="/home/onyxia/.local/bin:$PATH"' >> ~/.bashrc
echo 'export MISTRAL_API_KEY=$OPENAI_API_KEY' >> ~/.bashrc

curl --proto '=https' --tlsv1.2 -fsSL \
  https://github.com/lexmount/moli/releases/latest/download/moli-installer.sh | sh

curl -fsSL https://claude.ai/install.sh | bash

cd  $HOME/work/geo-collect/
python -m venv .venv
source .venv/bin/activate
python -m pip install --upgrade pip
python -m pip install poetry
poetry install

# Pré-installer les extensions DuckDB chargées par utils/duckdb.py
# (icu, json, spatial). `poetry run python` garantit d'utiliser la version
# de DuckDB installée par Poetry ; DuckDB stocke alors les binaires dans
# ~/.duckdb/extensions/v<version>/<plateforme>/, compatibles avec cette version.
poetry run python - <<'PY' || exit 1
import duckdb

print(f"Installation des extensions DuckDB pour la version {duckdb.__version__}")
con = duckdb.connect()
for extension in ("icu", "json", "spatial"):
    con.install_extension(extension)
    con.load_extension(extension)
con.close()
PY

mkdir -p ./raw-data
aws s3 cp --recursive s3://shz42c/geo/cache/ ./raw-data/

code-server --install-extension ms-pyright.pyright

# Path to the VSCode settings.json file
SETTINGS_FILE="${HOME}/.local/share/code-server/User/settings.json"

# Check if the settings.json file exists, otherwise create a new one
if [ ! -f "$SETTINGS_FILE" ]; then
    echo "No existing settings.json found. Creating a new one."
    mkdir -p "$(dirname "$SETTINGS_FILE")"
    echo "{}" > "$SETTINGS_FILE"  # Initialize with an empty JSON object
fi

# Add or modify Python-related settings using jq
# We will keep the comments outside the jq block, as jq doesn't support comments inside JSON.
jq '. + {
    "workbench.colorTheme": "Default Dark Modern",  # Set the theme
    "editor.rulers": [120],  # Add specific vertical rulers
    "python.terminal.activateEnvironment": true,
    "files.trimTrailingWhitespace": true, # Automatically trim trailing whitespace
    "files.insertFinalNewline": true, # Ensure files end with a newline
    "flake8.args": [
        "--max-line-length=100" # Max line length for Python linting
    ],
    "[r]": {
        "editor.formatOnSave": true
    },
    "[python]": {
        "editor.defaultFormatter": "charliermarsh.ruff",
        "editor.formatOnSave": true,
        "editor.codeActionsOnSave": {
            "source.fixAll.ruff": "always",
            "source.organizeImports.ruff": "always"
        }
    }
}' "$SETTINGS_FILE" > "$SETTINGS_FILE.tmp" && mv "$SETTINGS_FILE.tmp" "$SETTINGS_FILE"


echo 'if [ -f "$PWD/.venv/bin/activate" ]; then source "$PWD/.venv/bin/activate"; fi' >> ~/.bashrc

