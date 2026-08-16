@echo off
python -m venv .venv
call .venv\Scripts\activate
python -m pip install --upgrade pip
python -m pip install -e .[dev] --no-build-isolation
if not exist .env copy .env.example .env
echo.
echo Entorno configurado.
echo Siguiente comando: python run_pipeline.py
