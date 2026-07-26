@echo off
python -m venv .venv
call .venv\Scripts\activate
python -m pip install --upgrade pip
python -m pip install -r requirements.txt
python -m pip install -e . --no-build-isolation
if not exist .env copy .env.example .env
echo.
echo Entorno configurado.
echo Siguiente comando: python run_pipeline.py
