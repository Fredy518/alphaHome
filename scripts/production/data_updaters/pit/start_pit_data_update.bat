@echo off
setlocal
rem Usage: start_pit_data_update.bat [target] [mode] [parallel]
set "TARGET=%~1"
set "MODE=%~2"
if not defined TARGET set "TARGET=all"
if not defined MODE set "MODE=incremental"
set "PARALLEL="
if /i "%~3"=="true" set "PARALLEL=--parallel"
set "PYTHON=python"
if exist "%~dp0..\..\..\..\.venv\Scripts\python.exe" set "PYTHON=%~dp0..\..\..\..\.venv\Scripts\python.exe"
"%PYTHON%" "%~dp0pit_data_update_production.py" --target "%TARGET%" --mode "%MODE%" %PARALLEL%
exit /b %errorlevel%
