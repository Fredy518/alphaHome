@echo off
setlocal
set "START_YEAR=%~1"
set "END_YEAR=%~2"
set "WORKERS=%~3"
if not defined START_YEAR set "START_YEAR=2020"
if not defined END_YEAR set "END_YEAR=2024"
if not defined WORKERS set "WORKERS=16"
set "PYTHON=python"
if exist "%~dp0..\..\..\..\.venv\Scripts\python.exe" set "PYTHON=%~dp0..\..\..\..\.venv\Scripts\python.exe"
"%PYTHON%" "%~dp0start_parallel_g_factor_calculation_quarterly.py" --start_year "%START_YEAR%" --end_year "%END_YEAR%" --workers "%WORKERS%"
exit /b %errorlevel%
