@echo off
setlocal
cd /d "%~dp0..\.."
set "XUNTRADE_BACKEND=native"
".venv\Scripts\python.exe" -I -m xuntrade_omsems self-check --require-native
if errorlevel 1 goto failed
".venv\Scripts\python.exe" -I "%~dp0offline_demo.py"
if errorlevel 1 goto failed
if /I not "%~1"=="--no-pause" pause
exit /b 0
:failed
echo Offline check failed.
if /I not "%~1"=="--no-pause" pause
exit /b 1
