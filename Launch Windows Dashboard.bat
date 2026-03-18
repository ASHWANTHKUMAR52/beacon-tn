@echo off
title Hazard Monitor Engine
echo Initializing Tamil Nadu Hazard Monitor Desktop Application...
cd /d "%~dp0"

:: Check if pywebview is installed
python -c "import webview" >nul 2>&1
if %ERRORLEVEL% neq 0 (
    echo Installing required Windows UI dependencies...
    python -m pip install pywebview >nul
)

:: Launch the native application
start /b python windows_app.py
exit
