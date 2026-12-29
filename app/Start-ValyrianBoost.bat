@echo off
title ValyrianBoost - Multi-Stream Download Accelerator
cd /d "%~dp0"
echo Starting ValyrianBoost on http://127.0.0.1:8787 ...
powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0server.ps1"
pause
