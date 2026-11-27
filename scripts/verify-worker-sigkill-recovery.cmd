@echo off
setlocal
powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0verify-worker-sigkill-recovery.ps1" %*
exit /b %ERRORLEVEL%
