@echo off
set PYTHONIOENCODING=utf-8
set PYTHONUTF8=1
cd /d "%~dp0"
python _run_all_berks2.py > _run_all_berks2.log 2> _run_all_berks2.err.log
