@echo off
set PYTHONIOENCODING=utf-8
set PYTHONUTF8=1
cd /d "%~dp0"
python _run_berks2_stage3.py > _run_berks2_stage3.log 2> _run_berks2_stage3.err.log
