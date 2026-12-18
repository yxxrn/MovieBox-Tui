@echo off
cd /d "%~dp0"
if not exist "target\release\moviebox-tui.exe" (
    echo Building first time, please wait...
    cargo build --release
)
"target\release\moviebox-tui.exe" %*
