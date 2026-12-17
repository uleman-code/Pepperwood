$ErrorActionPreference = "Stop"

# Ensure logs directory exists on fresh CI checkouts
New-Item -ItemType Directory -Force -Path logs | Out-Null

# Only upgrade pyinstaller locally; in CI use the exact version pinned in uv.lock
if (-not $env:CI) {
    Write-Output "Making sure pyinstaller is up to date:"
    Write-Output "  uv lock --upgrade-package pyinstaller"
    uv lock --upgrade-package pyinstaller
}

Write-Output "Using pyinstaller to build the distribution:"
Write-Output "  uv run pyinstaller --clean .\ingest.spec"
uv run pyinstaller --clean .\ingest.spec 2>&1 | Tee-Object -FilePath logs\pyinstaller.log
if ($LASTEXITCODE -ne 0) { throw "PyInstaller failed with exit code $LASTEXITCODE" }

Write-Output "Creating setup package ..."
Write-Output "  ISCC.exe ..\ingest_installer.iss"
& ISCC.exe ..\ingest_installer.iss 2>&1 | Tee-Object -FilePath logs\inno.log
if ($LASTEXITCODE -ne 0) { throw "Inno Setup (ISCC.exe) failed with exit code $LASTEXITCODE" }
