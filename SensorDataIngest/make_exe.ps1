$ErrorActionPreference = "Stop"

# Verify required external tools exist before starting the build
Get-Command uv -ErrorAction Stop | Out-Null
Get-Command ISCC.exe -ErrorAction Stop | Out-Null

New-Item -ItemType Directory -Force -Path logs | Out-Null

if (-not $env:CI) {
    Write-Output "Making sure pyinstaller is up to date:"
    Write-Output "  uv lock --upgrade-package pyinstaller"
    uv lock --upgrade-package pyinstaller
}

Write-Output "Using pyinstaller to build the distribution:"
Write-Output "  uv run pyinstaller --clean .\ingest.spec"
$ErrorActionPreference = "Continue"
uv run pyinstaller --clean .\ingest.spec 2>&1 | Tee-Object -FilePath logs\pyinstaller.log
$ErrorActionPreference = "Stop"
if ($LASTEXITCODE -ne 0) { throw "PyInstaller failed with exit code $LASTEXITCODE" }

Write-Output "Creating setup package ..."
Write-Output "  ISCC.exe ..\ingest_installer.iss"
$ErrorActionPreference = "Continue"
& ISCC.exe ..\ingest_installer.iss 2>&1 | Tee-Object -FilePath logs\inno.log
$ErrorActionPreference = "Stop"
if ($LASTEXITCODE -ne 0) { throw "Inno Setup (ISCC.exe) failed with exit code $LASTEXITCODE" }
