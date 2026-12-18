@echo off
setlocal DisableDelayedExpansion
cd /d "%~dp0" || goto failed
set "PYTHONUTF8=1"
set "PYTHONHOME="
set "PYTHONPATH="
set "PY=.venv\Scripts\python.exe"
set "READY=.venv\dial-0.2.1.ready"
set "CHECK=import sys, ssl, struct, venv, ensurepip; sys.exit(not ((3, 12) <= sys.version_info < (3, 15) and struct.calcsize('P') == 8))"
if exist "%PY%" (
  "%PY%" -I -B -c "import pip; %CHECK%" >nul 2>&1 && goto dependencies
)

set "DIAL_PY_VERSION=3.14.11"
set "DIAL_RUNTIME=.runtime\python-%DIAL_PY_VERSION%"
set "BASE=%DIAL_RUNTIME%\tools\python.exe"
if exist "%BASE%" goto create
for %%P in (python.exe) do set "BASE=%%~$PATH:P"
if not defined BASE goto download
if /i "%BASE%"=="%LOCALAPPDATA%\Microsoft\WindowsApps\python.exe" goto download
"%BASE%" -I -B -c "%CHECK%" >nul 2>&1 && goto create

:download
echo Downloading private Python %DIAL_PY_VERSION% for Windows x64 from NuGet...
powershell.exe -NoLogo -NoProfile -NonInteractive -Command ^
  "$ErrorActionPreference='Stop'; $ProgressPreference='SilentlyContinue';" ^
  "[Net.ServicePointManager]::SecurityProtocol=[Net.SecurityProtocolType]::Tls12;" ^
  "$v=$env:DIAL_PY_VERSION; $stage='.runtime\'+[guid]::NewGuid().ToString('N');" ^
  "[IO.Directory]::CreateDirectory('.runtime') | Out-Null; $zip=$stage+'.zip';" ^
  "try { $url='https://api.nuget.org/v3-flatcontainer/python/'+$v+'/python.'+$v+'.nupkg';" ^
  "for ($i=1; $i -le 3; $i++) { try { Invoke-WebRequest -UseBasicParsing -TimeoutSec 180 -Uri $url -OutFile $zip; break }" ^
  "catch { if ($i -eq 3) { throw }; Write-Host 'Retrying Python download...'; Start-Sleep -Seconds 2 } };" ^
  "$digest=[Security.Cryptography.SHA256]::Create().ComputeHash([IO.File]::ReadAllBytes($zip));" ^
  "if ([BitConverter]::ToString($digest).Replace('-','') -ne '8A4FA1EA5416120D30B6488AC4757CD0CCCA3F132E3B7DA22D696CCAD30090AE') { throw 'Python package SHA-256 mismatch' };" ^
  "Add-Type -AssemblyName System.IO.Compression.FileSystem; [IO.Compression.ZipFile]::ExtractToDirectory($zip,$stage);" ^
  "[IO.Directory]::Move($stage,$env:DIAL_RUNTIME) } finally { [IO.File]::Delete($zip) }"
if errorlevel 1 goto failed
set "BASE=%DIAL_RUNTIME%\tools\python.exe"

:create
echo Creating the Model Dial environment...
"%BASE%" -I -B -m venv .venv || goto failed
goto install

:dependencies
if not exist "%READY%" goto install
fc.exe /b requirements.txt "%READY%" >nul 2>&1 && goto run

:install
echo Installing and checking Model Dial dependencies from PyPI...
"%PY%" -I -m pip --isolated install --disable-pip-version-check --only-binary=:all: --index-url https://pypi.org/simple -r requirements.txt || goto failed
"%PY%" -I -m pip check || goto failed
"%PY%" -B -c "import main" || goto failed
copy /y requirements.txt "%READY%" >nul || goto failed

:run
"%PY%" -B main.py %*
if errorlevel 1 goto failed
exit /b 0

:failed
echo Model Dial stopped. Check the error above. For setup, use a writable local folder and check access to NuGet and PyPI, then retry.
if not defined DIAL_NO_PAUSE pause
exit /b 1
