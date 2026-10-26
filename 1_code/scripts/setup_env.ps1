# Creates the project's Python environment INSIDE the project folder (nothing is installed on drive C:).
# Usage (PowerShell):  powershell -ExecutionPolicy Bypass -File scripts\setup_env.ps1 [-UpdateLock]
# Requires: an existing conda installation (Anaconda/Miniconda/Miniforge).
#   Default:      installs the exact versions pinned in requirements.lock (reproducible).
#   -UpdateLock:  resolves the latest versions allowed by pyproject.toml and rewrites requirements.lock.
param([switch]$UpdateLock)
$ErrorActionPreference = "Stop"
$Root = Split-Path -Parent $PSScriptRoot
# the env lives at the project root, next to 1_code/, 2_results/, 3_report/ and 4_slides/
$Prefix = Join-Path (Split-Path -Parent $Root) ".conda\wikipulse"
$Lock = Join-Path $Root "requirements.lock"
$Cache = Join-Path $Root ".cache"

# Keep every cache, temp and tool-state file inside the project folder.
$Vars = [ordered]@{
    CONDA_PKGS_DIRS           = Join-Path $Cache "conda-pkgs"
    PIP_CACHE_DIR             = Join-Path $Cache "pip"
    TMP                       = Join-Path $Cache "tmp"
    TEMP                      = Join-Path $Cache "tmp"
    PREFECT_HOME              = Join-Path $Cache "prefect"
    MPLCONFIGDIR              = Join-Path $Cache "mpl"
    MLFLOW_DISABLE_TELEMETRY  = "true"
    MLFLOW_DISABLE_AGENT_HINT = "1"
}
foreach ($k in $Vars.Keys) { Set-Item -Path "env:$k" -Value $Vars[$k] }
New-Item -ItemType Directory -Force -Path $env:CONDA_PKGS_DIRS, $env:PIP_CACHE_DIR, $env:TMP, $env:PREFECT_HOME, $env:MPLCONFIGDIR | Out-Null

if (-not (Test-Path (Join-Path $Prefix "python.exe"))) {
    Write-Host "==> Creating conda env at $Prefix (Python 3.12, conda-forge)"
    conda create -y -p $Prefix -c conda-forge --override-channels python=3.12 pip
    if ($LASTEXITCODE -ne 0) { throw "conda create failed" }
}

# Applied on every `conda activate`, so later runs also keep their state out of drive C:.
$Persist = @("PIP_CACHE_DIR", "PREFECT_HOME", "MPLCONFIGDIR", "MLFLOW_DISABLE_TELEMETRY", "MLFLOW_DISABLE_AGENT_HINT")
conda env config vars set -p $Prefix @($Persist | ForEach-Object { "$_=$($Vars[$_])" }) | Out-Null

$Py = Join-Path $Prefix "python.exe"
& $Py -m pip install --upgrade pip
if ($UpdateLock -or -not (Test-Path $Lock)) {
    Write-Host "==> Installing wikipulse + dev dependencies (latest allowed by pyproject.toml)"
    & $Py -m pip install -e "$Root[dev]"
    if ($LASTEXITCODE -ne 0) { throw "pip install failed" }
    Write-Host "==> Writing requirements.lock"
    # `pip list --format=freeze` (not `pip freeze`): conda-installed packages would otherwise be
    # written as `name @ file:///<conda build dir>`, which no other machine can install.
    & $Py -m pip list --format=freeze --exclude-editable |
        Where-Object { $_ -notmatch "^(wikipulse|pip|setuptools|wheel)==" } |
        Out-File -Encoding utf8 $Lock
} else {
    Write-Host "==> Installing wikipulse + dev dependencies pinned by requirements.lock"
    & $Py -m pip install -c $Lock -e "$Root[dev]"
    if ($LASTEXITCODE -ne 0) { throw "pip install failed" }
}
& $Py --version
Write-Host "Done. Activate with:  conda activate $Prefix"
