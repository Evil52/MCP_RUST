# Run from a checkout on Windows x64 after building the release server.
param(
    [string] $ServerExe = "$PSScriptRoot\..\target\x86_64-pc-windows-msvc\release\mcp-ozon.exe"
)
$ErrorActionPreference = 'Stop'
if (-not $IsWindows) { throw 'Use PowerShell 7 on Windows x64.' }
$PSNativeCommandUseErrorActionPreference = $true
$server = (Resolve-Path -LiteralPath $ServerExe).Path
Push-Location $PSScriptRoot
try {
    dotnet restore Tests --locked-mode
    dotnet restore Setup --locked-mode
    dotnet publish Setup -c Release --no-restore "-p:ServerExe=$server" -o dist/publish
    $setup = (Resolve-Path -LiteralPath 'dist/publish/MarketplaceMCP-Setup.exe').Path
    $hash = (Get-FileHash -LiteralPath $server -Algorithm SHA256).Hash
    $check = Start-Process -FilePath $setup -ArgumentList '--check-package', $hash -PassThru -Wait
    if ($check.ExitCode -ne 0) { throw 'Embedded binary or wizard initialization failed.' }
    dotnet run --project Tests --no-restore -c Release -- $server $setup
    $name = 'mcp-ozon-setup-windows-x86_64.exe'
    Copy-Item -LiteralPath $setup -Destination "dist/$name" -Force
    $digest = (Get-FileHash -LiteralPath "dist/$name" -Algorithm SHA256).Hash.ToLowerInvariant()
    "$digest  $name" | Set-Content -Encoding ascii -Path dist/SHA256SUMS.txt
    Write-Output "SHA256 $digest  $name"
}
finally {
    Pop-Location
}
