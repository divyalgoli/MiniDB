[CmdletBinding()]
param(
    [switch]$SkipBuild
)

$ErrorActionPreference = "Stop"
Set-StrictMode -Version Latest

function Resolve-Jdk27Home {
    $candidates = @()
    if ($env:JAVA_HOME) {
        $candidates += $env:JAVA_HOME
    }
    $javaCmd = Get-Command java -ErrorAction SilentlyContinue
    if ($javaCmd) {
        $candidates += (Split-Path (Split-Path $javaCmd.Source -Parent) -Parent)
    }
    $candidates += Get-ChildItem "C:\Program Files\Java" -Directory -Filter "jdk-27*" -ErrorAction SilentlyContinue | Select-Object -ExpandProperty FullName

    foreach ($homeDir in ($candidates | Where-Object { $_ -and (Test-Path $_) } | Select-Object -Unique)) {
        $javaExe = Join-Path $homeDir "bin\java.exe"
        $jlinkExe = Join-Path $homeDir "bin\jlink.exe"
        $jpackageExe = Join-Path $homeDir "bin\jpackage.exe"
        $jmodsDir = Join-Path $homeDir "jmods"
        if ((Test-Path $javaExe) -and (Test-Path $jlinkExe) -and (Test-Path $jpackageExe) -and (Test-Path $jmodsDir)) {
            $prevPref = $ErrorActionPreference
            try {
                $ErrorActionPreference = "Continue"
                $props = (& $javaExe -XshowSettings:properties -version 2>&1 | Out-String)
            } finally {
                $ErrorActionPreference = $prevPref
            }
            if ($props -match "java\.specification\.version\s*=\s*27(\s|$)") {
                return $homeDir
            }
        }
    }
    throw "JDK 27 with jlink.exe, jpackage.exe, and jmods/ could not be located."
}

function Resolve-MavenCommand {
    $mvn = Get-Command mvn.cmd -ErrorAction SilentlyContinue
    if (-not $mvn) {
        $mvn = Get-Command mvn -ErrorAction SilentlyContinue
    }
    if ($mvn) {
        return $mvn.Source
    }
    $fallback = "C:\Program Files\Apache\apache-maven-3.10.3\bin\mvn.cmd"
    if (Test-Path $fallback) {
        return $fallback
    }
    throw "Apache Maven (mvn) not found on PATH."
}

function Get-ManifestChecksum([string]$ManifestPath, [string]$ArchiveName) {
    $pattern = "^([0-9a-fA-F]{64})\s+\*?$([regex]::Escape($ArchiveName))$"
    foreach ($line in Get-Content -Path $ManifestPath) {
        $trimmed = $line.Trim()
        if (-not $trimmed -or $trimmed.StartsWith("#")) {
            continue
        }
        if ($trimmed -match $pattern) {
            return $Matches[1].ToLowerInvariant()
        }
    }
    throw "Checksum for '$ArchiveName' not found in '$ManifestPath'."
}

$scriptDir = Split-Path -Parent $MyInvocation.MyCommand.Path
$repoRoot = (Resolve-Path (Join-Path $scriptDir "..")).Path
Push-Location $repoRoot
try {
    if ([Environment]::Is64BitOperatingSystem -eq $false) {
        throw "Windows x64 is required for this packaging script."
    }

    $jdkHome = Resolve-Jdk27Home
    $jlink = Join-Path $jdkHome "bin\jlink.exe"
    $jpackage = Join-Path $jdkHome "bin\jpackage.exe"
    $mvnCmd = Resolve-MavenCommand

    [xml]$pom = Get-Content -Path (Join-Path $repoRoot "pom.xml") -Raw
    $artifactId = $pom.project.artifactId.Trim()
    $projectVersion = $pom.project.version.Trim()
    $javafxVersion = $pom.project.properties.'javafx.version'.Trim()
    $finalJarName = "$artifactId-$projectVersion.jar"
    $mainJarPath = Join-Path $repoRoot "target\$finalJarName"

    Write-Host "Using JDK 27: $jdkHome"
    Write-Host "Artifact: $finalJarName (JavaFX $javafxVersion)"

    if (-not $SkipBuild) {
        & $mvnCmd -B -DskipTests package
        if ($LASTEXITCODE -ne 0) {
            throw "Maven package build failed with exit code $LASTEXITCODE."
        }
    }
    if (-not (Test-Path $mainJarPath)) {
        throw "Expected Maven JAR not found: $mainJarPath"
    }

    $pkgRoot = Join-Path $repoRoot "target\packaging"
    $cacheDir = Join-Path $pkgRoot "cache"
    $jmodsExtractDir = Join-Path $pkgRoot "jmods-extract"
    $runtimeDir = Join-Path $pkgRoot "runtime"
    $inputDir = Join-Path $pkgRoot "input"
    $imageDestDir = Join-Path $pkgRoot "app-image"
    $distDir = Join-Path $pkgRoot "dist"

    foreach ($cleanDir in @($jmodsExtractDir, $runtimeDir, $inputDir, $imageDestDir)) {
        if (Test-Path $cleanDir) {
            Remove-Item -Recurse -Force $cleanDir
        }
    }
    New-Item -ItemType Directory -Force -Path $cacheDir, $jmodsExtractDir, $inputDir, $imageDestDir, $distDir | Out-Null

    $archiveName = "openjfx-$javafxVersion`_windows-x64_bin-jmods.zip"
    $manifestPath = Join-Path $repoRoot "packaging\javafx-jmods.sha256"
    $expectedSha = Get-ManifestChecksum -ManifestPath $manifestPath -ArchiveName $archiveName
    $archivePath = Join-Path $cacheDir $archiveName
    $downloadUrl = "https://download2.gluonhq.com/openjfx/$javafxVersion/$archiveName"

    if (Test-Path $archivePath) {
        $existingSha = (Get-FileHash -Path $archivePath -Algorithm SHA256).Hash.ToLowerInvariant()
        if ($existingSha -ne $expectedSha) {
            Write-Warning "Cached archive checksum mismatch; re-downloading $archiveName."
            Remove-Item -Force $archivePath
        }
    }

    if (-not (Test-Path $archivePath)) {
        Write-Host "Downloading $downloadUrl ..."
        Invoke-WebRequest -Uri $downloadUrl -OutFile $archivePath -UseBasicParsing
    }

    $actualSha = (Get-FileHash -Path $archivePath -Algorithm SHA256).Hash.ToLowerInvariant()
    if ($actualSha -ne $expectedSha) {
        throw "SHA-256 verification failed for $archiveName. Expected $expectedSha, got $actualSha."
    }
    Write-Host "Verified SHA-256 ($archiveName): $actualSha"

    Expand-Archive -Path $archivePath -DestinationPath $jmodsExtractDir -Force
    $javafxJmodsDir = (Get-ChildItem -Path $jmodsExtractDir -Recurse -Filter "javafx.controls.jmod" | Select-Object -First 1).DirectoryName
    if (-not $javafxJmodsDir) {
        throw "Failed to locate javafx.controls.jmod after extracting $archiveName."
    }

    $jdkJmodsDir = Join-Path $jdkHome "jmods"
    $jlinkModules = "java.base,java.desktop,javafx.controls"
    Write-Host "Running jlink with modules: $jlinkModules"
    & $jlink `
        --module-path "$jdkJmodsDir;$javafxJmodsDir" `
        --add-modules $jlinkModules `
        --strip-debug `
        --no-header-files `
        --no-man-pages `
        --compress=zip-6 `
        --output $runtimeDir
    if ($LASTEXITCODE -ne 0) {
        throw "jlink failed with exit code $LASTEXITCODE."
    }

    Copy-Item -Path $mainJarPath -Destination (Join-Path $inputDir $finalJarName) -Force

    $appName = "MiniDB Studio"
    $launcherProps = Join-Path $repoRoot "packaging\launchers\cli.properties"
    Write-Host "Running jpackage (--type app-image)..."
    & $jpackage `
        --type app-image `
        --name $appName `
        --app-version $projectVersion `
        --vendor "Divyal Goli" `
        --description "MiniDB Studio Desktop Workbench and CLI" `
        --runtime-image $runtimeDir `
        --input $inputDir `
        --main-jar $finalJarName `
        --main-class "com.minidb.gui.StudioLauncher" `
        --java-options "--add-modules=javafx.controls" `
        --java-options "--enable-native-access=javafx.graphics" `
        --add-launcher "minidb-cli=$launcherProps" `
        --dest $imageDestDir
    if ($LASTEXITCODE -ne 0) {
        throw "jpackage failed with exit code $LASTEXITCODE."
    }

    $appImageRoot = Join-Path $imageDestDir $appName
    Copy-Item -Path (Join-Path $repoRoot "LICENSE") -Destination $appImageRoot -Force
    Copy-Item -Path (Join-Path $repoRoot "THIRD-PARTY-NOTICES.md") -Destination $appImageRoot -Force

    $zipName = "$artifactId-studio-$projectVersion-windows-x64-app-image.zip"
    $zipPath = Join-Path $distDir $zipName
    if (Test-Path $zipPath) {
        Remove-Item -Force $zipPath
    }
    Compress-Archive -Path $appImageRoot -DestinationPath $zipPath -CompressionLevel Optimal

    $zipSha = (Get-FileHash -Path $zipPath -Algorithm SHA256).Hash.ToLowerInvariant()
    Set-Content -Path "$zipPath.sha256" -Value "$zipSha *$zipName" -Encoding Ascii

    Write-Host "App image ready: $appImageRoot"
    Write-Host "Portable archive: $zipPath ($zipSha)"
} finally {
    Pop-Location
}
