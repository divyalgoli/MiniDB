#!/usr/bin/env bash
set -euo pipefail

SKIP_BUILD=false
WITH_INSTALLER=false
for arg in "$@"; do
  case "$arg" in
    --skip-build) SKIP_BUILD=true ;;
    --installer) WITH_INSTALLER=true ;;
    *)
      echo "Unknown option: $arg" >&2
      exit 1
      ;;
  esac
done

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
cd "$REPO_ROOT"

OS_RAW="$(uname -s)"
ARCH_RAW="$(uname -m)"
case "$OS_RAW:$ARCH_RAW" in
  Linux:x86_64|Linux:amd64)
    FX_PLATFORM="linux-x64"
    ARCHIVE_EXT="tar.gz"
    ;;
  Darwin:arm64|Darwin:aarch64)
    FX_PLATFORM="osx-aarch64"
    ARCHIVE_EXT="tar.gz"
    ;;
  Darwin:x86_64)
    FX_PLATFORM="osx-x64"
    ARCHIVE_EXT="tar.gz"
    ;;
  *)
    echo "Unsupported host platform: $OS_RAW $ARCH_RAW" >&2
    exit 1
    ;;
esac

resolve_jdk27_home() {
  local candidates=()
  if [[ -n "${JAVA_HOME:-}" ]]; then
    candidates+=("$JAVA_HOME")
  fi
  if [[ "$OS_RAW" == "Darwin" && -x /usr/libexec/java_home ]]; then
    local mac_home
    mac_home="$(/usr/libexec/java_home -v 27 2>/dev/null || true)"
    [[ -n "$mac_home" ]] && candidates+=("$mac_home")
  fi
  if command -v java >/dev/null 2>&1; then
    local java_bin
    java_bin="$(command -v java)"
    java_bin="$(cd "$(dirname "$java_bin")" && pwd -P)"
    candidates+=("$(dirname "$java_bin")")
  fi
  for home in "${candidates[@]}"; do
    if [[ -x "$home/bin/java" && -x "$home/bin/jlink" && -x "$home/bin/jpackage" && -d "$home/jmods" ]]; then
      local spec
      spec="$("$home/bin/java" -XshowSettings:properties -version 2>&1 | awk -F'= ' '/java\.specification\.version/{gsub(/^[ \t]+|[ \t\r]+$/, "", $2); print $2}')"
      if [[ "$spec" == "27" ]]; then
        printf '%s\n' "$home"
        return 0
      fi
    fi
  done
  echo "JDK 27 with jlink, jpackage, and jmods/ not found." >&2
  return 1
}

sha256_file() {
  local file="$1"
  if command -v sha256sum >/dev/null 2>&1; then
    sha256sum "$file" | awk '{print tolower($1)}'
  else
    shasum -a 256 "$file" | awk '{print tolower($1)}'
  fi
}

lookup_checksum() {
  local manifest="$1"
  local archive="$2"
  awk -v target="$archive" '
    /^[ \t]*#/ || /^[ \t]*$/ { next }
    {
      file = $2
      sub(/^\*/, "", file)
      if (file == target) {
        print tolower($1)
        found = 1
        exit
      }
    }
    END { if (!found) exit 1 }
  ' "$manifest"
}

read_installer_prop() {
  local key="$1"
  local props_file="$REPO_ROOT/packaging/installer.properties"
  if [[ ! -f "$props_file" ]]; then
    echo "Installer properties file not found: $props_file" >&2
    exit 1
  fi
  awk -v k="$key" '
    /^[[:space:]]*(#|$)/ { next }
    {
      idx = index($0, "=")
      if (idx > 1) {
        prop = substr($0, 1, idx - 1)
        gsub(/^[[:space:]]+|[[:space:]]+$/, "", prop)
        if (prop == k) {
          val = substr($0, idx + 1)
          gsub(/^[[:space:]]+|[[:space:]]+$/, "", val)
          print val
          found = 1
          exit
        }
      }
    }
    END { if (!found) exit 1 }
  ' "$props_file"
}

JDK_HOME="$(resolve_jdk27_home)"
JLINK="$JDK_HOME/bin/jlink"
JPACKAGE="$JDK_HOME/bin/jpackage"

ARTIFACT_ID="$(mvn -B -q help:evaluate -Dexpression=project.artifactId -DforceStdout)"
PROJECT_VERSION="$(mvn -B -q help:evaluate -Dexpression=project.version -DforceStdout)"
JAVAFX_VERSION="$(mvn -B -q help:evaluate -Dexpression=javafx.version -DforceStdout)"
FINAL_JAR_NAME="${ARTIFACT_ID}-${PROJECT_VERSION}.jar"
MAIN_JAR_PATH="$REPO_ROOT/target/$FINAL_JAR_NAME"

echo "Using JDK 27: $JDK_HOME"
echo "Platform: $FX_PLATFORM | Artifact: $FINAL_JAR_NAME (JavaFX $JAVAFX_VERSION)"

if [[ "$SKIP_BUILD" == "false" ]]; then
  mvn -B -DskipTests package
fi
if [[ ! -f "$MAIN_JAR_PATH" ]]; then
  echo "Expected Maven JAR not found: $MAIN_JAR_PATH" >&2
  exit 1
fi

PKG_ROOT="$REPO_ROOT/target/packaging"
CACHE_DIR="$PKG_ROOT/cache"
JMODS_EXTRACT_DIR="$PKG_ROOT/jmods-extract"
RUNTIME_DIR="$PKG_ROOT/runtime"
INPUT_DIR="$PKG_ROOT/input"
IMAGE_DEST_DIR="$PKG_ROOT/app-image"
DIST_DIR="$PKG_ROOT/dist"

rm -rf "$JMODS_EXTRACT_DIR" "$RUNTIME_DIR" "$INPUT_DIR" "$IMAGE_DEST_DIR"
mkdir -p "$CACHE_DIR" "$JMODS_EXTRACT_DIR" "$INPUT_DIR" "$IMAGE_DEST_DIR" "$DIST_DIR"

ARCHIVE_NAME="openjfx-${JAVAFX_VERSION}_${FX_PLATFORM}_bin-jmods.zip"
MANIFEST_PATH="$REPO_ROOT/packaging/javafx-jmods.sha256"
EXPECTED_SHA="$(lookup_checksum "$MANIFEST_PATH" "$ARCHIVE_NAME")"
ARCHIVE_PATH="$CACHE_DIR/$ARCHIVE_NAME"
DOWNLOAD_URL="https://download2.gluonhq.com/openjfx/${JAVAFX_VERSION}/${ARCHIVE_NAME}"

if [[ -f "$ARCHIVE_PATH" ]]; then
  EXISTING_SHA="$(sha256_file "$ARCHIVE_PATH")"
  if [[ "$EXISTING_SHA" != "$EXPECTED_SHA" ]]; then
    echo "Cached archive checksum mismatch; re-downloading $ARCHIVE_NAME" >&2
    rm -f "$ARCHIVE_PATH"
  fi
fi

if [[ ! -f "$ARCHIVE_PATH" ]]; then
  echo "Downloading $DOWNLOAD_URL ..."
  curl -fsSL -o "$ARCHIVE_PATH" "$DOWNLOAD_URL"
fi

ACTUAL_SHA="$(sha256_file "$ARCHIVE_PATH")"
if [[ "$ACTUAL_SHA" != "$EXPECTED_SHA" ]]; then
  echo "SHA-256 verification failed for $ARCHIVE_NAME: expected $EXPECTED_SHA, got $ACTUAL_SHA" >&2
  exit 1
fi
echo "Verified SHA-256 ($ARCHIVE_NAME): $ACTUAL_SHA"

unzip -q -o "$ARCHIVE_PATH" -d "$JMODS_EXTRACT_DIR"
JAVAFX_JMODS_DIR="$(dirname "$(find "$JMODS_EXTRACT_DIR" -name javafx.controls.jmod -print -quit)")"
if [[ -z "$JAVAFX_JMODS_DIR" || ! -d "$JAVAFX_JMODS_DIR" ]]; then
  echo "Failed to locate javafx.controls.jmod after extracting $ARCHIVE_NAME" >&2
  exit 1
fi

JLINK_MODULES="java.base,java.desktop,javafx.controls"
echo "Running jlink with modules: $JLINK_MODULES"
"$JLINK" \
  --module-path "$JDK_HOME/jmods:$JAVAFX_JMODS_DIR" \
  --add-modules "$JLINK_MODULES" \
  --strip-debug \
  --no-header-files \
  --no-man-pages \
  --compress=zip-6 \
  --output "$RUNTIME_DIR"

cp "$MAIN_JAR_PATH" "$INPUT_DIR/$FINAL_JAR_NAME"

APP_NAME="MiniDB Studio"
CLI_PROPS_UNIX="$PKG_ROOT/cli-unix.properties"
grep -Ev '^[[:space:]]*win-' "$REPO_ROOT/packaging/launchers/cli.properties" > "$CLI_PROPS_UNIX"

VENDOR="$(read_installer_prop VENDOR)"
COPYRIGHT="$(read_installer_prop COPYRIGHT)"
ABOUT_URL="$(read_installer_prop ABOUT_URL)"

JPACKAGE_IMAGE_ARGS=()
if [[ "$OS_RAW" == "Darwin" ]]; then
  if [[ -n "${MINIDB_MAC_SIGN_IDENTITY:-}" ]]; then
    echo "Signed macOS builds are not yet supported; unset MINIDB_MAC_SIGN_IDENTITY." >&2
    exit 1
  fi
  ICON_PATH="$REPO_ROOT/packaging/icons/minidb.icns"
  MAC_PACKAGE_ID="$(read_installer_prop MAC_PACKAGE_ID)"
  JPACKAGE_IMAGE_ARGS+=(--icon "$ICON_PATH" --mac-package-identifier "$MAC_PACKAGE_ID" --mac-package-name "$APP_NAME")
else
  ICON_PATH="$REPO_ROOT/packaging/icons/minidb.png"
  JPACKAGE_IMAGE_ARGS+=(--icon "$ICON_PATH")
fi

if [[ ! -f "$ICON_PATH" ]]; then
  echo "Application icon not found: $ICON_PATH" >&2
  exit 1
fi

"$JPACKAGE" \
  --type app-image \
  --name "$APP_NAME" \
  --app-version "$PROJECT_VERSION" \
  --vendor "$VENDOR" \
  --description "MiniDB Studio Desktop Workbench and CLI" \
  --runtime-image "$RUNTIME_DIR" \
  --input "$INPUT_DIR" \
  --main-jar "$FINAL_JAR_NAME" \
  --main-class com.minidb.gui.StudioLauncher \
  --java-options "--add-modules=javafx.controls" \
  --java-options "--enable-native-access=javafx.graphics" \
  --add-launcher "minidb-cli=$CLI_PROPS_UNIX" \
  "${JPACKAGE_IMAGE_ARGS[@]}" \
  --dest "$IMAGE_DEST_DIR"

if [[ "$OS_RAW" == "Darwin" ]]; then
  APP_BUNDLE="$IMAGE_DEST_DIR/${APP_NAME}.app"
  cp "$REPO_ROOT/LICENSE" "$REPO_ROOT/THIRD-PARTY-NOTICES.md" "$APP_BUNDLE/Contents/Resources/"
  OUT_ARCHIVE="${ARTIFACT_ID}-studio-${PROJECT_VERSION}-${FX_PLATFORM}-app-image.${ARCHIVE_EXT}"
  tar -C "$IMAGE_DEST_DIR" -czf "$DIST_DIR/$OUT_ARCHIVE" "${APP_NAME}.app"
else
  APP_IMAGE_ROOT="$IMAGE_DEST_DIR/${APP_NAME}"
  cp "$REPO_ROOT/LICENSE" "$REPO_ROOT/THIRD-PARTY-NOTICES.md" "$APP_IMAGE_ROOT/"
  OUT_ARCHIVE="${ARTIFACT_ID}-studio-${PROJECT_VERSION}-${FX_PLATFORM}-app-image.${ARCHIVE_EXT}"
  tar -C "$IMAGE_DEST_DIR" -czf "$DIST_DIR/$OUT_ARCHIVE" "${APP_NAME}"
fi

ARCHIVE_SHA="$(sha256_file "$DIST_DIR/$OUT_ARCHIVE")"
printf '%s *%s\n' "$ARCHIVE_SHA" "$OUT_ARCHIVE" > "$DIST_DIR/$OUT_ARCHIVE.sha256"

echo "App image ready in: $IMAGE_DEST_DIR"
echo "Portable archive: $DIST_DIR/$OUT_ARCHIVE ($ARCHIVE_SHA)"

if [[ "$WITH_INSTALLER" == "true" ]]; then
  INSTALLER_TMP_DIR="$PKG_ROOT/installer-tmp"
  rm -rf "$INSTALLER_TMP_DIR"
  mkdir -p "$INSTALLER_TMP_DIR"

  if [[ "$OS_RAW" == "Darwin" ]]; then
    if ! command -v hdiutil >/dev/null 2>&1; then
      echo "hdiutil is required to build macOS .dmg installers." >&2
      exit 1
    fi
    if [[ "$FX_PLATFORM" == "osx-aarch64" ]]; then
      MAC_ARCH_LABEL="macos-arm64"
    else
      MAC_ARCH_LABEL="macos-x64"
    fi

    "$JPACKAGE" \
      --type dmg \
      --app-image "$APP_BUNDLE" \
      --name "$APP_NAME" \
      --app-version "$PROJECT_VERSION" \
      --vendor "$VENDOR" \
      --description "MiniDB Studio Desktop Workbench and CLI" \
      --copyright "$COPYRIGHT" \
      --about-url "$ABOUT_URL" \
      --license-file "$REPO_ROOT/LICENSE" \
      --dest "$INSTALLER_TMP_DIR"

    BUILT_DMG="$(find "$INSTALLER_TMP_DIR" -maxdepth 1 -name '*.dmg' | head -n 1)"
    if [[ -z "$BUILT_DMG" || ! -f "$BUILT_DMG" ]]; then
      echo "jpackage --type dmg did not produce a .dmg file in $INSTALLER_TMP_DIR." >&2
      exit 1
    fi

    INSTALLER_NAME="${ARTIFACT_ID}-studio-${PROJECT_VERSION}-${MAC_ARCH_LABEL}-unsigned.dmg"
    mv -f "$BUILT_DMG" "$DIST_DIR/$INSTALLER_NAME"
  else
    for req_cmd in dpkg fakeroot; do
      if ! command -v "$req_cmd" >/dev/null 2>&1; then
        echo "Required Linux packaging tool '$req_cmd' was not found on PATH." >&2
        exit 1
      fi
    done

    LINUX_PACKAGE_NAME="$(read_installer_prop LINUX_PACKAGE_NAME)"
    LINUX_DEB_MAINTAINER="$(read_installer_prop LINUX_DEB_MAINTAINER)"
    LINUX_MENU_GROUP="$(read_installer_prop LINUX_MENU_GROUP)"
    LINUX_PACKAGE_DEPS="$(read_installer_prop LINUX_PACKAGE_DEPS)"

    "$JPACKAGE" \
      --type deb \
      --app-image "$APP_IMAGE_ROOT" \
      --name "$APP_NAME" \
      --app-version "$PROJECT_VERSION" \
      --vendor "$VENDOR" \
      --description "MiniDB Studio Desktop Workbench and CLI" \
      --copyright "$COPYRIGHT" \
      --about-url "$ABOUT_URL" \
      --license-file "$REPO_ROOT/LICENSE" \
      --linux-package-name "$LINUX_PACKAGE_NAME" \
      --linux-deb-maintainer "$LINUX_DEB_MAINTAINER" \
      --linux-menu-group "$LINUX_MENU_GROUP" \
      --linux-package-deps "$LINUX_PACKAGE_DEPS" \
      --linux-shortcut \
      --dest "$INSTALLER_TMP_DIR"

    BUILT_DEB="$(find "$INSTALLER_TMP_DIR" -maxdepth 1 -name '*.deb' | head -n 1)"
    if [[ -z "$BUILT_DEB" || ! -f "$BUILT_DEB" ]]; then
      echo "jpackage --type deb did not produce a .deb file in $INSTALLER_TMP_DIR." >&2
      exit 1
    fi

    INSTALLER_NAME="${ARTIFACT_ID}-studio-${PROJECT_VERSION}-linux-x64.deb"
    mv -f "$BUILT_DEB" "$DIST_DIR/$INSTALLER_NAME"
  fi

  INSTALLER_SHA="$(sha256_file "$DIST_DIR/$INSTALLER_NAME")"
  printf '%s *%s\n' "$INSTALLER_SHA" "$INSTALLER_NAME" > "$DIST_DIR/$INSTALLER_NAME.sha256"
  echo "Native installer: $DIST_DIR/$INSTALLER_NAME ($INSTALLER_SHA)"
fi
