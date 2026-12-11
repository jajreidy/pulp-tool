#!/usr/bin/env bash
# Bundle Fedora rpmsign and a matching librpm stack for the UBI e2e image.
# UBI installs rpm for python/rpm_rs; its librpm must not satisfy Fedora librpmsign.
set -euo pipefail

bundle=/opt/rpmsign
mkdir -p "$bundle/usr/bin" "$bundle/lib64"
cp -a /usr/bin/rpmsign "$bundle/usr/bin/"

declare -A seen=()
deps_file=$(mktemp)
trap 'rm -f "$deps_file"' EXIT

stage_host_libs() {
    shopt -s nullglob
    local lib dest
    for lib in "$@"; do
        [[ -f "$lib" ]] || continue
        dest="$bundle/lib64/$(basename "$lib")"
        [[ -n "${seen[$dest]:-}" ]] && continue
        seen[$dest]=1
        cp -a "$lib" "$dest"
    done
}

is_skip() {
    case "$1" in
    /lib64/libc.so* | /lib64/libdl.so* | /lib64/libm.so* | /lib64/libpthread.so* | /lib64/librt.so* | /lib64/libresolv.so* | /lib64/libz.so* | /lib64/libgcc_s.so*)
        return 0
        ;;
    esac
    return 1
}

bundle_deps_from_queue() {
    local -n queue_ref=$1
    while ((${#queue_ref[@]} > 0)); do
        local obj="${queue_ref[0]}"
        queue_ref=("${queue_ref[@]:1}")
        [[ -f "$obj" ]] || continue
        ldd "$obj" 2>/dev/null | awk '/=>/ {print $3}' >"$deps_file"
        while IFS= read -r lib; do
            [[ -z "$lib" || ! -f "$lib" ]] && continue
            is_skip "$lib" && continue
            local dest="$bundle/lib64/$(basename "$lib")"
            [[ -n "${seen[$dest]:-}" ]] && continue
            seen[$dest]=1
            cp -a "$lib" "$dest"
            queue_ref+=("$dest")
        done <"$deps_file"
    done
}

# Same SONAMEs as UBI rpm; ship the Fedora build that matches librpmsign from rpm-sign.
stage_host_libs \
    /usr/lib64/librpm.so.* \
    /usr/lib64/librpmio.so.* \
    /usr/lib64/librpmsign.so.* \
    /usr/lib64/libpopt.so.*

# Fedora 46 librpm needs GLIBCXX_3.4.35; UBI libstdc++ is older — ship the Fedora C++ runtime.
stage_host_libs /lib64/libstdc++.so.6 /usr/lib64/libstdc++.so.6 /usr/lib64/libgcc_s.so.1
for lib in /lib64/libstdc++.so.6.* /usr/lib64/libstdc++.so.6.*; do
    [[ -e "$lib" ]] && stage_host_libs "$lib"
done

queue=("$bundle/usr/bin/rpmsign")
for f in "$bundle/lib64"/librpmsign.so.* "$bundle/lib64"/librpm.so.* "$bundle/lib64"/librpmio.so.*; do
    [[ -f "$f" ]] || continue
    queue+=("$f")
done
bundle_deps_from_queue queue

# librpmsign links libimaevm; ensure it is present even if ldd did not resolve it during bundling.
# Fedora 46+ ima-evm-utils-libs 1.7-2 ships libimaevm.so.6 only (no .so.5 compat soname).
for libdir in /usr/lib64 /usr/lib; do
    for lib in "$libdir"/libimaevm.so*; do
        dest="$bundle/lib64/$(basename "$lib")"
        [[ -n "${seen[$dest]:-}" ]] && continue
        seen[$dest]=1
        cp -a "$lib" "$dest"
    done
done
shopt -s nullglob
bundled_imaevm=("$bundle/lib64"/libimaevm.so.*)
if ((${#bundled_imaevm[@]} == 0)); then
    echo "bundle-rpmsign: libimaevm missing (install ima-evm-utils-libs)" >&2
    exit 1
fi

# libimaevm.so.6 on Fedora 46 links OpenSSL 4 (libcrypto.so.4); walk deps for newly added libs.
queue=()
for lib in "$bundle/lib64"/*.so*; do
    queue+=("$lib")
done
bundle_deps_from_queue queue

if [[ ! -e "$bundle/lib64/libcrypto.so.4" && ! -e "$bundle/lib64/libcrypto.so.4.0.0" ]]; then
    for libdir in /usr/lib64 /usr/lib; do
        for lib in "$libdir"/libcrypto.so.4* "$libdir"/libssl.so.4*; do
            [[ -e "$lib" ]] || continue
            dest="$bundle/lib64/$(basename "$lib")"
            [[ -n "${seen[$dest]:-}" ]] && continue
            seen[$dest]=1
            cp -a "$lib" "$dest"
        done
    done
    queue=()
    for lib in "$bundle/lib64"/libcrypto.so.4* "$bundle/lib64"/libssl.so.4*; do
        queue+=("$lib")
    done
    bundle_deps_from_queue queue
fi

queue=()
for lib in "$bundle/lib64"/*.so*; do
    queue+=("$lib")
done
bundle_deps_from_queue queue

for required in librpm.so.10 librpmio.so.10 librpmsign.so.10; do
    if [[ ! -e "$bundle/lib64/$required" ]]; then
        echo "bundle-rpmsign: $required missing (dnf install rpm-sign rpm-libs)" >&2
        exit 1
    fi
done
if [[ ! -e "$bundle/lib64/libcrypto.so.4" && ! -e "$bundle/lib64/libcrypto.so.4.0.0" ]]; then
    echo "bundle-rpmsign: libcrypto.so.4 missing (OpenSSL 4 libs from Fedora)" >&2
    exit 1
fi
if [[ ! -e "$bundle/lib64/libstdc++.so.6" ]]; then
    echo "bundle-rpmsign: libstdc++.so.6 missing (required for Fedora librpm on UBI)" >&2
    exit 1
fi

LD_LIBRARY_PATH="$bundle/lib64" "$bundle/usr/bin/rpmsign" --version >/dev/null
