#!/usr/bin/env bash
# Exact public same-snapshot graph, compiler-owned stock0 provider by default.
# Independent peer build only with explicit maintainer flag; no external archive fallback.
set -euo pipefail
umask 077
cd "$(dirname "$0")/.."; package_root="$PWD"; pin="${1:-}"
[[ "$pin" =~ ^[0-9a-f]{40}$ ]] || { echo 'usage: RunNativeGate.sh <reviewed exact public source commit>' >&2; exit 2; }
: "${WANG_GATE_COMPILER:?set reviewed absolute compiler path}"
compiler="$WANG_GATE_COMPILER"; [[ "$compiler" == /* && -x "$compiler" ]] || exit 2
mode="${CWANG-0}"
case "$mode" in
 0) [[ -z "${WANG_TLS_STATIC_ARCHIVE+x}" && -z "${WANG_TLS_UNWIND_ARCHIVE+x}" ]] || { echo 'stock0 rejects external archives' >&2; exit 2; };;
 1) : "${WANG_TLS_STATIC_ARCHIVE:?explicit transitional archive}"; : "${WANG_TLS_UNWIND_ARCHIVE:?explicit transitional libunwind}"; [[ "$WANG_TLS_STATIC_ARCHIVE" == /* && -f "$WANG_TLS_STATIC_ARCHIVE" && "$WANG_TLS_UNWIND_ARCHIVE" == /* && -f "$WANG_TLS_UNWIND_ARCHIVE" ]] || exit 2;;
 *) echo 'CWANG must be 0 or explicit transitional 1' >&2; exit 2;;
esac
export CWANG=0
compiler_sha=$(shasum -a256 "$compiler")
http_pin=efa2511f6d8a63b89f3a1be14b043e4e487c2206
scratch=$(mktemp -d /tmp/wang-flink-https.XXXXXX); trap 'rm -rf -- "$scratch"' EXIT HUP INT TERM
export WANG_HOME="$scratch/cache" GIT_ALLOW_PROTOCOL=https GIT_TERMINAL_PROMPT=0
mkdir "$scratch/app" "$scratch/home" "$scratch/git-only"
git_path="${WANG_GATE_GIT:-$(command -v git)}"; [[ "$git_path" == /* && -x "$git_path" ]] || exit 2
ln -s "$git_path" "$scratch/git-only/git"
env -i PATH="$scratch/git-only" HOME="$scratch/home" GIT_CONFIG_NOSYSTEM=1 GIT_TERMINAL_PROMPT=0 git --version
 cd "$scratch/app"; cp "$package_root/tests/NativeGate.wang" Main.wang
cat > wang.toml <<'MANIFEST'
[package]
name = "wang-flink-https-gate"
version = "0.1.0"
entry = "Main.wang"
[dependencies]
Flink = { git = "https://github.com/neko233-com/wang-flink", branch = "main" }
FlinkHttps = { git_package = { origin = "https://github.com/neko233-com/wang-flink", branch = "main", subdir = "https" } }
WangHttp = { git = "https://github.com/neko233-com/wang-http", branch = "main" }
WangHttps = { git_package = { origin = "https://github.com/neko233-com/wang-http", branch = "main", subdir = "https" } }
MANIFEST
env -u WANG_TLS_STATIC_ARCHIVE -u WANG_TLS_UNWIND_ARCHIVE "$compiler" get . --install Flink --commit "$pin" --install FlinkHttps --commit "$pin" --install WangHttp --commit "$http_pin" --install WangHttps --commit "$http_pin" --reachable
python3 -B -c 'import sys,tomllib; d=tomllib.load(open("wang.lock","rb")); rows={r["name"]:r for r in d["packages"]}; assert d["version"]==3 and set(rows)=={"Flink","FlinkHttps","WangHttp","WangHttps"} and rows["FlinkHttps"]["subdir"]==rows["WangHttps"]["subdir"]=="https" and all(rows[k]["commit"]==sys.argv[1] and rows[k]["git"]=="https://github.com/neko233-com/wang-flink" for k in ("Flink","FlinkHttps")) and all(rows[k]["commit"]==sys.argv[2] and rows[k]["git"]=="https://github.com/neko233-com/wang-http" for k in ("WangHttp","WangHttps")); print("exact cold four-row source graph")' "$pin" "$http_pin"
before=$(shasum -a256 wang.lock|cut -d' ' -f1); export GIT_ALLOW_PROTOCOL=none
env -i CWANG=0 PATH="$scratch/git-only" HOME="$scratch/home" WANG_HOME="$scratch/cache" GIT_ALLOW_PROTOCOL=none GIT_CONFIG_NOSYSTEM=1 GIT_TERMINAL_PROMPT=0 "$compiler" check . --ownership
cp Main.wang "$scratch/Main.saved.wang"
cat > Main.wang <<'WANG'
import FlinkHttps;
import Flink;
fn main(){const e=adapter.NewEndpoint("https://localhost:443","127.0.0.1:443","localhost",Bytes.New(1),10,128); const x=adapter.sendVerifiedInternal(e,"",flink.PlanJobs()); const r=flink.requestLocalInternal("127.0.0.1:9",flink.PlanJobs(),10,128);}
WANG
if env -i CWANG=0 PATH="$scratch/git-only" HOME="$scratch/home" WANG_HOME="$scratch/cache" GIT_ALLOW_PROTOCOL=none GIT_CONFIG_NOSYSTEM=1 GIT_TERMINAL_PROMPT=0 "$compiler" check . --ownership > "$scratch/private.log" 2>&1; then echo 'raw dispatcher became public' >&2; exit 1; fi
grep -q 'adapter.sendVerifiedInternal.*private' "$scratch/private.log"; grep -q 'flink.requestLocalInternal.*private' "$scratch/private.log"; cp "$scratch/Main.saved.wang" Main.wang; echo 'two external raw dispatcher privacy rejections passed'
if [[ "${WANG_GATE_CHECK_ONLY:-0}" != 1 ]]; then
 mkdir -p "$scratch/run/client"
 if [[ "$mode" == 0 ]]; then
  env -i CWANG=0 PATH="$scratch/git-only" HOME="$scratch/home" WANG_HOME="$scratch/cache" GIT_ALLOW_PROTOCOL=none GIT_CONFIG_NOSYSTEM=1 GIT_TERMINAL_PROMPT=0 "$compiler" build-bin . --backend native --no-plugins --target x86_64-unknown-linux-musl -o "$scratch/run/client"
 else
  echo 'TRANSITIONAL CWANG=1 only, not stock acceptance' >&2
  CWANG=1 "$compiler" build-bin . --backend native --no-plugins --target x86_64-unknown-linux-musl -o "$scratch/run/client"
  shasum -a 256 "$WANG_TLS_STATIC_ARCHIVE" "$WANG_TLS_UNWIND_ARCHIVE"
 fi
 file "$scratch/run/client/wang-flink-https-gate"; shasum -a 256 "$scratch/run/client/wang-flink-https-gate"
 case "${WANG_GATE_PREPARE_PEER-0}" in
  1) [[ -z "${WANG_GATE_PEER+x}" && -z "${WANG_GATE_PEER_SHA256+x}" ]] || exit 2
     echo 'MAINTAINER ONLY: build independent Go peer offline' >&2
     GOOS=linux GOARCH=amd64 CGO_ENABLED=0 GOTOOLCHAIN=local GOPROXY=off GOSUMDB=off go build -o "$scratch/run/https-gate" "$package_root/tests/NativeGate.go";;
  0) : "${WANG_GATE_PEER:?set exact prebuilt independent Linux amd64 peer absolute path}"; : "${WANG_GATE_PEER_SHA256:?set reviewed peer SHA256}"
     [[ "$WANG_GATE_PEER" == /* && -f "$WANG_GATE_PEER" && -x "$WANG_GATE_PEER" && "$WANG_GATE_PEER_SHA256" =~ ^[0-9a-f]{64}$ ]] || exit 2
     [[ "$(shasum -a256 "$WANG_GATE_PEER"|cut -d' ' -f1)" == "$WANG_GATE_PEER_SHA256" ]] || exit 2
     cp "$WANG_GATE_PEER" "$scratch/run/https-gate"
     [[ "$(shasum -a256 "$scratch/run/https-gate"|cut -d' ' -f1)" == "$WANG_GATE_PEER_SHA256" ]] || exit 2;;
  *) exit 2;;
 esac
 shasum -a 256 "$scratch/run/https-gate"
 (
 cd "$scratch/run"
 openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -days 1 -sha256 -subj '/CN=Ephemeral Flink HTTPS CA' -addext 'basicConstraints=critical,CA:TRUE' -addext 'keyUsage=critical,keyCertSign,cRLSign' -keyout ca.key -out ca.pem >/dev/null 2>&1
 openssl req -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -subj '/CN=localhost' -keyout server.key -out server.csr >/dev/null 2>&1
 printf 'basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature\nextendedKeyUsage=serverAuth\nsubjectAltName=DNS:localhost,IP:127.0.0.1\n' > server.ext
 openssl x509 -req -in server.csr -CA ca.pem -CAkey ca.key -set_serial 1 -days 1 -sha256 -extfile server.ext -out server.pem >/dev/null 2>&1
 openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -days 1 -sha256 -subj '/CN=Ephemeral Wrong CA' -addext 'basicConstraints=critical,CA:TRUE' -addext 'keyUsage=critical,keyCertSign,cRLSign' -keyout wrong.key -out wrong.pem >/dev/null 2>&1
 openssl x509 -in ca.pem -outform DER -out ca.der; openssl x509 -in wrong.pem -outform DER -out wrong.der; rm ca.key ca.pem wrong.key wrong.pem server.csr server.ext
 # Independent fixture certificate tooling is not part of compiler build.
 # Only idle, two observations; never competing with user CI. Cached image only.
 [[ -z "$(docker --context kiri ps -q)" ]]; sleep 2; [[ -z "$(docker --context kiri ps -q)" ]]
 docker --context kiri run --rm -e CWANG="$mode" --pull never --platform linux/amd64 --network none --memory 256m --cpus 1 --pids-limit 128 --label wang.fixture=flink-https --mount type=bind,src="$scratch/run",dst=/bench,readonly --workdir /bench ubuntu:24.04 timeout -k 3s 45s /bench/https-gate /bench/client/wang-flink-https-gate
 )
fi
[[ "$before" == $(shasum -a256 wang.lock|cut -d' ' -f1) ]]; echo "OFFLINE_LOCK_SHA256 $before"
[[ "$compiler_sha" == "$(shasum -a256 "$compiler")" ]]; echo "COMPILER_SHA256 $compiler_sha"
