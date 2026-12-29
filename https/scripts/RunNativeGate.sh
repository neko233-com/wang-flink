#!/usr/bin/env bash
# Exact public same-snapshot cold graph, optionally actual isolated native TLS gate.
set -euo pipefail
umask 077
cd "$(dirname "$0")/.."; package_root="$PWD"; pin="${1:-}"
[[ "$pin" =~ ^[0-9a-f]{40}$ ]] || { echo 'usage: RunNativeGate.sh <reviewed exact public source commit>' >&2; exit 2; }
compiler="${WANG_GATE_COMPILER:-wang}"; http_pin=10438542735efc1cada32c6839fe6da36e35032d
scratch=$(mktemp -d /tmp/wang-flink-https.XXXXXX); trap 'rm -rf -- "$scratch"' EXIT HUP INT TERM
export WANG_HOME="$scratch/home" GIT_ALLOW_PROTOCOL=https
mkdir "$scratch/app"; cd "$scratch/app"; cp "$package_root/tests/NativeGate.wang" Main.wang
cat > wang.toml <<'MANIFEST'
[package]
name = "wang-flink-https-gate"
version = "0.1.0"
entry = "Main.wang"
[dependencies]
flink = { git = "https://github.com/neko233-com/wang-flink", branch = "main" }
adapter = { git_package = { origin = "https://github.com/neko233-com/wang-flink", branch = "main", subdir = "https" } }
http = { git = "https://github.com/neko233-com/wang-http", branch = "main" }
https = { git_package = { origin = "https://github.com/neko233-com/wang-http", branch = "main", subdir = "https" } }
MANIFEST
"$compiler" get . --install flink --commit "$pin" --install adapter --commit "$pin" --install http --commit "$http_pin" --install https --commit "$http_pin" --reachable
python3 -B -c 'import sys,tomllib; d=tomllib.load(open("wang.lock","rb")); rows={r["name"]:r for r in d["packages"]}; assert d["version"]==3 and set(rows)=={"flink","adapter","http","https"} and rows["adapter"]["subdir"]==rows["https"]["subdir"]=="https" and all(rows[k]["commit"]==sys.argv[1] and rows[k]["git"]=="https://github.com/neko233-com/wang-flink" for k in ("flink","adapter")) and all(rows[k]["commit"]==sys.argv[2] and rows[k]["git"]=="https://github.com/neko233-com/wang-http" for k in ("http","https")); print("exact cold four-row source graph")' "$pin" "$http_pin"
before=$(shasum -a256 wang.lock|cut -d' ' -f1); export GIT_ALLOW_PROTOCOL=none
"$compiler" check . --ownership
cp Main.wang "$scratch/Main.saved.wang"
cat > Main.wang <<'WANG'
import adapter;
import flink;
fn main(){const e=adapter.NewEndpoint("https://localhost:443","127.0.0.1:443","localhost",Bytes.New(1),10,128); const x=adapter.sendVerifiedInternal(e,"",flink.PlanJobs()); const r=flink.requestLocalInternal("127.0.0.1:9",flink.PlanJobs(),10,128);}
WANG
if "$compiler" check . --ownership > "$scratch/private.log" 2>&1; then echo 'raw dispatcher became public' >&2; exit 1; fi
grep -q 'adapter.sendVerifiedInternal.*private' "$scratch/private.log"; grep -q 'flink.requestLocalInternal.*private' "$scratch/private.log"; cp "$scratch/Main.saved.wang" Main.wang; echo 'two external raw dispatcher privacy rejections passed'
if [[ "${WANG_GATE_CHECK_ONLY:-0}" != 1 ]]; then
 : "${WANG_TLS_STATIC_ARCHIVE:?Supply reviewed explicit native TLS static archive}"
 export WANG_TLS_UNWIND_ARCHIVE="${WANG_TLS_UNWIND_ARCHIVE:-$(rustc --print target-libdir --target x86_64-unknown-linux-musl)/self-contained/libunwind.a}"
 mkdir -p "$scratch/run/client"; "$compiler" build-bin . --backend native --no-plugins --target x86_64-unknown-linux-musl -o "$scratch/run/client"
 file "$scratch/run/client/wang-flink-https-gate"; shasum -a 256 "$scratch/run/client/wang-flink-https-gate" "$WANG_TLS_STATIC_ARCHIVE"
 GOOS=linux GOARCH=amd64 CGO_ENABLED=0 GOTOOLCHAIN=local go build -o "$scratch/run/https-gate" "$package_root/tests/NativeGate.go"
 (
 cd "$scratch/run"
 openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -days 1 -sha256 -subj '/CN=Ephemeral Flink HTTPS CA' -addext 'basicConstraints=critical,CA:TRUE' -addext 'keyUsage=critical,keyCertSign,cRLSign' -keyout ca.key -out ca.pem >/dev/null 2>&1
 openssl req -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -subj '/CN=localhost' -keyout server.key -out server.csr >/dev/null 2>&1
 printf 'basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature\nextendedKeyUsage=serverAuth\nsubjectAltName=DNS:localhost,IP:127.0.0.1\n' > server.ext
 openssl x509 -req -in server.csr -CA ca.pem -CAkey ca.key -set_serial 1 -days 1 -sha256 -extfile server.ext -out server.pem >/dev/null 2>&1
 openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -days 1 -sha256 -subj '/CN=Ephemeral Wrong CA' -addext 'basicConstraints=critical,CA:TRUE' -addext 'keyUsage=critical,keyCertSign,cRLSign' -keyout wrong.key -out wrong.pem >/dev/null 2>&1
 openssl x509 -in ca.pem -outform DER -out ca.der; openssl x509 -in wrong.pem -outform DER -out wrong.der; rm ca.key ca.pem wrong.key wrong.pem server.csr server.ext
 # Only when idle or verified headroom; never competing with user CI. Cached image only.
 docker --context kiri run --rm --pull never --platform linux/amd64 --network none --memory 256m --cpus 1 --pids-limit 128 --label wang.fixture=flink-https --mount type=bind,src="$scratch/run",dst=/bench,readonly --workdir /bench ubuntu:24.04 timeout -k 3s 45s /bench/https-gate /bench/client/wang-flink-https-gate
 )
fi
[[ "$before" == $(shasum -a256 wang.lock|cut -d' ' -f1) ]]; echo "OFFLINE_LOCK_SHA256 $before"
