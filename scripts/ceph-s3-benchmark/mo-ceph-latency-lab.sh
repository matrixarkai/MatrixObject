#!/usr/bin/env bash
set -euo pipefail
umask 077

for program in ceph ceph-mon ceph-mgr ceph-osd ceph-authtool monmaptool radosgw radosgw-admin; do
    command -v "$program" >/dev/null || { printf 'Missing %s\n' "$program" >&2; exit 1; }
done

lab=$(mktemp -d /var/tmp/mo-ceph-latency.XXXXXX)
mon_port=13789
rgw_port=17800
fsid=$(cat /proc/sys/kernel/random/uuid)
conf="$lab/ceph.conf"
admin="$lab/admin.keyring"
pids=()
cleanup_on_error() {
    code=$?
    if ((code != 0)); then
        for pid in "${pids[@]}"; do kill "$pid" 2>/dev/null || true; done
        printf 'Ceph lab startup failed. Logs remain at %s\n' "$lab" >&2
    fi
}
trap cleanup_on_error EXIT
printf 'Ceph lab %s\n' "$lab"

cat > "$conf" <<EOF
[global]
fsid = $fsid
mon initial members = parity
mon host = v2:127.0.0.1:$mon_port
public network = 127.0.0.0/8
cluster network = 127.0.0.0/8
auth cluster required = cephx
auth service required = cephx
auth client required = cephx
osd crush chooseleaf type = 0
osd pool default size = 3
osd pool default min size = 3
osd pool default pg num = 8
osd pool default pgp num = 8
osd pool default pg autoscale mode = off
osd objectstore = bluestore
bluestore block size = 4294967296
osd memory target = 536870912
run dir = $lab

[mon.parity]
mon data = $lab/mon

[mgr.parity]
mgr data = $lab/mgr
keyring = $lab/mgr/keyring

[client.rgw.parity]
keyring = $lab/rgw.keyring
rgw frontends = beast endpoint=127.0.0.1:$rgw_port tcp_nodelay=1
EOF

ceph() { timeout 15 /usr/bin/ceph -c "$conf" -n client.admin -k "$admin" "$@"; }
daemon() {
    local name=$1
    shift
    setsid taskset -c "${MO_SERVER_CPUSET:-0-11}" "$@" </dev/null >"$lab/$name.log" 2>&1 &
    pids+=("$!")
    printf '%s\n' "$!" >>"$lab/pids"
}
await() {
    local attempts=$1
    shift
    for ((i=0; i<attempts; i++)); do
        if "$@" >/dev/null 2>&1; then return; fi
        sleep 1
    done
    return 1
}

mkdir "$lab/mon" "$lab/mgr"
ceph-authtool --create-keyring "$lab/mon.keyring" --gen-key -n mon. --cap mon 'allow *'
ceph-authtool --create-keyring "$admin" --gen-key -n client.admin     --cap mon 'allow *' --cap mgr 'allow *' --cap osd 'allow *' --cap mds 'allow *'
ceph-authtool "$lab/mon.keyring" --import-keyring "$admin"
monmaptool --create --addv parity "[v2:127.0.0.1:$mon_port/0]" --fsid "$fsid" "$lab/monmap"
ceph-mon -c "$conf" -i parity --mkfs --monmap "$lab/monmap" --keyring "$lab/mon.keyring"
daemon mon ceph-mon -c "$conf" -i parity -f
await 30 ceph status

ceph auth get-or-create mgr.parity mon 'allow profile mgr' osd 'allow *' mds 'allow *'     -o "$lab/mgr/keyring"
daemon mgr ceph-mgr -c "$conf" -i parity -f

for number in 0 1 2; do
    directory="$lab/osd-$number"
    mkdir "$directory"
    osd_uuid=$(cat /proc/sys/kernel/random/uuid)
    id=$(ceph osd create "$osd_uuid" "$number")
    [[ "$id" == "$number" ]]
    ceph auth get-or-create "osd.$id" mon 'allow profile osd' mgr 'allow profile osd'         osd 'allow *' -o "$directory/keyring"
    ceph-osd -c "$conf" -i "$id" --osd-data "$directory" --osd-uuid "$osd_uuid"         --keyring "$directory/keyring" --mkfs >"$lab/osd-$id.mkfs.log" 2>&1
    ceph osd crush add "osd.$id" 0.004 root=default host=parity
    daemon "osd-$id" ceph-osd -c "$conf" -i "$id" --osd-data "$directory"         --keyring "$directory/keyring" -f
done

three_up() {
    ceph osd stat -f json | python3 -c 'import json,sys; v=json.load(sys.stdin); sys.exit(v["num_up_osds"] != 3 or v["num_in_osds"] != 3)'
}
await 60 three_up
ceph auth get-or-create client.rgw.parity mon 'allow rw' osd 'allow rwx' -o "$lab/rgw.keyring"
daemon rgw radosgw -c "$conf" -n client.rgw.parity -f
await 60 curl -sS -o /dev/null "http://127.0.0.1:$rgw_port/"
radosgw-admin -c "$conf" -n client.admin -k "$admin" user create     --uid=benchmark --display-name='Local latency benchmark' > "$lab/s3-user.json"
python3 - "$lab/s3-user.json" > "$lab/s3.env" <<'PY'
import json
import shlex
import sys

with open(sys.argv[1]) as source:
    keys = json.load(source)["keys"][0]
for name, field in (("CEPH_ACCESS_KEY", "access_key"), ("CEPH_SECRET_KEY", "secret_key")):
    print(f"export {name}={shlex.quote(keys[field])}")
PY
pgs_clean() {
    ceph status -f json | python3 -c 'import json,sys; v=json.load(sys.stdin); states=v["pgmap"]["pgs_by_state"]; sys.exit(not states or any(s["state_name"] != "active+clean" for s in states))'
}
await 60 pgs_clean
printf 'Ceph RGW ready at http://127.0.0.1:%s/\n' "$rgw_port"
ceph status
