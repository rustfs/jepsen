#!/usr/bin/env bash
# Provision a private Jepsen network with distinct host loop devices for every drive.
set -euo pipefail

if [[ $# != 3 || ! "$2" =~ ^[0-9a-f]{64}$ ]]; then
  echo "Usage: $0 <linux-rustfs-binary> <sha256> <fresh-output-dir>" >&2
  exit 2
fi
repository="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
candidate="$(realpath -- "$1")"
digest="$2"
output="$(realpath -m -- "$3")"
if [[ ! -f "$candidate" || -e "$output" ]]; then
  echo "Expected a candidate file and a fresh evidence directory." >&2
  exit 2
fi
printf '%s  %s\n' "$digest" "$candidate" | sha256sum --check --status
mkdir -p -- "$output"
fixture="$(mktemp -d)"
identity="rustfs-expansion-$(basename "$fixture" | tr -cd 'a-zA-Z0-9' | tr '[:upper:]' '[:lower:]')"
network="$identity"
node_image="$identity-node"
control_image="$identity-control"
control="$identity-control"
nodes=()
loops=()
mounts=()
network_created=false

cleanup() {
  local code=$? index file container remaining=0
  trap - EXIT
  set +e
  docker rm -f -- "$control" >/dev/null 2>&1
  for container in "${nodes[@]}"; do
    docker logs "$container" > "$output/$container.log" 2>&1
    docker rm -f -- "$container" >/dev/null || code=1
  done
  if [[ "$network_created" == true ]]; then
    docker network rm "$network" >/dev/null || code=1
  fi
  for ((index=${#loops[@]}-1; index>=0; index--)); do
    file="${mounts[index]}"
    if mountpoint -q -- "$file" && ! sudo -n umount -- "$file"; then
      code=1
      remaining=1
      continue
    fi
    if ! sudo -n losetup --detach "${loops[index]}"; then
      code=1
      remaining=1
    fi
  done
  if [[ "$remaining" == 0 ]]; then
    rm -rf -- "$fixture"
  fi
  docker image rm "$node_image" "$control_image" >/dev/null 2>&1
  exit "$code"
}
trap cleanup EXIT

# Stage one immutable executable per fixture. Re-uploading the full binary
# into every container during every lane contends with the loop devices.
install -m 0555 -- "$candidate" "$fixture/rustfs"
printf '%s  %s\n' "$digest" "$fixture/rustfs" | sha256sum --check --status

[[ "$(docker info --format '{{.OSType}}')" == linux ]]
docker build --tag "$node_image" --file "$repository/docker/Dockerfile" "$repository/docker"
docker build --tag "$control_image" --file "$repository/docker/control.Dockerfile" "$repository"
docker network create "$network" > /dev/null
network_created=true
ssh-keygen -q -t ed25519 -N '' -f "$fixture/fixture-key"
export JEPSEN_SSH_PUBKEY
JEPSEN_SSH_PUBKEY="$(cat "$fixture/fixture-key.pub")"

for number in {1..6}; do
  hostname="n$number"
  target="$identity-$hostname"
  directory="$fixture/$hostname"
  mkdir "$directory"
  for drive in {1..4}; do
    image="$fixture/$hostname-$drive.img"
    path="$directory/data$drive"
    mkdir "$path"
    truncate -s 256M "$image"
    loop="$(sudo -n losetup --find --show --nooverlap -- "$image")"
    [[ "$loop" =~ ^/dev/loop[0-9]+$ ]]
    loops+=("$loop")
    mounts+=("$path")
    sudo -n mkfs.ext4 -q -m 0 "$loop"
    sudo -n mount -t ext4 -o nodev,nosuid,noexec -- "$loop" "$path"
  done
  docker run --detach --name "$target" --hostname "$hostname" \
    --network "$network" --network-alias "$hostname" \
    --cap-add NET_ADMIN --cap-add SYS_PTRACE \
    --env JEPSEN_SSH_PUBKEY --env RUSTFS_DRIVES_PER_NODE=4 \
    --mount "type=bind,source=$fixture/rustfs,target=/usr/local/bin/rustfs,readonly" \
    --mount "type=bind,source=$directory,target=/var/lib/rustfs" \
    "$node_image" > /dev/null
  nodes+=("$target")
  docker exec "$target" stat -c '%d' /var/lib/rustfs/data{1,2,3,4} > "$output/$hostname-devices.txt"
  [[ "$(sort -u "$output/$hostname-devices.txt" | wc -l)" -eq 4 ]]
done

# The launcher needs a fresh directory. It writes only inside the evidence mount.
docker run --rm --name "$control" --network "$network" \
  --mount "type=bind,source=$fixture/rustfs,target=/fixture/rustfs,readonly" \
  --mount "type=bind,source=$fixture/fixture-key,target=/fixture/fixture-key,readonly" \
  --mount "type=bind,source=$output,target=/evidence" \
  --env JEPSEN_SSH_USER=jepsen --env JEPSEN_SSH_KEY=/fixture/fixture-key \
  --entrypoint /bin/bash "$control_image" -euc '
    for host in n1 n2 n3 n4 n5 n6; do
      for attempt in {1..25}; do
        if ssh -n -i "$JEPSEN_SSH_KEY" -o BatchMode=yes -o ConnectTimeout=2 \
               -o StrictHostKeyChecking=accept-new "$JEPSEN_SSH_USER@$host" true; then
          break
        fi
        [[ "$attempt" -lt 25 ]]
        sleep 1
      done
    done
    exec ./scripts/run-expansion-gate.sh /fixture/rustfs "$1" /evidence/lanes
  ' -- "$digest"
