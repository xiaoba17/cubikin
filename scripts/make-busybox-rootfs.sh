#!/bin/sh
# Build a small ext4 Guest root using a static BusyBox and e2fsprogs.
set -eu
umask 077
dest=${1:?usage: make-busybox-rootfs.sh OUTPUT.img}
busybox=${BUSYBOX:-/usr/bin/busybox}
work=$(mktemp -d "$(dirname "$dest")/.mkroot.XXXXXX")
trap 'rm -rf "$work"' EXIT
root=$work/root
mkdir -p "$root/bin" "$root/sbin" "$root/dev" "$root/proc" "$root/sys"
cp "$busybox" "$root/bin/busybox"
chmod 755 "$root/bin/busybox"
ln -s busybox "$root/bin/sh"
# Optional exec-capable template. Use modules matching the selected Guest kernel.
if [ -n "${CUBIKIN_AGENT:-}" ]; then
    install -m 755 "$CUBIKIN_AGENT" "$root/sbin/cubikin-agent"
    mkdir -p "$root/lib/vsock"
    release=${GUEST_RELEASE:-$(uname -r)}
    modprobe -S "$release" --show-depends vmw_vsock_virtio_transport > "$work/deps"
    while read -r action module rest; do
        [ "$action" = insmod ] || continue
        name=$(basename "$module" .zst)
        case "$module" in
            *.ko.zst) zstd -qd -c "$module" > "$root/lib/vsock/$name" ;;
            *.ko) cp "$module" "$root/lib/vsock/$name" ;;
            *) echo "unsupported module: $module" >&2; exit 1 ;;
        esac
        echo "/lib/vsock/$name" >> "$root/lib/vsock/load"
    done < "$work/deps"
fi
cat > "$root/sbin/init" <<'INIT'
#!/bin/sh
set -eu
bb=/bin/busybox
$bb mount -t proc proc /proc
[ -c /dev/ttyS0 ] || $bb mount -t devtmpfs devtmpfs /dev
exec >/dev/ttyS0 2>&1
id=
for arg in $($bb cat /proc/cmdline); do
    case "$arg" in cubikin.id=*) id=${arg#cubikin.id=} ;; esac
done
[ -n "$id" ]
printf '%s\n' "$id" >/cubikin-boot-id
$bb sync
[ "$($bb cat /cubikin-boot-id)" = "$id" ]
if [ -x /sbin/cubikin-agent ]; then
    if [ -f /lib/vsock/load ]; then
        while read -r module; do $bb insmod "$module"; done < /lib/vsock/load
    fi
    exec /sbin/cubikin-agent "$id" "$($bb uname -r)"
fi
echo "CUBIKIN_READY $id kernel=$($bb uname -r) root_write=ok"
while :; do $bb sleep 3600; done
INIT
chmod 755 "$root/sbin/init"
truncate -s 64M "$work/disk"
mkfs.ext4 -q -d "$root" "$work/disk"
# Publish exclusively; never overwrite another template.
ln "$work/disk" "$dest"
