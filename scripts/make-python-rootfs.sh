#!/usr/bin/env bash
# Build on an x86-64 Ubuntu host from a trusted Cubikin busybox template.
set -euo pipefail
umask 077
if (( $# < 2 || $# > 3 )); then
    echo "usage: $0 BASE.img OUTPUT.img [APP_DIRECTORY]" >&2
    exit 2
fi
base=$(realpath -e -- "$1")
dest=$2
if [[ -e "$dest" || -L "$dest" ]]; then
    echo "output already exists: $dest" >&2
    exit 1
fi
work=$(mktemp -d -- "$(dirname -- "$dest")/.mkpython.XXXXXXXX")
trap 'rm -rf -- "$work"' EXIT
root=$work/root
mkdir "$root"
# rdump resolves its destination against the process working directory.
(cd "$root" && debugfs -R 'rdump / .' "$base")
test -x "$root/sbin/init"
test -x "$root/sbin/cubikin-agent"
python=$(readlink -f /usr/bin/python3)
stdlib=$("$python" -I -c 'import sysconfig; print(sysconfig.get_path("stdlib"))')
mkdir -p "$root/usr/bin" "$root$(dirname "$stdlib")" "$root/app"
install -d -m 1777 "$root/tmp"
install -m 755 "$python" "$root$python"
ln -s "$(basename "$python")" "$root/usr/bin/python3"
cp -a "$stdlib" "$root$(dirname "$stdlib")/"
# Include the ELF loader and shared libraries of Python and its extension modules.
ldd "$python" "$stdlib"/lib-dynload/*.so > "$work/ldd"
if grep -F '=> not found' "$work/ldd" >&2; then
    exit 1
fi
awk '$2 == "=>" && $3 ~ /^\// {print $3}
     $1 ~ /^\// && $2 ~ /^\(/ {print $1}' "$work/ldd" | sort -u > "$work/libraries"
while IFS= read -r lib; do
    install -D -m 755 "$lib" "$root$lib"
done < "$work/libraries"
if (( $# == 3 )); then
    cp -a -- "$3/." "$root/app/"
fi
# Allow room for ext4 metadata, bytecode and files created by the application.
used=$(du -sm --apparent-size "$root" | cut -f1)
truncate -s "$((used + used / 4 + 64))M" "$work/disk"
mkfs.ext4 -q -d "$root" "$work/disk"
ln -T -- "$work/disk" "$dest"
