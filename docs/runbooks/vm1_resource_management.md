<!-- cspell:ignore dpkg fallocate lslocks swapfile swapon -->
# VM1 resource management

VM1 has 1 CPU and approximately 1 GB of physical RAM. Run heavy builds and tests in WSL or CI.

## Verify swap and storage

```sh
free -h
sudo swapon --show
sudo stat -c '%U:%G %a %s' /swapfile
findmnt --fstab --types swap
systemctl show swapfile.swap -p ActiveState -p SourcePath
df -hT /
df -i /
```

Expect one active 2 GiB `/swapfile`, owned by `root:root`, mode `0600`, with one entry in `/etc/fstab`. The systemd unit should be active and sourced from that file.

## Diagnose slow connections

Before retrying Oracle connections, check available RAM, swap activity and pressure over several samples.

```sh
vmstat 1 5
cat /proc/pressure/memory /proc/pressure/io
ps -eo pid,stat,rss,comm --sort=-rss | head
sudo journalctl -k -b -p err --no-pager -n 20
```

Low available RAM, sustained memory stalls and high I/O wait together suggest memory contention. Check for disk errors and persistent blocked tasks (`D`). If I/O stalls persist after memory recovers, investigate storage. Once stable, run the [VM1 Oracle preflight](../oracle_bootstrap_vm1.md).

## Handle unattended upgrades

Check `systemctl status apt-daily-upgrade.service --no-pager`, `sudo lslocks` and recent entries in `/var/log/dpkg.log`. Let active work finish. Never delete package locks or forcibly stop dpkg. If progress stalls after pressure subsides, escalate with the lock owner and last log timestamps. Run `sudo dpkg --audit` after completion.

## Restore swap after a rebuild

Run the verification checks first. Stop if any swap is active or configured, the path exists, or storage health is uncertain. Reconcile existing configuration before proceeding. Use the following only on a healthy, writable ext4 root filesystem with at least 2 GiB free plus operating headroom.

```sh
sudo bash -eu <<'SWAP'
umask 077
set -C
[[ ! -e /swapfile && ! -L /swapfile ]]
awk 'NR > 1 {exit 1}' /proc/swaps
awk '$1 == "/swapfile" || $3 == "swap" {exit 1}' /etc/fstab
: > /swapfile
chown root:root /swapfile
fallocate -l 2G /swapfile
chmod 0600 /swapfile
mkswap /swapfile
swapon /swapfile
printf '\n/swapfile none swap sw 0 0\n' >> /etc/fstab
systemctl daemon-reload
SWAP
```

Repeat the verification checks now and after the next scheduled boot. If any step fails, inspect the file, active swap and fstab before retrying. Never recreate an existing swap file blindly.
