#!/usr/bin/env bash
set -euo pipefail
[[ $(hostname) == cwtest && -f /.dockerenv ]]
trap 'tail -n 30 /tmp/*.log >&2' ERR

ready() {
    for _ in {1..30}; do
        if timeout 4 "$@" >/dev/null 2>&1; then return 0; fi
        sleep 1
    done
    echo "Timed out waiting for $*" >&2
    return 1
}

install -d -o munge /run/munge
install -d -o mysql /run/mysqld
install -d -o slurm /run/slurm /var/spool/controller
install -d /var/spool/slurmd
install -d -o runner /work
mungekey --force
chown munge /etc/munge/munge.key
runuser -u munge -- munged
mariadbd --user=mysql --skip-networking > /tmp/mysql.log 2>&1 &
ready mariadb-admin ping
mariadb <<'SQL'
CREATE DATABASE accounting;
CREATE USER 'slurm'@'localhost' IDENTIFIED VIA unix_socket;
GRANT ALL ON accounting.* TO 'slurm'@'localhost';
SQL
cat > /etc/slurm/slurmdbd.conf <<'CONF'
AuthType=auth/munge
DbdHost=localhost
SlurmUser=slurm
PidFile=/run/slurm/dbd.pid
StorageType=accounting_storage/mysql
StorageHost=localhost
StorageUser=slurm
StorageLoc=accounting
CONF
chmod 600 /etc/slurm/slurmdbd.conf
chown slurm /etc/slurm/slurmdbd.conf
cat > /etc/slurm/slurm.conf <<'CONF'
ClusterName=cwtest
MailProg=/bin/true
SlurmctldHost=cwtest
SlurmUser=slurm
SlurmctldPidFile=/run/slurm/ctld.pid
StateSaveLocation=/var/spool/controller
SlurmdSpoolDir=/var/spool/slurmd
AuthType=auth/munge
ProctrackType=proctrack/pgid
TaskPlugin=task/none
SelectType=select/cons_tres
SelectTypeParameters=CR_CPU
AccountingStorageType=accounting_storage/slurmdbd
AccountingStorageHost=localhost
JobAcctGatherType=jobacct_gather/linux
MinJobAge=2
KillWait=3
ReturnToService=2
CONF
echo CgroupPlugin=disabled > /etc/slurm/cgroup.conf
slurmd -C | sed -n '1s/ RealMemory=.*/ RealMemory=512 State=UNKNOWN/p' >> /etc/slurm/slurm.conf
echo 'PartitionName=local Nodes=cwtest Default=YES MaxTime=5 State=UP' >> /etc/slurm/slurm.conf
slurmdbd -D > /tmp/dbd.log 2>&1 &
ready sacctmgr -n list cluster
sacctmgr -i add cluster cwtest
sacctmgr -i add account ci
sacctmgr -i add user runner account=ci
slurmctld -D > /tmp/controller.log 2>&1 &
ready sinfo
slurmd -D > /tmp/worker.log 2>&1 &
ready bash -c 'sinfo -h -o %T | grep -qx idle'
sinfo
scontrol version
mariadb --version
python --version
touch /run/slurm/ready
if [[ ${1:-} == dev ]]; then
    touch /run/slurm/dev
    exec sleep infinity
fi
[[ ${1:-} == test ]] && shift
trap - ERR
exec runuser -u runner -- bash integration/slurm/pytest.sh "$@"
