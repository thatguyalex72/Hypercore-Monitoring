"""
Polling engine — runs two independent async loops:
  - fast loop: CPU utilization + network traffic (nodes + VMs)
  - slow loop: memory, disk, CPU temp, tag sync

Uses APScheduler in async mode. Intervals are loaded from DB at each tick
so UI changes take effect without restart.
"""

import logging
from datetime import datetime

from apscheduler.schedulers.asyncio import AsyncIOScheduler
from sqlalchemy import select

from backend.core.database import AsyncSessionLocal
from backend.models import NodeMetric, VMMetric, Node, VM, PollingConfig
from backend.services.hypercore_client import get_hypercore_client
from backend.core.config import get_settings

settings = get_settings()

logger = logging.getLogger(__name__)

scheduler = AsyncIOScheduler()
_fast_job = None
_slow_job = None


async def _get_intervals() -> tuple[int, int]:
    """Load current polling intervals from DB."""
    async with AsyncSessionLocal() as db:
        result = await db.execute(select(PollingConfig).where(PollingConfig.id == 1))
        config = result.scalar_one_or_none()
        if config:
            return config.fast_interval, config.slow_interval
        return 10, 60


# ---------------------------------------------------------------------------
# Fast poll — CPU + Network
# ---------------------------------------------------------------------------

async def fast_poll():
    client = get_hypercore_client()
    timestamp = datetime.utcnow()

    try:
        # Nodes
        nodes = await client.get_nodes()
        async with AsyncSessionLocal() as db:
            for node_data in nodes:
                uuid = node_data.get("uuid")
                if not uuid:
                    continue
                try:
                    stats = await client.get_node_stats(uuid)
                except Exception as e:
                    logger.warning(f"Node stats failed for {uuid}: {e}")
                    stats = {}

                metric = NodeMetric(
                    node_id=uuid,
                    timestamp=timestamp,
                    cpu_usage=stats.get("cpuUsage"),
                    net_rx_bytes=stats.get("netRecvBytes"),
                    net_tx_bytes=stats.get("netSentBytes"),
                )
                db.add(metric)
            await db.commit()

        # VMs
        vms = await client.get_vms()
        monitor_uuid = settings.monitor_vm_uuid.strip()
        async with AsyncSessionLocal() as db:
            for vm_data in vms:
                uuid = vm_data.get("uuid")
                if not uuid:
                    continue
                if monitor_uuid and uuid == monitor_uuid:
                    continue
                try:
                    stats = await client.get_vm_stats(uuid)
                except Exception as e:
                    logger.warning(f"VM stats failed for {uuid}: {e}")
                    stats = {}

                metric = VMMetric(
                    vm_id=uuid,
                    timestamp=timestamp,
                    cpu_usage=stats.get("cpuUsage"),
                    net_rx_bytes=stats.get("netRecvBytes"),
                    net_tx_bytes=stats.get("netSentBytes"),
                )
                db.add(metric)
            await db.commit()

    except Exception as e:
        logger.error(f"Fast poll error: {e}")


# ---------------------------------------------------------------------------
# Slow poll — Memory, Disk, CPU Temp, Tag Sync, Node/VM inventory
# ---------------------------------------------------------------------------

async def slow_poll():
    client = get_hypercore_client()
    timestamp = datetime.utcnow()

    try:
        # Sync node inventory + slow metrics
        nodes = await client.get_nodes()
        async with AsyncSessionLocal() as db:
            for node_data in nodes:
                uuid = node_data.get("uuid")
                if not uuid:
                    continue

                # Upsert node record
                result = await db.execute(select(Node).where(Node.id == uuid))
                node = result.scalar_one_or_none()
                if not node:
                    node = Node(id=uuid)
                    db.add(node)

                node.name = node_data.get("peerNodeUUID") or node_data.get("lanIP", uuid)
                node.lan_ip = node_data.get("lanIP")
                node.backplane_ip = node_data.get("backplaneIP")
                node.peer_id = node_data.get("peerID")
                node.state = node_data.get("state")
                node.last_seen = timestamp

                try:
                    stats = await client.get_node_stats(uuid)
                except Exception:
                    stats = {}

                metric = NodeMetric(
                    node_id=uuid,
                    timestamp=timestamp,
                    mem_total=stats.get("memTotalBytes"),
                    mem_used=stats.get("memUsedBytes"),
                    disk_total=stats.get("diskTotalBytes"),
                    disk_used=stats.get("diskUsedBytes"),
                    cpu_temp=stats.get("cpuTempC"),
                )
                db.add(metric)

            await db.commit()

        # Sync VM inventory + tags + slow metrics
        vms = await client.get_vms()
        monitor_uuid = settings.monitor_vm_uuid.strip()
        async with AsyncSessionLocal() as db:
            for vm_data in vms:
                uuid = vm_data.get("uuid")
                if not uuid:
                    continue
                # Skip the monitoring VM itself
                if monitor_uuid and uuid == monitor_uuid:
                    continue

                result = await db.execute(select(VM).where(VM.id == uuid))
                vm = result.scalar_one_or_none()
                if not vm:
                    vm = VM(id=uuid)
                    db.add(vm)

                vm.name = vm_data.get("name", uuid)
                vm.node_id = vm_data.get("nodeUUID")
                vm.state = vm_data.get("state")
                vm.vcpu = vm_data.get("vcpu")
                vm.mem_mb = (vm_data.get("mem") or 0) // (1024 * 1024)
                vm.last_seen = timestamp

                # Normalize tags from HyperCore comma-separated string
                raw_tags = vm_data.get("tags", "") or ""
                vm.tags = [t.strip().lower() for t in raw_tags.split(",") if t.strip()]

                # Extract IPs from network interfaces
                nics = vm_data.get("netDevs", []) or []
                vm.ip_addresses = [
                    ip
                    for nic in nics
                    for ip in (nic.get("ipv4Addrs") or [])
                ]

                try:
                    stats = await client.get_vm_stats(uuid)
                except Exception:
                    stats = {}

                metric = VMMetric(
                    vm_id=uuid,
                    timestamp=timestamp,
                    disk_total=stats.get("diskTotalBytes"),
                    disk_used=stats.get("diskUsedBytes"),
                )
                db.add(metric)

            await db.commit()

    except Exception as e:
        logger.error(f"Slow poll error: {e}")


# ---------------------------------------------------------------------------
# Scheduler lifecycle
# ---------------------------------------------------------------------------

async def update_schedules():
    """
    Re-read intervals from DB and reschedule jobs.
    Called on startup and whenever the user changes polling settings.
    """
    global _fast_job, _slow_job
    fast_interval, slow_interval = await _get_intervals()

    if _fast_job:
        _fast_job.remove()
    if _slow_job:
        _slow_job.remove()

    _fast_job = scheduler.add_job(
        fast_poll, "interval", seconds=fast_interval, id="fast_poll", replace_existing=True
    )
    _slow_job = scheduler.add_job(
        slow_poll, "interval", seconds=slow_interval, id="slow_poll", replace_existing=True
    )
    logger.info(f"Polling scheduled: fast={fast_interval}s, slow={slow_interval}s")


async def start_polling():
    scheduler.start()
    await update_schedules()
    # Run both immediately on startup
    scheduler.add_job(fast_poll, id="fast_poll_init")
    scheduler.add_job(slow_poll, id="slow_poll_init")


async def stop_polling():
    scheduler.shutdown(wait=False)
