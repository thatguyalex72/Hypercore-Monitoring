"""
API routes for nodes and VMs — metrics, labels, tags.
"""

from datetime import datetime, timedelta
from fastapi import APIRouter, Depends, HTTPException
from sqlalchemy import select, desc
from sqlalchemy.ext.asyncio import AsyncSession
from pydantic import BaseModel

from backend.core.database import get_db
from backend.core.config import get_settings

settings = get_settings()
from backend.models import Node, VM, NodeMetric, VMMetric

router = APIRouter(prefix="/api", tags=["monitoring"])


# ---------------------------------------------------------------------------
# Nodes
# ---------------------------------------------------------------------------

@router.get("/nodes")
async def list_nodes(db: AsyncSession = Depends(get_db)):
    result = await db.execute(select(Node).order_by(Node.name))
    nodes = result.scalars().all()
    return [
        {
            "id": n.id,
            "name": n.name,
            "lan_ip": n.lan_ip,
            "state": n.state,
            "labels": n.labels,
            "last_seen": n.last_seen,
        }
        for n in nodes
    ]


@router.get("/nodes/{node_id}/metrics")
async def node_metrics(
    node_id: str,
    minutes: int = 60,
    db: AsyncSession = Depends(get_db),
):
    since = datetime.utcnow() - timedelta(minutes=minutes)
    result = await db.execute(
        select(NodeMetric)
        .where(NodeMetric.node_id == node_id, NodeMetric.timestamp >= since)
        .order_by(NodeMetric.timestamp)
    )
    metrics = result.scalars().all()
    return [
        {
            "timestamp": m.timestamp,
            "cpu_usage": m.cpu_usage,
            "net_rx_bytes": m.net_rx_bytes,
            "net_tx_bytes": m.net_tx_bytes,
            "mem_total": m.mem_total,
            "mem_used": m.mem_used,
            "disk_total": m.disk_total,
            "disk_used": m.disk_used,
            "cpu_temp": m.cpu_temp,
        }
        for m in metrics
    ]


@router.get("/nodes/{node_id}/latest")
async def node_latest(node_id: str, db: AsyncSession = Depends(get_db)):
    result = await db.execute(
        select(NodeMetric)
        .where(NodeMetric.node_id == node_id)
        .order_by(desc(NodeMetric.timestamp))
        .limit(1)
    )
    m = result.scalar_one_or_none()
    if not m:
        raise HTTPException(404, "No metrics yet")
    return {
        "timestamp": m.timestamp,
        "cpu_usage": m.cpu_usage,
        "net_rx_bytes": m.net_rx_bytes,
        "net_tx_bytes": m.net_tx_bytes,
        "mem_total": m.mem_total,
        "mem_used": m.mem_used,
        "disk_total": m.disk_total,
        "disk_used": m.disk_used,
        "cpu_temp": m.cpu_temp,
    }


class NodeLabelsUpdate(BaseModel):
    labels: list[str]


@router.put("/nodes/{node_id}/labels")
async def update_node_labels(
    node_id: str,
    body: NodeLabelsUpdate,
    db: AsyncSession = Depends(get_db),
):
    result = await db.execute(select(Node).where(Node.id == node_id))
    node = result.scalar_one_or_none()
    if not node:
        raise HTTPException(404, "Node not found")
    node.labels = [l.strip().lower() for l in body.labels if l.strip()]
    await db.commit()
    return {"labels": node.labels}


# ---------------------------------------------------------------------------
# VMs
# ---------------------------------------------------------------------------

@router.get("/vms")
async def list_vms(
    tag: str | None = None,
    db: AsyncSession = Depends(get_db),
):
    result = await db.execute(select(VM).order_by(VM.name))
    vms = result.scalars().all()

    # Exclude the monitoring VM itself when running on the same cluster
    monitor_uuid = settings.monitor_vm_uuid.strip()

    output = []
    for v in vms:
        if monitor_uuid and v.id == monitor_uuid:
            continue
        if tag and tag.lower() not in (v.tags or []):
            continue
        output.append({
            "id": v.id,
            "name": v.name,
            "node_id": v.node_id,
            "state": v.state,
            "tags": v.tags,
            "ip_addresses": v.ip_addresses,
            "vcpu": v.vcpu,
            "mem_mb": v.mem_mb,
            "credential_id": v.credential_id,
            "last_seen": v.last_seen,
        })
    return output


@router.get("/vms/{vm_id}/metrics")
async def vm_metrics(
    vm_id: str,
    minutes: int = 60,
    db: AsyncSession = Depends(get_db),
):
    since = datetime.utcnow() - timedelta(minutes=minutes)
    result = await db.execute(
        select(VMMetric)
        .where(VMMetric.vm_id == vm_id, VMMetric.timestamp >= since)
        .order_by(VMMetric.timestamp)
    )
    metrics = result.scalars().all()
    return [
        {
            "timestamp": m.timestamp,
            "cpu_usage": m.cpu_usage,
            "net_rx_bytes": m.net_rx_bytes,
            "net_tx_bytes": m.net_tx_bytes,
            "disk_total": m.disk_total,
            "disk_used": m.disk_used,
        }
        for m in metrics
    ]


@router.get("/vms/{vm_id}/latest")
async def vm_latest(vm_id: str, db: AsyncSession = Depends(get_db)):
    result = await db.execute(
        select(VMMetric)
        .where(VMMetric.vm_id == vm_id)
        .order_by(desc(VMMetric.timestamp))
        .limit(1)
    )
    m = result.scalar_one_or_none()
    if not m:
        raise HTTPException(404, "No metrics yet")
    return {
        "timestamp": m.timestamp,
        "cpu_usage": m.cpu_usage,
        "net_rx_bytes": m.net_rx_bytes,
        "net_tx_bytes": m.net_tx_bytes,
        "disk_total": m.disk_total,
        "disk_used": m.disk_used,
    }


class VMCredentialUpdate(BaseModel):
    credential_id: int | None


@router.put("/vms/{vm_id}/credential")
async def set_vm_credential(
    vm_id: str,
    body: VMCredentialUpdate,
    db: AsyncSession = Depends(get_db),
):
    result = await db.execute(select(VM).where(VM.id == vm_id))
    vm = result.scalar_one_or_none()
    if not vm:
        raise HTTPException(404, "VM not found")
    vm.credential_id = body.credential_id
    await db.commit()
    return {"vm_id": vm_id, "credential_id": vm.credential_id}


# ---------------------------------------------------------------------------
# Tags (aggregated across all VMs from HyperCore)
# ---------------------------------------------------------------------------

@router.get("/tags")
async def list_tags(db: AsyncSession = Depends(get_db)):
    result = await db.execute(select(VM.tags))
    all_tags: set[str] = set()
    for (tags,) in result:
        for t in (tags or []):
            all_tags.add(t)
    return sorted(all_tags)
