"""
Patch management API.
Creates patch jobs, triggers Ansible runs, manages HyperCore snapshots.
"""

import asyncio
from datetime import datetime
from fastapi import APIRouter, Depends, HTTPException, BackgroundTasks
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession
from pydantic import BaseModel

from backend.core.config import get_settings
from backend.core.database import get_db
from backend.models import PatchJob, VM
from backend.services.ansible_service import run_patch_job
from backend.services.hypercore_client import get_hypercore_client

settings = get_settings()

router = APIRouter(prefix="/api/patch", tags=["patch"])


class PatchJobCreate(BaseModel):
    name: str
    mode: str = "check"            # "check" or "apply"
    target_tags: list[str] = []    # HyperCore tags to match
    target_vm_ids: list[str] = []  # explicit VM IDs (union with tag results)
    snapshot_before: bool = True


@router.post("/jobs")
async def create_patch_job(
    body: PatchJobCreate,
    background_tasks: BackgroundTasks,
    db: AsyncSession = Depends(get_db),
):
    """Create and immediately start a patch job."""
    client = get_hypercore_client()

    # Resolve VM IDs from tags + explicit IDs
    # Always exclude the monitoring VM itself from patch targets
    monitor_uuid = settings.monitor_vm_uuid.strip()
    resolved_ids = set(body.target_vm_ids)
    if body.target_tags:
        result = await db.execute(select(VM))
        all_vms = result.scalars().all()
        for vm in all_vms:
            if any(t in (vm.tags or []) for t in body.target_tags):
                resolved_ids.add(vm.id)

    # Safety: never patch the monitoring VM itself
    if monitor_uuid:
        resolved_ids.discard(monitor_uuid)

    if not resolved_ids:
        raise HTTPException(400, "No VMs matched the specified targets")

    # Take snapshots before patching if requested
    snapshot_ids = {}
    if body.snapshot_before and body.mode == "apply":
        label = f"pre-patch-{datetime.utcnow().strftime('%Y%m%d-%H%M%S')}"
        for vm_id in resolved_ids:
            try:
                snap = await client.create_snapshot(vm_id, label)
                snapshot_ids[vm_id] = snap.get("uuid", "")
            except Exception as e:
                # Non-fatal — log and continue
                snapshot_ids[vm_id] = f"FAILED: {str(e)}"

    # Persist job record
    job = PatchJob(
        name=body.name,
        mode=body.mode,
        target_tags=body.target_tags,
        target_vm_ids=list(resolved_ids),
        snapshot_ids=snapshot_ids,
        status="pending",
    )
    db.add(job)
    await db.commit()
    await db.refresh(job)

    # Run in background
    background_tasks.add_task(run_patch_job, job.id, body.mode)

    return {
        "id": job.id,
        "name": job.name,
        "mode": job.mode,
        "vm_count": len(resolved_ids),
        "snapshot_ids": snapshot_ids,
        "status": job.status,
    }


@router.get("/jobs")
async def list_patch_jobs(db: AsyncSession = Depends(get_db)):
    result = await db.execute(
        select(PatchJob).order_by(PatchJob.created_at.desc()).limit(50)
    )
    jobs = result.scalars().all()
    return [
        {
            "id": j.id,
            "name": j.name,
            "mode": j.mode,
            "status": j.status,
            "target_tags": j.target_tags,
            "vm_count": len(j.target_vm_ids),
            "created_at": j.created_at.isoformat(),
            "started_at": j.started_at.isoformat() if j.started_at else None,
            "completed_at": j.completed_at.isoformat() if j.completed_at else None,
        }
        for j in jobs
    ]


@router.get("/jobs/{job_id}")
async def get_patch_job(job_id: int, db: AsyncSession = Depends(get_db)):
    result = await db.execute(select(PatchJob).where(PatchJob.id == job_id))
    job = result.scalar_one_or_none()
    if not job:
        raise HTTPException(404, "Job not found")
    return {
        "id": job.id,
        "name": job.name,
        "mode": job.mode,
        "status": job.status,
        "target_tags": job.target_tags,
        "target_vm_ids": job.target_vm_ids,
        "snapshot_ids": job.snapshot_ids,
        "ansible_output": job.ansible_output,
        "error": job.error,
        "created_at": job.created_at.isoformat(),
        "started_at": job.started_at.isoformat() if job.started_at else None,
        "completed_at": job.completed_at.isoformat() if job.completed_at else None,
    }


@router.post("/jobs/{job_id}/rollback")
async def rollback_patch_job(
    job_id: int,
    db: AsyncSession = Depends(get_db),
):
    """Revert all VMs in a job to their pre-patch snapshots."""
    result = await db.execute(select(PatchJob).where(PatchJob.id == job_id))
    job = result.scalar_one_or_none()
    if not job:
        raise HTTPException(404, "Job not found")

    if not job.snapshot_ids:
        raise HTTPException(400, "No snapshots recorded for this job")

    client = get_hypercore_client()
    results = {}
    for vm_id, snap_id in job.snapshot_ids.items():
        if not snap_id or snap_id.startswith("FAILED"):
            results[vm_id] = "no snapshot available"
            continue
        try:
            await client.revert_snapshot(vm_id, snap_id)
            results[vm_id] = "reverted"
        except Exception as e:
            results[vm_id] = f"error: {str(e)}"

    job.status = "rolled_back"
    await db.commit()
    return {"job_id": job_id, "results": results}
