"""
Ansible runner service.
Generates dynamic inventory from HyperCore VM data + credentials,
then executes patch playbooks via ansible-runner.
"""

import asyncio
import json
import logging
import os
import tempfile
from datetime import datetime
from pathlib import Path

import ansible_runner
from sqlalchemy import select

from backend.core.config import get_settings
from backend.core.database import AsyncSessionLocal
from backend.core.encryption import TempKeyFile, decrypt
from backend.models import VM, Credential, PatchJob

logger = logging.getLogger(__name__)
settings = get_settings()

# ---------------------------------------------------------------------------
# Playbooks
# ---------------------------------------------------------------------------

PLAYBOOK_LINUX_CHECK = """
---
- name: Check for available updates (Linux)
  hosts: linux_vms
  gather_facts: true
  become: true
  tasks:
    - name: Check updates (apt)
      ansible.builtin.apt:
        update_cache: true
        upgrade: dist
      check_mode: true
      register: apt_result
      when: ansible_os_family == "Debian"

    - name: Check updates (dnf/yum)
      ansible.builtin.dnf:
        name: "*"
        state: latest
      check_mode: true
      register: dnf_result
      when: ansible_os_family == "RedHat"

    - name: Report pending updates
      ansible.builtin.debug:
        msg: "Pending updates detected"
      when: (apt_result.changed | default(false)) or (dnf_result.changed | default(false))
"""

PLAYBOOK_LINUX_APPLY = """
---
- name: Apply updates (Linux)
  hosts: linux_vms
  gather_facts: true
  become: true
  tasks:
    - name: Apply updates (apt)
      ansible.builtin.apt:
        update_cache: true
        upgrade: dist
        autoremove: true
      when: ansible_os_family == "Debian"

    - name: Apply updates (dnf/yum)
      ansible.builtin.dnf:
        name: "*"
        state: latest
      when: ansible_os_family == "RedHat"

    - name: Check if reboot is required (Debian)
      ansible.builtin.stat:
        path: /var/run/reboot-required
      register: reboot_required_file
      when: ansible_os_family == "Debian"

    - name: Report reboot required
      ansible.builtin.debug:
        msg: "REBOOT REQUIRED on {{ inventory_hostname }}"
      when: reboot_required_file.stat is defined and reboot_required_file.stat.exists
"""

PLAYBOOK_WINDOWS_CHECK = """
---
- name: Check for available updates (Windows)
  hosts: windows_vms
  gather_facts: false
  tasks:
    - name: Check Windows updates
      ansible.windows.win_updates:
        state: searched
        category_names:
          - SecurityUpdates
          - CriticalUpdates
          - UpdateRollups
          - Updates
      register: update_result

    - name: Report found updates
      ansible.builtin.debug:
        msg: "Found {{ update_result.found_update_count }} updates on {{ inventory_hostname }}"
"""

PLAYBOOK_WINDOWS_APPLY = """
---
- name: Apply Windows updates
  hosts: windows_vms
  gather_facts: false
  tasks:
    - name: Install Windows updates
      ansible.windows.win_updates:
        state: installed
        category_names:
          - SecurityUpdates
          - CriticalUpdates
          - UpdateRollups
          - Updates
        reboot: false
      register: update_result

    - name: Report results
      ansible.builtin.debug:
        msg: "Installed {{ update_result.installed_update_count }} updates. Reboot required: {{ update_result.reboot_required }}"
"""


# ---------------------------------------------------------------------------
# Inventory builder
# ---------------------------------------------------------------------------

async def build_inventory(vm_ids: list[str]) -> tuple[dict, list[TempKeyFile]]:
    """
    Build an Ansible inventory dict from a list of VM IDs.
    Returns (inventory_dict, list_of_TempKeyFile_contexts_to_clean_up).
    """
    inventory = {
        "linux_vms": {"hosts": {}, "vars": {"ansible_become": True}},
        "windows_vms": {
            "hosts": {},
            "vars": {
                "ansible_connection": "winrm",
                "ansible_winrm_transport": "ntlm",
                "ansible_winrm_server_cert_validation": "ignore",
            },
        },
    }
    key_contexts = []

    async with AsyncSessionLocal() as db:
        for vm_id in vm_ids:
            result = await db.execute(
                select(VM).where(VM.id == vm_id)
            )
            vm = result.scalar_one_or_none()
            if not vm or not vm.ip_addresses:
                logger.warning(f"VM {vm_id} not found or has no IP, skipping")
                continue

            # Fetch credential
            cred = None
            if vm.credential_id:
                cred_result = await db.execute(
                    select(Credential).where(Credential.id == vm.credential_id)
                )
                cred = cred_result.scalar_one_or_none()

            host_ip = vm.ip_addresses[0]
            host_vars: dict = {"ansible_host": host_ip}

            if cred:
                host_vars["ansible_user"] = cred.username
                if cred.cred_type == "ssh_key":
                    ctx = TempKeyFile(
                        cred.encrypted_secret,
                        decrypt(cred.encrypted_passphrase) if cred.encrypted_passphrase else None,
                    )
                    key_path = ctx.__enter__()
                    key_contexts.append(ctx)
                    host_vars["ansible_ssh_private_key_file"] = key_path
                    host_vars["ansible_ssh_extra_args"] = "-o StrictHostKeyChecking=no"
                else:
                    host_vars["ansible_password"] = decrypt(cred.encrypted_secret)
                    if cred.os_type == "windows":
                        host_vars["ansible_winrm_password"] = decrypt(cred.encrypted_secret)

            os_type = (cred.os_type if cred else None) or vm.os_type or "linux"
            if os_type == "windows":
                inventory["windows_vms"]["hosts"][vm.name] = host_vars
            else:
                inventory["linux_vms"]["hosts"][vm.name] = host_vars

    return inventory, key_contexts


# ---------------------------------------------------------------------------
# Job runner
# ---------------------------------------------------------------------------

async def run_patch_job(job_id: int, mode: str):
    """
    Main entry point for running a patch job.
    Runs in a background thread via asyncio.to_thread since ansible-runner
    is synchronous.
    """
    async with AsyncSessionLocal() as db:
        result = await db.execute(select(PatchJob).where(PatchJob.id == job_id))
        job = result.scalar_one_or_none()
        if not job:
            logger.error(f"PatchJob {job_id} not found")
            return

        job.status = "running"
        job.started_at = datetime.utcnow()
        await db.commit()

    try:
        vm_ids = job.target_vm_ids
        inventory, key_contexts = await build_inventory(vm_ids)

        # Write inventory and playbooks to temp dir
        work_dir = tempfile.mkdtemp(prefix="hc_patch_")
        inv_path = os.path.join(work_dir, "inventory.json")
        with open(inv_path, "w") as f:
            json.dump(inventory, f)

        # Choose playbooks based on mode
        has_linux = bool(inventory["linux_vms"]["hosts"])
        has_windows = bool(inventory["windows_vms"]["hosts"])

        playbooks_to_run = []
        if has_linux:
            pb_content = PLAYBOOK_LINUX_CHECK if mode == "check" else PLAYBOOK_LINUX_APPLY
            pb_path = os.path.join(work_dir, "linux.yml")
            with open(pb_path, "w") as f:
                f.write(pb_content)
            playbooks_to_run.append(pb_path)

        if has_windows:
            pb_content = PLAYBOOK_WINDOWS_CHECK if mode == "check" else PLAYBOOK_WINDOWS_APPLY
            pb_path = os.path.join(work_dir, "windows.yml")
            with open(pb_path, "w") as f:
                f.write(pb_content)
            playbooks_to_run.append(pb_path)

        all_output = []
        success = True

        for pb_path in playbooks_to_run:
            result = await asyncio.to_thread(
                ansible_runner.run,
                private_data_dir=work_dir,
                playbook=pb_path,
                inventory=inv_path,
                quiet=False,
                verbosity=1,
                forks=settings.ansible_forks,
            )
            all_output.append(f"=== {os.path.basename(pb_path)} ===\n")
            all_output.append(result.stdout.read() if hasattr(result.stdout, "read") else str(result.stdout))
            if result.rc != 0:
                success = False

        output_text = "\n".join(all_output)

    except Exception as e:
        output_text = f"Error running patch job: {str(e)}"
        success = False
        logger.exception(f"PatchJob {job_id} error: {e}")
    finally:
        # Always clean up temp key files
        for ctx in key_contexts:
            try:
                ctx.__exit__(None, None, None)
            except Exception:
                pass

    async with AsyncSessionLocal() as db:
        result = await db.execute(select(PatchJob).where(PatchJob.id == job_id))
        job = result.scalar_one_or_none()
        if job:
            job.status = "success" if success else "failed"
            job.ansible_output = output_text
            job.completed_at = datetime.utcnow()
            await db.commit()
