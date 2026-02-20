from pydantic_settings import BaseSettings
from pydantic import Field
from functools import lru_cache
import secrets


class Settings(BaseSettings):
    # HyperCore
    hypercore_base_url: str = "https://localhost"
    hypercore_username: str = "admin"
    hypercore_password: str = ""
    hypercore_verify_ssl: bool = False

    # App
    app_secret_key: str = Field(default_factory=lambda: secrets.token_hex(32))
    encryption_key: str = ""

    # Database
    database_url: str = "sqlite+aiosqlite:///./hypercore_monitor.db"

    # Polling
    default_fast_poll_interval: int = 10   # seconds - CPU, network
    default_slow_poll_interval: int = 60   # seconds - disk, memory, tags

    # Same-subnet deployment - exclude the monitoring VM from the VM list
    # and patch job targeting. Set to the HyperCore UUID of this VM.
    # Find it in HyperCore UI: VMs -> select this VM -> Info tab.
    monitor_vm_uuid: str = ""

    # Ansible
    ansible_working_dir: str = "/tmp/ansible_runner"
    ansible_private_data_dir: str = "/opt/hypercore-monitor/ansible"
    # Max simultaneous SSH connections per patch job.
    # Lower to 5 on small VMs (1-2 vCPU), raise to 20+ on larger ones.
    ansible_forks: int = 10

    class Config:
        env_file = ".env"
        case_sensitive = False


@lru_cache()
def get_settings() -> Settings:
    return Settings()
