# Creates a VM, clones the project repo, runs the bronze layer, and deletes the VM even when that layer fails

# Required Airflow Variables:
#   azure_subscription_id, azure_tenant_id, azure_client_id, azure_client_secret
#   azure_resource_group, azure_location, azure_vnet_name, azure_subnet_name
#   STORAGE_ACCOUNT, STORAGE_KEY
# Optional Airflow Variables (default in parentheses):
#   azure_vm_size (Standard_B2s)
#   azure_image (Ubuntu2204)
#   azure_admin_username (azureuser)
#   pipeline_git_url (https://github.com/ChaseGrant-c/DATA-5330-Final-Project.git)
#   pipeline_git_ref (main)
# The worker needs the Azure CLI and ssh-keygen. The subnet needs outbound
# internet so the VM can clone GitHub, pip install, and reach the lake.

from __future__ import annotations

import hashlib
import logging
import os
import re
import shlex
import shutil
import subprocess
import tempfile
from dataclasses import dataclass

from airflow.sdk import Variable, get_current_context

log = logging.getLogger(__name__)

# Define layers that airflow will run
LAYERS = ("bronze", "silver", "gold")
PIPELINE_GIT_URL = "https://github.com/ChaseGrant-c/DATA-5330-Final-Project.git"


# Values read from airflow variables for a task
@dataclass(frozen=True)
class Settings:
    subscription_id: str
    tenant_id: str
    client_id: str
    client_secret: str
    resource_group: str
    location: str
    vnet_name: str
    subnet_name: str
    vm_size: str
    image: str
    admin_username: str
    storage_account: str
    storage_key: str
    git_url: str
    git_ref: str

    # hide the storage key and the Azure password
    def secrets(self) -> list[str]:
        return [self.client_secret, self.storage_key]


# Resource names for this task, this works for the same Airflow run, so a retry deletes the leftover VM instead of creating a second one
@dataclass(frozen=True)
class Names:
    vm: str
    nic: str
    ip: str
    disk: str


def run_layer(layer: str) -> None:
    # Entry for the airflow task, creating the VM, running one layer, deleting the VM
    if layer not in LAYERS:
        raise ValueError(f"layer must be one of {LAYERS}, got {layer!r}")

    # run_id ties the VM name to this airflow run
    ctx =  get_current_context()
    run_id = ctx["run_id"]
    cfg = _settings()
    names = _names(layer, run_id)

    # Private azure CLI login for this task, so two layers do not share
    workdir = tempfile.mkdtemp(prefix=f"az-{layer}-") 
    env = os.environ.copy()
    env["AZURE_CONFIG_DIR"] = workdir
    env["AZURE_CORE_OUTPUT"] = "json"
    env["AZURE_CORE_NO_COLOR"] = "1"

    pipeline_error: Exception | None = None
    try:
        # Log in, remove the VM left behind by a failure, create a new one, run the layer
        _login(cfg, env)
        _cleanup(cfg, names, env)
        _create_vm(cfg, names, env, workdir)
        _run_pipeline(cfg, names, env, layer)
        log.info("Layer %s succeeded on %s (dag run %s)", layer, names.vm, run_id)
    except Exception as exc:
        pipeline_error = exc
        raise
    finally:
        # Delete the VM even if layer script fails. If the script already failed, keep that error as the task failure and only log cleanup problems
        try:
            _cleanup(cfg, names, env)
        except Exception:
            log.exception("Cleanup failed for %s", names.vm)
            if pipeline_error is None:
                raise
        finally:
            shutil.rmtree(workdir, ignore_errors=True)


def _settings() -> Settings:
    # Read Variables, optional ones fall back to the defaults above
    return Settings(
        subscription_id=_required("azure_subscription_id"),
        tenant_id=_required("azure_tenant_id"),
        client_id=_required("azure_client_id"),
        client_secret=_required("azure_client_secret"),
        resource_group=_required("azure_resource_group"),
        location=_required("azure_location"),
        vnet_name=_required("azure_vnet_name"),
        subnet_name=_required("azure_subnet_name"),
        vm_size=_optional("azure_vm_size", "Standard_B2s"),
        image=_optional("azure_image", "Ubuntu2204"),
        admin_username=_optional("azure_admin_username", "azureuser"),
        storage_account=_required("STORAGE_ACCOUNT"),
        storage_key=_required("STORAGE_KEY"),
        git_url=_optional("pipeline_git_url", PIPELINE_GIT_URL),
        git_ref=_optional("pipeline_git_ref", "main"),
    )


def _required(name: str) -> str:
    # Fail the task immediately when a required variable is missing or blank
    value = str(Variable.get(name)).strip()
    if not value:
        raise RuntimeError(f"Airflow Variable '{name}' is empty")
    return value


def _optional(name: str, default: str) -> str:
    # Accept either Airflow 3 keyword for a default value
    try:
        value = Variable.get(name, default=default)
    except TypeError:
        value = Variable.get(name, default_var=default)
    text = str(value).strip() if value is not None else ""
    return text or default


def _names(layer: str, run_id: str) -> Names:
    digest = hashlib.sha1(run_id.encode()).hexdigest()[:8]
    vm = f"dq-{layer}-{digest}"
    return Names(vm=vm, nic=f"{vm}-nic", ip=f"{vm}-ip", disk=f"{vm}-osdisk")


def _login(cfg: Settings, env: dict) -> None:
    # Worker must have the Azure CLI
    if shutil.which("az") is None:
        raise RuntimeError("Azure CLI (az) is not installed on the Airflow worker")
    _az(
        [
            "login", "--service-principal",
            "--username", cfg.client_id,
            "--password", cfg.client_secret,
            "--tenant", cfg.tenant_id,
        ],
        env, cfg.secrets(),
    )
    _az(["account", "set", "--subscription", cfg.subscription_id], env, cfg.secrets())


def _create_vm(cfg: Settings, names: Names, env: dict, workdir: str) -> None:
    # Temporary SSH key lives in the task dir, not the worker's real ssh
    key_path = os.path.join(workdir, "id_ed25519")
    subprocess.run(
        ["ssh-keygen", "-t", "ed25519", "-f", key_path, "-N", "", "-q"],
        check=True,
    )
    group = cfg.resource_group

    # Public IP so the VM has internet for git commands
    _az(
        [
            "network", "public-ip", "create",
            "--resource-group", group, "--name", names.ip,
            "--location", cfg.location, "--sku", "Standard",
            "--allocation-method", "Static",
        ],
        env, cfg.secrets(), timeout=300,
    )

    # NIC attaches that IP on the subnet named in the Variables
    _az(
        [
            "network", "nic", "create",
            "--resource-group", group, "--name", names.nic,
            "--location", cfg.location,
            "--vnet-name", cfg.vnet_name, "--subnet", cfg.subnet_name,
            "--public-ip-address", names.ip,
        ],
        env, cfg.secrets(), timeout=300,
    )

    # VM uses the NIC above, so it does not create a second public IP.
    _az(
        [
            "vm", "create",
            "--resource-group", group, "--name", names.vm,
            "--location", cfg.location, "--size", cfg.vm_size,
            "--image", cfg.image, "--nics", names.nic,
            "--os-disk-name", names.disk,
            "--admin-username", cfg.admin_username,
            "--ssh-key-values", f"{key_path}.pub",
        ],
        env, cfg.secrets(), timeout=600,
    )


def _run_pipeline(cfg: Settings, names: Names, env: dict, layer: str) -> None:
    # Run the remote script through Azure Run
    script = _remote_script(cfg, layer)
    log.info("Running %s on %s (git %s @ %s)", layer, names.vm, cfg.git_url, cfg.git_ref)
    try:
        output = _az(
            [
                "vm", "run-command", "invoke",
                "--resource-group", cfg.resource_group, "--name", names.vm,
                "--command-id", "RunShellScript", "--scripts", script,
            ],
            env, cfg.secrets(), timeout=1800,
        )
    except RuntimeError as exc:
        # Azure sometimes returns a non-zero status for a script that printed its own exit code, prefer that exit code when it is present
        output = str(exc)
        code = _exit_code(output)
        if code is None:
            raise
        if code != 0:
            raise RuntimeError(f"{layer} exited {code}\n{output[-4000:]}") from exc
        return

    code = _exit_code(output)
    if code is None:
        raise RuntimeError(f"{layer} did not report an exit code\n{output[-4000:]}")
    if code != 0:
        raise RuntimeError(f"{layer} exited {code}\n{output[-4000:]}")



def _remote_script(cfg: Settings, layer: str) -> str:
    # Shell that runs on the VM
    # pipeline_git_ref can be a branch, a tag, or a commit, but the default is main
    url = shlex.quote(cfg.git_url)
    ref = shlex.quote(cfg.git_ref)
    account = shlex.quote(cfg.storage_account)
    key = shlex.quote(cfg.storage_key)
    script_name = shlex.quote(f"{layer}.py")
    return f"""set -euo pipefail
export DEBIAN_FRONTEND=noninteractive
sudo apt-get update -y
sudo apt-get install -y python3-pip python3-venv git
rm -rf /tmp/pipeline
git clone {url} /tmp/pipeline
git -C /tmp/pipeline checkout {ref}
python3 -m venv /tmp/venv
/tmp/venv/bin/pip install --upgrade pip
/tmp/venv/bin/pip install -r /tmp/pipeline/requirements.txt
export STORAGE_ACCOUNT={account}
export STORAGE_KEY={key}
set +e
/tmp/venv/bin/python /tmp/pipeline/pipeline/{script_name}
code=$?
echo PIPELINE_EXIT_CODE=$code
exit $code
"""



def _exit_code(output: str) -> int | None:
    # Pull PIPELINE_EXIT_CODE out of Azure
    match = re.search(r"PIPELINE_EXIT_CODE=(\d+)", output)
    if match is None:
        return None
    return int(match.group(1))


def _cleanup(cfg: Settings, names: Names, env: dict) -> None:
    # Delete in dependency order, missing resources are normal on the first try
    group = cfg.resource_group
    secrets = cfg.secrets()
    _delete(["vm", "delete", "--resource-group", group, "--name", names.vm, "--yes"], env, secrets)
    _delete(["disk", "delete", "--resource-group", group, "--name", names.disk, "--yes"], env, secrets)
    _delete(["network", "nic", "delete", "--resource-group", group, "--name", names.nic], env, secrets)
    _delete(["network", "public-ip", "delete", "--resource-group", group, "--name", names.ip], env, secrets)


def _delete(args: list[str], env: dict, secrets: list[str]) -> None:
    #not found result means that resource is already gone
    try:
        _az(args, env, secrets, timeout=600)
    except RuntimeError as exc:
        text = str(exc)
        if "NotFound" in text or "could not be found" in text:
            return
        raise


def _az(args: list[str], env: dict, secrets: list[str], timeout: int = 180) -> str:
    # Run one az command, and strip secrets from the log
    shown = " ".join(_redact(arg, secrets) for arg in args)
    if len(shown) > 500:
        shown = shown[:500] + "...[truncated]"
    log.info("az %s", shown)
    try:
        result = subprocess.run(
            ["az", *args],
            env=env,
            capture_output=True,
            text=True,
            timeout=timeout,
        )
    except subprocess.TimeoutExpired as exc:
        raise RuntimeError(f"az timed out after {timeout}s: az {args[0]}") from exc
    output = (result.stdout or "") + (result.stderr or "")
    if result.returncode != 0:
        raise RuntimeError(_redact(output, secrets)[-4000:])
    return output  


def _redact(text: str, secrets: list[str]) -> str:
    # Replace secret values with ***
    redacted = text
    for secret in secrets:
        if secret:
            redacted = redacted.replace(secret, "***")
    return redacted