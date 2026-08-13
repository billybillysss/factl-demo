# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "jupyter",
# META     "jupyter_kernel_name": "python3.12"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "cfa99b51-9102-9c9b-47eb-b9e7c8cafcb6",
# META       "default_lakehouse_name": "LH_CTL",
# META       "default_lakehouse_workspace_id": "00000000-0000-0000-0000-000000000000",
# META       "known_lakehouses": [
# META         {
# META           "id": "cfa99b51-9102-9c9b-47eb-b9e7c8cafcb6"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

%pip install dbt-fabricspark>=1.13.0

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# PARAMETERS CELL ********************

dbt_project_subpath = "controls/dbt"
dbt_profile_path = ""
dbt_select = "marts+"
profiles_yaml_text = ""

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

import importlib.util
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile


def _fabric_runtime() -> bool:
    try:
        return importlib.util.find_spec("notebookutils") is not None
    except ValueError:
        return "notebookutils" in sys.modules


def _rewrite_auth(profiles_yaml_text: str) -> str:
    if not _fabric_runtime():
        return profiles_yaml_text
    return profiles_yaml_text.replace(
        "authentication: CLI", "authentication: fabric_notebook"
    )


def _dbt_command(extra_args: list[str]) -> list[str]:
    script_name = "dbt.exe" if os.name == "nt" else "dbt"
    dbt_script = Path(sys.executable).parent / script_name
    if os.name == "nt":
        return [str(dbt_script)] + extra_args
    return [sys.executable, str(dbt_script)] + extra_args


def _default_lakehouse_mount() -> Path | None:
    try:
        import mssparkutils

        mount = mssparkutils.fs.getMountPath()
        if mount:
            return Path(str(mount))
    except Exception:
        pass
    return None


def _copy_project_from_lakehouse(relative_path: str) -> Path | None:
    try:
        import notebookutils

        source = f"Files/{str(relative_path).strip('/')}"
        if not notebookutils.fs.exists(source):
            return None
        destination = Path(tempfile.mkdtemp(prefix="dbt_project_"))
        if not notebookutils.fs.cp(source, f"file:{destination}", True):
            return None
        return destination
    except Exception:
        return None


def _resolve_project_dir(relative_path: str, profile_path: str) -> Path:
    attempted: list[str] = []
    candidates: list[Path] = [
        Path(relative_path),
        Path("/lakehouse/default/Files") / relative_path,
    ]
    if profile_path.strip() and profile_path.strip() != relative_path.strip():
        candidates.append(Path(profile_path))
        candidates.append(Path("/lakehouse/default/Files") / profile_path)

    mount = _default_lakehouse_mount()
    if mount is not None:
        candidates.append(mount / "Files" / relative_path)

    for candidate in candidates:
        attempted.append(str(candidate))
        if candidate.exists():
            return candidate

    copied = _copy_project_from_lakehouse(relative_path)
    if copied is not None:
        return copied

    detail_lines = "\n".join(f"  - {path}" for path in attempted)
    raise FileNotFoundError(
        f"dbt project path '{relative_path}' was not found in the notebook runtime.\n"
        f"Tried locations:\n{detail_lines}\n"
        "Ensure the dbt project is deployed to the control Lakehouse (LH_CTL) with "
        "`factl ... deploy ctl` and that this notebook's default lakehouse is LH_CTL "
        "(mounted at /lakehouse/default/Files)."
    )


def _load_profiles_yaml(project_dir: Path, profile_path: str) -> str:
    if profiles_yaml_text.strip():
        return profiles_yaml_text
    candidates = [project_dir / "profiles.yml"]
    if profile_path.strip():
        candidates.append(Path(profile_path) / "profiles.yml")
    for candidate in candidates:
        if candidate.is_file():
            return candidate.read_text(encoding="utf-8")
    raise ValueError(
        "profiles_yaml_text must be supplied, or profiles.yml must be deployed in the "
        "dbt project folder (controls/dbt/profiles.yml via `factl ... deploy ctl`)."
    )


project_dir = _resolve_project_dir(dbt_project_subpath, dbt_profile_path)
profiles_yaml_text = _rewrite_auth(_load_profiles_yaml(project_dir, dbt_profile_path))

with tempfile.TemporaryDirectory(prefix="dbt_profiles_") as temp_dir:
    profiles_dir = Path(temp_dir)
    (profiles_dir / "profiles.yml").write_text(profiles_yaml_text, encoding="utf-8")

    extra_args = [
        "build",
        "--project-dir",
        str(project_dir),
        "--profiles-dir",
        str(profiles_dir),
    ]
    if str(dbt_select).strip():
        extra_args += ["--select", str(dbt_select).strip()]

    completed = subprocess.run(_dbt_command(extra_args), check=False)

    result = {
        "returncode": completed.returncode,
        "project_dir": str(project_dir),
        "dbt_select": dbt_select,
    }
    print(json.dumps(result, indent=2))
    if completed.returncode != 0:
        raise RuntimeError("dbt build failed. See notebook output above for stdout/stderr.")

    try:
        notebookutils.notebook.exit(json.dumps(result))
    except NameError:
        pass


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }
