"""Automated security and RGPD compliance checks for the local deployment."""

from __future__ import annotations

import argparse
import json
from pathlib import Path
import re
import subprocess

ROOT = Path(__file__).resolve().parents[2]

SECRET_PATTERNS = {
    "private_key": re.compile(r"-----BEGIN (RSA |EC |OPENSSH )?PRIVATE KEY-----"),
    "aws_key": re.compile(r"AKIA[0-9A-Z]{16}"),
    "generic_assignment": re.compile(
        r"(?i)(password|passwd|secret|api_key|auth_token)\s*[=:]\s*['\"]?([A-Za-z0-9+/=_\-]{12,})"
    ),
}
ALLOWED_PLACEHOLDER_HINTS = ("replace-with", "local-dev-only", "change-me", "example", "xxx")
SKIP_DIRS = {".git", ".venv", "node_modules", "data", "models", "mlflow", "logs", "state", "dist"}


def check_ports_bound_locally(compose_path: Path) -> list[str]:
    issues: list[str] = []
    text = compose_path.read_text(encoding="utf-8")
    for match in re.finditer(r'-\s*"([^"]+:\d+:\d+)"', text):
        mapping = match.group(1)
        host = mapping.split(":")[0]
        if host not in {"127.0.0.1", "localhost"}:
            issues.append(f"Port non lié à 127.0.0.1 : {mapping}")
    return issues


def check_connect_auth(compose_path: Path) -> list[str]:
    issues: list[str] = []
    text = compose_path.read_text(encoding="utf-8")
    if "BasicAuthSecurityRestExtension" not in text:
        issues.append("Kafka Connect : extension Basic auth REST non configurée.")
    if "KAFKA_CONNECT_PASSWORD" not in text:
        issues.append("Kafka Connect : variable KAFKA_CONNECT_PASSWORD absente du Compose.")
    return issues


def check_env_hygiene(root: Path) -> list[str]:
    issues: list[str] = []
    gitignore = root / ".gitignore"
    ignored = gitignore.read_text(encoding="utf-8") if gitignore.is_file() else ""
    for required in (".env", "data/", "models/"):
        if required not in ignored:
            issues.append(f".gitignore ne contient pas '{required}'.")
    env_example = root / ".env.example"
    if not env_example.is_file():
        issues.append(".env.example absent.")
    else:
        for line in env_example.read_text(encoding="utf-8").splitlines():
            if "=" not in line or line.strip().startswith("#"):
                continue
            key, value = line.split("=", 1)
            key, value = key.strip(), value.strip()
            sensitive = re.search(r"(?i)(password|secret|token|key)", key)
            if sensitive and value and not any(hint in value.lower() for hint in ALLOWED_PLACEHOLDER_HINTS):
                issues.append(f".env.example contient une valeur potentiellement réelle pour {key}.")
    return issues


def check_retention(root: Path) -> list[str]:
    issues: list[str] = []
    policy = root / "docs" / "retention-policy.json"
    if not policy.is_file():
        return ["Politique de rétention absente (docs/retention-policy.json)."]
    data = json.loads(policy.read_text(encoding="utf-8"))
    for key, spec in (data.get("policies") or {}).items():
        days = spec.get("retention_days")
        if not isinstance(days, int) or days <= 0:
            issues.append(f"Politique '{key}' : retention_days doit être un entier positif.")
    if not (data.get("security") or {}).get("confirm_required"):
        issues.append("Politique de rétention : confirmation explicite non requise.")
    return issues


def check_gps_minimization(root: Path) -> list[str]:
    issues: list[str] = []
    telemetry = (root / "backend" / "telemetry.py").read_text(encoding="utf-8")
    for col in ("gpsLong", "gpsLat", "gpsQuality"):
        if col not in telemetry:
            issues.append(f"Colonne GPS '{col}' non exclue dans backend/telemetry.py.")
    return issues


def check_api_auth(root: Path) -> list[str]:
    issues: list[str] = []
    main = (root / "backend" / "api" / "main.py").read_text(encoding="utf-8")
    if "API_AUTH_TOKEN" not in main:
        issues.append("Middleware d'authentification API optionnelle absent.")
    if "/api/health" not in main or "/metrics" not in main:
        issues.append("Routes publiques health/metrics non déclarées.")
    return issues


def scan_secrets(root: Path) -> list[str]:
    findings: list[str] = []
    for path in root.rglob("*"):
        if not path.is_file() or path.suffix.lower() not in {".py", ".yml", ".yaml", ".json", ".env", ".md", ".js", ".jsx", ".conf", ".properties"}:
            continue
        if any(part in SKIP_DIRS for part in path.parts) or path.name == ".env":
            continue
        if path.name in {"compliance_check.py", "test_governance.py", "package-lock.json", "package.json"}:
            continue
        try:
            content = path.read_text(encoding="utf-8", errors="ignore")
        except OSError:
            continue
        for name, pattern in SECRET_PATTERNS.items():
            for match in pattern.finditer(content):
                value = match.group(match.lastindex or 0)
                if any(hint in value.lower() for hint in ALLOWED_PLACEHOLDER_HINTS):
                    continue
                findings.append(f"{path.relative_to(root)}: motif {name} détecté")
                break
    return findings


def git_tracked_secrets(root: Path) -> list[str]:
    """Report if .env or data files are tracked in git (best effort)."""
    try:
        output = subprocess.run(
            ["git", "ls-files", ".env", "data", "models"],
            cwd=root, capture_output=True, text=True, timeout=15, check=False,
        )
    except (OSError, subprocess.SubprocessError):
        return []
    tracked = [
        line for line in output.stdout.splitlines()
        if line.strip()
        and not line.strip().endswith(".gitkeep")
        and line.strip() != "data/analytics/gold_bi.db"
    ]
    return [f"Fichier suivi par Git alors qu'il devrait être ignoré : {item}" for item in tracked]


def run_checks(root: Path = ROOT) -> dict:
    compose = root / "docker-compose.yml"
    checks = {
        "ports_local": check_ports_bound_locally(compose) if compose.is_file() else ["docker-compose.yml absent"],
        "kafka_connect_auth": check_connect_auth(compose) if compose.is_file() else ["docker-compose.yml absent"],
        "env_hygiene": check_env_hygiene(root),
        "retention": check_retention(root),
        "gps_minimization": check_gps_minimization(root),
        "api_auth": check_api_auth(root),
        "secret_scan": scan_secrets(root),
        "git_tracking": git_tracked_secrets(root),
    }
    failures = {name: issues for name, issues in checks.items() if issues}
    return {
        "compliant": not failures,
        "checks": checks,
        "failures": failures,
        "note": "Contrôles techniques locaux; ne remplace pas une validation juridique RGPD.",
    }


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Run security and RGPD compliance checks.")
    parser.add_argument("--root", default=str(ROOT))
    parser.add_argument("--strict", action="store_true", help="Exit 1 if any check fails")
    args = parser.parse_args(argv)
    report = run_checks(Path(args.root))
    print(json.dumps(report, indent=2, ensure_ascii=False))
    if args.strict and not report["compliant"]:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
