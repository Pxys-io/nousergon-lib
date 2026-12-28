"""Files that a program on the host reads, checked by that program before they merge: nginx for a host's sites, cloud-init
for its first boot. `host_deploy check-repository` calls it for the files its settings name.

A site may name what only its host has. The certificates, log files and ports below 1024 that it names are replaced by ones
that the check makes, and files that it includes count as empty: name those of the repository in the settings instead.
"""

from __future__ import annotations

import os
import re
import shutil
from collections.abc import Callable, Iterable, Mapping, Sequence
from pathlib import Path

from nousergon_lib.host_release import Refused, template

__all__ = ["check_first_boot", "check_sites", "missing_program", "pinged_checks"]

Run = Callable[[Sequence[str]], str]
_CERTIFICATE = r"\w*ssl_\w*certificate(?:_key)?"
_PATHS = ("client_body", "proxy", "fastcgi", "uwsgi", "scgi")
#: The setting by which a unit of a kind names what it starts, when that is not the service of its own name.
_STARTS = {".timer": "Unit", ".path": "Unit", ".socket": "Service"}


def missing_program(name: str) -> bool:
    """Whether a program is missing here. In CI that is an error, because the check would pass without looking."""
    if shutil.which(name):
        return False
    if os.environ.get("CI"):
        raise Refused(f"{name} is not installed, so the files it reads cannot be checked")
    print(f"::warning::{name} is not installed here, so CI checks the files it reads")
    return True


def check_sites(files: Sequence[Path], scratch: Path, run: Run) -> None:
    """Load all sites into one nginx, in the given order, as their host does. A refusal names the file and the line."""
    if not files or missing_program("nginx"):
        return
    pem, log = scratch / "certificate.pem", scratch / "site.log"
    request = "openssl req -x509 -newkey rsa:2048 -nodes -subj /CN=check"
    _ = run([*request.split(), "-keyout", str(pem), "-out", f"{pem}.crt"])
    _ = pem.write_text(pem.read_text() + Path(f"{pem}.crt").read_text())
    lines = [f"{path}_temp_path {scratch / path};" for path in _PATHS]
    for number, file in enumerate(files):
        # Only the path is replaced, never what follows it: a missing `;` must still be refused.
        text = file.read_text(encoding="utf-8")
        for directive, own in ((r"include", "/dev/null"), (_CERTIFICATE, pem), (r"(?:access|error)_log", log)):
            text = re.sub(rf"\b({directive}\s+)/[^\s;]*", rf"\g<1>{own}", text)
        text = re.sub(
            r"(\blisten\s+(?:[^\s;]*:)?)(\d{1,3})(?=[\s;])", lambda port: f"{port[1]}{int(port[2]) + 20000}", text
        )
        copy = scratch / "+".join((str(number), *file.parts[-2:]))
        _ = copy.write_text(text, encoding="utf-8")
        lines.append(f"include {copy};")
    main = scratch / "nginx.conf"
    _ = main.write_text(
        f"pid {scratch / 'nginx.pid'};\nevents {{}}\nhttp {{\n" + "\n".join(lines) + "\n}\n", encoding="utf-8"
    )
    _ = run(["nginx", "-t", "-q", "-e", str(log), "-c", str(main)])


def check_first_boot(files: Sequence[Path], scratch: Path, run: Run) -> None:
    """Check cloud-config files against cloud-init's schema. In an OpenTofu template, `x` stands for every `${...}`."""
    if not files or missing_program("cloud-init"):
        return
    for number, file in enumerate(files):
        copy = scratch / f"first-boot-{number}.yaml"
        _ = copy.write_text(re.sub(r"(?<!\$)\$\{[^}]*\}", "x", file.read_text(encoding="utf-8")), encoding="utf-8")
        if "Valid" not in run(["cloud-init", "schema", "--config-file", str(copy)]):  # it exits 0 without jsonschema
            raise Refused(f"cloud-init did not check {file.name}")


def _joined(lines: Sequence[str]) -> list[str]:
    """The lines as systemd reads them: one that ends in an odd number of backslashes goes on in the next."""
    joined: list[str] = []
    begun = ""
    for line in lines:
        if (len(line) - len(line.rstrip("\\"))) % 2:
            begun += line[:-1] + " "
        else:
            joined.append(begun + line)
            begun = ""
    return [*joined, begun] if begun else joined


def _directive(lines: Sequence[str], name: str) -> list[str]:
    found: list[str] = []
    for line in _joined(lines):
        key, separator, value = line.strip().partition("=")
        if separator and key.strip() == name:
            found.extend(value.split())
    return found


def _stem(unit: str) -> str:
    stem, dot, _ = unit.rpartition(".")
    return stem if dot else unit


def _template_prefix(unit: str) -> str | None:
    stem = _stem(unit)
    prefix, separator, instance = stem.partition("@")
    return prefix if separator and not instance else None


def _instance_of(candidate: str, prefix: str) -> str | None:
    before, separator, instance = _stem(candidate).partition("@")
    return instance if separator and before == prefix and instance else None


def _expand(target: str, origin: str, instance: str) -> str:
    stem = _stem(origin)
    prefix = stem.partition("@")[0] if "@" in stem else stem
    pieces: list[str] = []
    at = 0
    while at < len(target):
        if target[at] != "%":
            pieces.append(target[at])
            at += 1
            continue
        if at + 1 == len(target):
            raise ValueError(f"{origin}: unsupported percent specifier %")
        kind = target[at + 1]
        if kind == "%":
            pieces.append("%")
        elif kind == "N":
            pieces.append(stem)
        elif kind == "i":
            pieces.append(instance)
        elif kind == "p":
            pieces.append(prefix)
        else:
            raise ValueError(f"{origin}: unsupported percent specifier %{kind}")
        at += 2
    return "".join(pieces)


def _validate_specifiers(target: str, origin: str) -> None:
    at = 0
    while at < len(target):
        if target[at] != "%":
            at += 1
            continue
        if at + 1 == len(target) or target[at + 1] not in "%Nip":
            kind = "" if at + 1 == len(target) else target[at + 1]
            raise ValueError(f"{origin}: unsupported percent specifier %{kind}")
        at += 2


def _started(units: Mapping[str, Sequence[str]], enabled: Sequence[str]) -> list[str]:
    """The enabled units, the unit files that are no templates, and what the timers, paths and sockets among them start."""
    for unit, lines in units.items():  # also of a template that nothing enables
        if setting := _STARTS.get(Path(unit).suffix):
            for value in _directive(lines, setting):
                _validate_specifiers(value, unit)
    names = dict.fromkeys([*enabled, *(unit for unit in units if _template_prefix(unit) is None)])
    started = list(names)
    pending = list(names)
    seen = set(names)
    while pending:
        name = pending.pop(0)
        if setting := _STARTS.get(Path(name).suffix):
            values = _directive(units.get(name, units.get(template(name), ())), setting)
            instance = _stem(name).partition("@")[2]
            for target in [_expand(value, name, instance) for value in values] or [f"{_stem(name)}.service"]:
                if target not in seen:
                    seen.add(target)
                    started.append(target)
                    pending.append(target)
    for unit, lines in units.items():  # a template timer, path or socket that no enabled instance names
        if (prefix := _template_prefix(unit)) is None:
            continue
        suffix = unit[len(_stem(unit)) :]
        if any(name.endswith(suffix) and _instance_of(name, prefix) is not None for name in seen):
            continue
        if setting := _STARTS.get(Path(unit).suffix):
            for value in _directive(lines, setting):
                target = _expand(value, unit, "")
                if target not in seen:
                    seen.add(target)
                    started.append(target)
    return started


def pinged_checks(units: Mapping[str, Sequence[str]], enabled: Iterable[str]) -> dict[str, set[str]]:
    """The healthcheck slugs each unit file pings through `OnSuccess=`, by originating unit file."""
    started = _started(units, list(enabled))
    found: dict[str, set[str]] = {}
    for unit, lines in units.items():
        targets = _directive(lines, "OnSuccess")
        if not targets:
            continue
        prefix = _template_prefix(unit)
        origins: list[tuple[str, str]] = []
        if prefix is not None:
            suffix = unit[len(_stem(unit)) :]
            instances = {
                instance
                for name in started
                if name.endswith(suffix) and (instance := _instance_of(name, prefix)) is not None
            }
            origins.extend((f"{prefix}@{instance}{suffix}", instance) for instance in sorted(instances))
        else:
            stem = _stem(unit)
            instance = stem.partition("@")[2] if "@" in stem else ""
            origins.append((unit, instance))
        for origin, _ in origins or [(unit, "")]:
            for target in targets:
                _validate_specifiers(target, origin)
        for origin, instance in origins:
            for target in targets:
                expanded = _expand(target, origin, instance)
                match = re.fullmatch(r"healthchecks-ok@(.+)\.service", expanded)
                if match:
                    found.setdefault(unit, set()).add(match[1])
    return found
