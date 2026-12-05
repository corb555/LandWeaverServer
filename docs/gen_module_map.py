"""Generate a compact MkDocs module map from Python source using Griffe.

The generator is intentionally project-agnostic. It derives the package name
from ``pyproject.toml`` by default and can be overridden with environment
variables.

Environment variables:
    MODULE_MAP_PACKAGE:
        Import/package name to inspect. If omitted, derive it from
        ``[project].name`` in ``pyproject.toml``.
    MODULE_MAP_SOURCE_ROOT:
        Directory Griffe should search for the package. Defaults to ".".
    MODULE_MAP_OUTPUT:
        Virtual MkDocs output path. Defaults to "module_map.md".
    MODULE_MAP_INCLUDE_PRIVATE:
        Set to "1", "true", or "yes" to include private modules/classes/functions.

Typical MkDocs configuration:

    plugins:
      - search
      - gen-files:
          scripts:
            - docs/gen_module_map.py
      - mkdocstrings:
          default_handler: python

Dependencies:
    griffe
    mkdocs-gen-files
"""

from __future__ import annotations

from collections import defaultdict
import os
from pathlib import Path
import re
import tomllib
from typing import Any, Iterable

import griffe
import mkdocs_gen_files

PROJECT_FILE = Path("pyproject.toml")
DEFAULT_OUTPUT = "module_map.md"


def _env_flag(name: str, default: bool = False) -> bool:
    """Return a boolean environment setting."""
    value = os.environ.get(name)
    if value is None:
        return default
    return value.strip().lower() in {"1", "true", "yes", "on"}


def _normalize_distribution_name(name: str) -> str:
    """Convert a distribution name into the most likely import-package name."""
    return re.sub(r"[-.]+", "_", name).lower()


def _package_name_from_pyproject(pyproject_path: Path = PROJECT_FILE) -> str:
    """Derive the package name from ``[project].name`` in pyproject.toml."""
    if not pyproject_path.is_file():
        raise RuntimeError(f"'{pyproject_path}' was not found.  Could not determine package name. "
                           "Set MODULE_MAP_PACKAGE explicitly.")

    with pyproject_path.open("rb") as stream:
        document = tomllib.load(stream)

    project = document.get("project")
    if not isinstance(project, dict):
        raise RuntimeError(
            "Could not determine package name: pyproject.toml has no [project] table. "
            "Set MODULE_MAP_PACKAGE explicitly.")

    project_name = project.get("name")
    if not isinstance(project_name, str) or not project_name.strip():
        raise RuntimeError("Could not determine package name: [project].name is missing. "
                           "Set MODULE_MAP_PACKAGE explicitly.")

    return _normalize_distribution_name(project_name.strip())


def _docstring_text(obj: Any) -> str:
    """Return an object's complete docstring text."""
    docstring = getattr(obj, "docstring", None)
    if docstring is None:
        return ""

    return (getattr(docstring, "value", "") or "").strip()


def _doc_summary(obj: Any) -> str:
    """Return the first paragraph of an object's docstring."""
    value = _docstring_text(obj)
    if not value:
        return ""

    paragraphs = re.split(r"\n\s*\n", value, maxsplit=1)
    return " ".join(line.strip() for line in paragraphs[0].splitlines()).strip()


def _owned_objects(
        module: Any, objects: dict[str, Any], include_private: bool, ) -> list[tuple[str, Any]]:
    """Return source-ordered objects defined directly in a module.

    Griffe may expose imported aliases through ``module.classes`` and
    ``module.functions``. Those are dependencies, not objects owned by the
    current module, so aliases are excluded.
    """
    members: list[tuple[int, str, Any]] = []

    for name, obj in objects.items():
        if not include_private and name.startswith("_"):
            continue
        if getattr(obj, "is_alias", False):
            continue

        parent = getattr(obj, "parent", None)
        if getattr(parent, "path", None) != getattr(module, "path", None):
            continue

        lineno = getattr(obj, "lineno", None)
        members.append((lineno if lineno is not None else 10 ** 12, name, obj))

    members.sort(key=lambda item: (item[0], item[1].lower()))
    return [(name, obj) for _lineno, name, obj in members]


def _camel_case_module_name(module: Any) -> str:
    """Return the CamelCase class name implied by a module filename."""
    module_name = str(module.path).rsplit(".", 1)[-1]
    return "".join(part.capitalize() for part in module_name.split("_") if part)


def _module_summary(
        module: Any, classes: list[tuple[str, Any]], functions: list[tuple[str, Any]], ) -> tuple[
    str, str]:
    """Return documentation text and where it came from.

    Preference order:
    1. Complete module docstring, preserving its Markdown and paragraphs.
    2. First-paragraph summary from a class matching the CamelCase module filename.
    3. First-paragraph summary from the first documented public class.
    4. First-paragraph summary from the first documented public function.
    """
    module_docstring = _docstring_text(module)
    if module_docstring:
        return module_docstring, "module"

    preferred_class_name = _camel_case_module_name(module)
    for name, obj in classes:
        if name == preferred_class_name:
            summary = _doc_summary(obj)
            if summary:
                return summary, "class"

    for _name, obj in classes:
        summary = _doc_summary(obj)
        if summary:
            return summary, "class"

    for _name, obj in functions:
        summary = _doc_summary(obj)
        if summary:
            return summary, "function"

    return "", "missing"


def _walk_modules(root_module: Any) -> list[Any]:
    """Return all descendant modules beneath a loaded package."""
    found: list[Any] = []

    def walk(module: Any) -> None:
        for child in getattr(module, "modules", {}).values():
            found.append(child)
            walk(child)

    walk(root_module)
    return found


def _module_paths(modules: Iterable[Any]) -> set[str]:
    """Return all dotted module paths represented by the loaded package."""
    return {str(module.path) for module in modules if getattr(module, "path", None)}


def _target_module(target: str, known_modules: set[str]) -> str | None:
    """Resolve an imported object path to the longest matching loaded module."""
    candidates = [module_path for module_path in known_modules if
        target == module_path or target.startswith(module_path + ".")]
    return max(candidates, key=len) if candidates else None


def _internal_dependencies(
        module: Any, package_name: str, known_modules: set[str], ) -> list[str]:
    """Return package-internal module dependencies derived by Griffe."""
    dependencies: set[str] = set()

    for target in getattr(module, "imports", {}).values():
        if not isinstance(target, str):
            continue
        if target != package_name and not target.startswith(package_name + "."):
            continue

        dependency = _target_module(target, known_modules)
        if dependency and dependency != module.path:
            dependencies.add(dependency)

    return sorted(dependencies)


def _group_name(module_path: str, package_name: str) -> str:
    """Return the first package component below the top-level package."""
    relative = module_path.removeprefix(package_name).lstrip(".")
    if not relative:
        return "(package root)"
    parts = relative.split(".")
    return parts[0] if len(parts) > 1 else "(package root)"


def _module_source_path(module: Any) -> str:
    """Return a readable source path when Griffe has one."""
    try:
        path = module.relative_filepath
    except (AttributeError, ValueError):
        return ""
    return str(path)


def _render_module(
        module: Any, package_name: str, known_modules: set[str], include_private: bool, ) -> list[
    str]:
    """Render one module entry as Markdown."""
    module_path = str(module.path)

    class_objects = _owned_objects(module, getattr(module, "classes", {}), include_private)
    function_objects = _owned_objects(module, getattr(module, "functions", {}), include_private)

    classes = [name for name, _obj in class_objects]
    functions = [name for name, _obj in function_objects]
    summary, summary_source = _module_summary(module, class_objects, function_objects)
    dependencies = _internal_dependencies(module, package_name, known_modules)
    source_path = _module_source_path(module)

    lines = [f"### `{module_path}`", ""]

    if summary:
        lines.extend([summary, ""])
        if summary_source != "module":
            lines.extend([f"*Summary derived from a documented public {summary_source}.*", "", ])
    else:
        lines.extend(["*No documentation summary available.*", ""])

    if source_path:
        lines.extend([f"**Source:** `{source_path}`", ""])

    if classes:
        lines.extend(["**Classes:** " + ", ".join(f"`{name}`" for name in classes), "", ])

    if functions:
        lines.extend(["**Functions:** " + ", ".join(f"`{name}`" for name in functions), "", ])

    if dependencies:
        lines.extend(
            ["**Internal dependencies:** " + ", ".join(f"`{name}`" for name in dependencies), "", ])

    return lines


def build_module_map(
        package_name: str, *, source_root: Path, include_private: bool = False, ) -> str:
    """Load a package with Griffe and return a generated Markdown module map."""
    package = griffe.load(package_name, search_paths=[source_root], submodules=True,
        allow_inspection=False, resolve_aliases=False, )

    modules = [module for module in _walk_modules(package) if
        not getattr(module, "is_package", False)]

    if not include_private:
        modules = [module for module in modules if
            not any(part.startswith("_") for part in str(module.path).split(".")[1:])]

    modules.sort(key=lambda module: str(module.path))
    known_modules = _module_paths([package, *modules])

    grouped: dict[str, list[Any]] = defaultdict(list)
    for module in modules:
        grouped[_group_name(str(module.path), package_name)].append(module)

    lines = ["# Module Map", "", ("V1.3 - Generated from Python source. "
                                  "Complete module docstrings are included when available. "
                                  "Otherwise, the summary comes from the class matching the "
                                  "CamelCase "
                                  "module filename, then the first documented public class or "
                                  "function. "
                                  "Classes, functions, and internal dependencies are derived from "
                                  "source."),
        "", ]

    for group_name in sorted(grouped, key=lambda name: (name == "(package root)", name.lower())):
        lines.extend([f"## {group_name}", ""])

        for module in grouped[group_name]:
            lines.extend(_render_module(module, package_name, known_modules, include_private, ))

    return "\n".join(lines).rstrip() + "\n"


def main() -> None:
    """Generate the virtual MkDocs module-map page."""
    package_name = os.environ.get("MODULE_MAP_PACKAGE") or _package_name_from_pyproject()
    source_root = Path(os.environ.get("MODULE_MAP_SOURCE_ROOT", ".")).resolve()
    output_path = os.environ.get("MODULE_MAP_OUTPUT", DEFAULT_OUTPUT)
    include_private = _env_flag("MODULE_MAP_INCLUDE_PRIVATE")

    markdown = build_module_map(package_name, source_root=source_root,
        include_private=include_private, )

    with mkdocs_gen_files.open(output_path, "w") as output:
        output.write(markdown)


main()
