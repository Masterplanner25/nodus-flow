"""#10: every optional extra (other than [dev]) installs something the package
imports, so an extra never adds a dependency that changes nothing."""
import ast
import pathlib
import re
import tomllib

ROOT = pathlib.Path(__file__).resolve().parents[1]


def _imported_top_level_modules():
    names = set()
    for path in (ROOT / "nodus_flow").glob("*.py"):
        for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
            if isinstance(node, ast.Import):
                names.update(a.name.split(".")[0] for a in node.names)
            elif isinstance(node, ast.ImportFrom) and node.level == 0 and node.module:
                names.add(node.module.split(".")[0])
    return names


def test_every_extra_is_imported_by_the_package():
    extras = tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))[
        "project"].get("optional-dependencies", {})
    imported = _imported_top_level_modules()
    unused = [
        f"[{extra}] {dist}"
        for extra, reqs in extras.items() if extra != "dev"
        for dist in (re.split(r"[<>=!~\[; ]", r, maxsplit=1)[0] for r in reqs)
        if dist.replace("-", "_").lower() not in imported
    ]
    # Through 0.2.0: ['[persistence] sqlalchemy'].
    assert unused == []
