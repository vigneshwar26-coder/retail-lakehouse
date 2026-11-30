"""Remove the invisible UTF-8 BOM that Windows PowerShell 5.1 adds to files.

Run from the project folder:  python tools/strip_bom.py
"""
from pathlib import Path

BOM = b"\xef\xbb\xbf"
SKIP = {"venv", ".git", "raw_data", "dbt_packages", "target", "logs", "warehouse", "minio_data"}
EXTENSIONS = {".py", ".sql", ".yml", ".yaml", ".md", ".txt", ".ps1", ".toml", ".cfg", ".json", ""}

fixed = 0
for path in Path(".").rglob("*"):
    if not path.is_file() or SKIP & set(path.parts):
        continue
    if path.suffix.lower() not in EXTENSIONS and path.name not in {"Dockerfile", ".gitignore", ".gitattributes", ".env.example"}:
        continue
    data = path.read_bytes()
    if data.startswith(BOM):
        path.write_bytes(data[len(BOM):])
        print("fixed", path)
        fixed += 1
print(f"Done. {fixed} file(s) cleaned.")
