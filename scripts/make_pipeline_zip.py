"""Package Python modules for YARN cluster-mode driver/executor imports."""
from pathlib import Path
import zipfile

root = Path(__file__).resolve().parents[1]
target = root / "data/pipeline.zip"
with zipfile.ZipFile(target, "w", compression=zipfile.ZIP_DEFLATED) as archive:
    for path in sorted((root / "pipeline").glob("*.py")):
        archive.write(path, path.relative_to(root))
print(target)
