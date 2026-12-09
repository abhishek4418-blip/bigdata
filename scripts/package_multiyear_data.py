"""Create three restorable yearly data archives after a passed YARN audit."""
from pathlib import Path
import hashlib
import json
import zipfile

ROOT = Path(__file__).resolve().parents[1]
DATA = ROOT / "data"
OUTPUT = ROOT / "artifacts"


def digest(path: Path) -> str:
    sha = hashlib.sha256()
    with path.open("rb") as source:
        while chunk := source.read(4 * 1024 * 1024):
            sha.update(chunk)
    return sha.hexdigest()


def package():
    audit = json.loads((DATA / "cluster_audit_multi.json").read_text(encoding="utf-8"))
    report = json.loads((DATA / "build_report_multi.json").read_text(encoding="utf-8"))
    if audit["status"] != "passed" or report["months"] != 33:
        raise ValueError("Complete 33-month audit is required before packaging")
    processed = ROOT / report["processed_dir"]
    if not processed.is_dir():
        raise FileNotFoundError(processed)
    OUTPUT.mkdir(exist_ok=True)
    checksums = []
    for year in (2024, 2025, 2026):
        files = sorted((DATA / "raw").glob(f"yellow_tripdata_{year}-*.parquet"))
        months = sorted(processed.glob(f"{year}-*"))
        expected = 9 if year == 2026 else 12
        if len(files) != expected or len(months) != expected:
            raise ValueError(f"Incomplete {year} raw or processed months")
        members = files + [file for month in months for file in month.rglob("*") if file.is_file()]
        if year == 2026:
            members += [DATA / name for name in ("taxi_multi.duckdb", "build_report_multi.json", "cluster_audit_multi.json", "raw/manifest-multi.json")]
            evidence = ROOT / audit["evidence_log"]
            members.append(evidence)
        archive = OUTPUT / f"taxi-observatory-data-{year}.zip"
        with zipfile.ZipFile(archive,"w",allowZip64=True) as output:
            for file in members:
                compression = zipfile.ZIP_STORED if file.suffix in {".parquet",".duckdb"} else zipfile.ZIP_DEFLATED
                output.write(file,Path("taxi-observatory") / file.relative_to(ROOT),compress_type=compression)
        with zipfile.ZipFile(archive) as check:
            if len(check.namelist()) != len(members):
                raise ValueError(f"Archive item count mismatch: {archive}")
        sha = digest(archive)
        checksums.append(f"{sha}  {archive.name}")
        print(json.dumps({"year":year,"archive":str(archive),"bytes":archive.stat().st_size,"files":len(members),"sha256":sha}),flush=True)
    (OUTPUT / "SHA256SUMS-multiyear.txt").write_text("\n".join(checksums)+"\n",encoding="utf-8")


if __name__ == "__main__":
    package()
