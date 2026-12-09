"""Create a portable source/data backup without local runtimes or caches."""
from pathlib import Path
import hashlib
import json
import zipfile

ROOT=Path(__file__).resolve().parents[1]
EXCLUDE={'.venv','.runtime','.git','.pytest_cache','__pycache__','artifacts'}

def package():
    output=ROOT/'artifacts'
    output.mkdir(exist_ok=True)
    archive=output/'taxi-observatory-project.zip'
    files=[]
    for path in ROOT.rglob('*'):
        relative=path.relative_to(ROOT)
        if any(part in EXCLUDE for part in relative.parts) or not path.is_file():
            continue
        if relative.parts[:2] in {('data','processed'),('data','processed_multi'),('data','probe_mart')}:
            continue
        if relative.parts[:2] == ('data','raw') and path.name.startswith('yellow_tripdata_') and path.name != 'yellow_tripdata_2024-01.parquet':
            continue
        if path.name in {'taxi_multi.duckdb','taxi_multi.build.duckdb','pipeline.zip'}:
            continue
        if path.suffix in {'.pyc','.partial','.tmp','.wal'}:
            continue
        files.append(path)
    with zipfile.ZipFile(archive,'w',compression=zipfile.ZIP_DEFLATED,compresslevel=5) as out:
        for path in sorted(files):
            out.write(path,Path('taxi-observatory')/path.relative_to(ROOT))
    with zipfile.ZipFile(archive) as check:
        assert check.testzip() is None
        assert 'taxi-observatory/data/taxi.duckdb' in check.namelist()
        assert 'taxi-observatory/README.md' in check.namelist()
    digest=hashlib.sha256(archive.read_bytes()).hexdigest()
    (output/'SHA256SUMS.txt').write_text(f'{digest}  {archive.name}\n',encoding='utf-8')
    print(json.dumps({'archive':str(archive),'bytes':archive.stat().st_size,'files':len(files),'sha256':digest},indent=2))

if __name__=='__main__':
    package()
