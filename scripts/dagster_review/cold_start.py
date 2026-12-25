"""Repeat the original empty-volume suite. Run only on a dedicated local test Docker host."""
import argparse, subprocess, sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

def main():
    cli=argparse.ArgumentParser()
    cli.add_argument("out",type=Path)
    cli.add_argument("--serial",type=int,default=5)
    cli.add_argument("--pairs",type=int,default=3)
    args=cli.parse_args()
    if min(args.serial,args.pairs)<1:
        cli.error("both serial and parallel coverage required")
    if not Path("docker-compose.yml").is_file():
        cli.error("run from repository root")
    args.out.mkdir(parents=True,exist_ok=False)
    def run(name):
        log=args.out/(name+".log")
        with log.open("wb") as f:
            ret=subprocess.run([sys.executable,"-u",str(Path(__file__).with_name("review_dagster.py"))],stdout=f,stderr=subprocess.STDOUT)
        lines=log.read_text(encoding="utf8",errors="replace").splitlines()
        proj=next((s.split()[-1] for s in lines if s.startswith("ISOLATED PROJECT ")),"?")
        ids={s.split()[1] for s in lines if s.startswith("PASS D")}
        ok=(ret.returncode==0 and proj!="?" and "FAILED: []" in lines and
            ids=={f"D{i}" for i in range(1,9)} and any(s.startswith("RELEASE ") for s in lines))
        return name,proj,ret.returncode,ok
    projects=set()
    failed=False
    def record(result):
        nonlocal failed
        name,proj,code,ok=result
        ok=ok and proj not in projects
        projects.add(proj)
        failed |= not ok
        line=f"{name} {proj} exit={code} {'PASS' if ok else 'FAIL'}"
        print(line,flush=True)
        with (args.out/"summary.txt").open("a",encoding="utf8") as f:
            print(line,file=f)
    for i in range(args.serial):
        record(run(f"serial-{i+1}"))
    with ThreadPoolExecutor(max_workers=2) as pool:
        for i in range(args.pairs):
            for result in pool.map(run,[f"pair-{i+1}-a",f"pair-{i+1}-b"]):
                record(result)
    return int(failed)
if __name__=="__main__":
    sys.exit(main())
