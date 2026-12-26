"""Build each runtime once, then run isolated Compose suites on a local Linux Docker host."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import secrets
import shutil
import subprocess
import sys
import tempfile
import time

ROOT = Path(__file__).resolve().parents[1]
SUITES = ("faults", "strict03", "review_dagster", "review_p1_live", "dispatch", "trial", "daily")
PY = [sys.executable, "-u"]


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--suites", nargs="+", choices=SUITES, default=SUITES)
    cli.add_argument("--jobs", type=int, choices=(1, 2), default=2)
    cli.add_argument("--out", type=Path, help="new directory for results (default: unique temp dir)")
    cli.add_argument("--reuse", action="store_true", help="explicitly reuse existing :local images")
    args = cli.parse_args()
    if len(set(args.suites)) != len(args.suites):
        cli.error("each suite may run only once per invocation")
    if args.out:
        out = args.out.resolve()
        out.mkdir(parents=True, exist_ok=False)
    else:
        out = Path(tempfile.mkdtemp(prefix="ads-review-")).resolve()
    print(f"Evidence: {out}", flush=True)
    tag = "review-" + secrets.token_hex(8)
    images = {app: f"ads-{app}:{tag}" for app in ("studio", "dagster")}

    def run(name, commands, cwd, env=None):
        start = time.monotonic()
        print(f"START {name}", flush=True)
        with (out / f"{name}.log").open("wb") as log:
            for cmd in commands:
                rc = subprocess.run(cmd, cwd=cwd, env=env, stdout=log, stderr=subprocess.STDOUT).returncode
                if rc:
                    break
        duration = round(time.monotonic() - start, 2)
        print(f"{'FAIL' if rc else 'PASS'} {name} ({duration}s)", flush=True)
        return name, {"exit": rc, "seconds": duration}

    def build(app):
        context = "." if app == "studio" else "dagster"
        cmd = (["docker", "image", "tag", f"ads-{app}:local", images[app]] if args.reuse
               else ["docker", "build", "-t", images[app], context])
        return run("image-" + app, [cmd], ROOT)

    def suite(name):
        scripts = Path("scripts/dagster_review")
        commands = [PY + [scripts / f"{name}.py"]]
        env = None
        if name == "strict03":
            env = dict(os.environ, TMPDIR=str(out))
            commands = [["bash", scripts / "strict03.sh"]]
        elif name == "faults":
            env = os.environ.copy()
            if env.get("ADS_UI_CAPTURE"):
                env["ADS_UI_CAPTURE"] = str(Path(env["ADS_UI_CAPTURE"]).resolve())
            else:
                capture = workspace / scripts / "capture_ui.py"
                capture.chmod(0o700)
                env["ADS_UI_CAPTURE"] = str(capture)
            commands[0].append(out / "faults")
            commands.append(PY + [scripts / "check_06.py", out / "faults/faults.csv"])
        return run(name, commands, workspace, env=env)

    report = {"reuse": args.reuse, "suites": list(args.suites), "results": {}}
    try:
        with ThreadPoolExecutor(max_workers=args.jobs) as pool:
            report["results"].update(pool.map(build, images))
            if any(item["exit"] for item in report["results"].values()):
                return 1
            report["images"] = {
                app: subprocess.check_output(
                    ["docker", "image", "inspect", "--format", "{{.Id}}", ref], text=True
                ).strip() for app, ref in images.items()
            }
            with tempfile.TemporaryDirectory(prefix="ads-fixtures-") as tmp:
                workspace = Path(tmp)
                # The fixtures compute paths from cwd or strict03.sh. Keep both in the
                # same isolated tree so parallel builds cannot replace their images.
                compose = (ROOT / "docker-compose.yml").read_text(encoding="utf-8-sig")
                for app, ref in images.items():
                    old = f"image: ads-{app}:local"
                    if old not in compose:
                        raise ValueError(f"Unexpected Compose template: missing {old}")
                    compose = compose.replace(old, f"image: {ref}")
                (workspace / "docker-compose.yml").write_text(compose, encoding="utf-8")
                (workspace / "dagster").mkdir()
                shutil.copy(ROOT / "dagster/factory.py", workspace / "dagster")
                scripts = Path("scripts/dagster_review")
                shutil.copytree(ROOT / scripts, workspace / scripts,
                                ignore=shutil.ignore_patterns("__pycache__"))
                report["results"].update(pool.map(suite, args.suites))
    finally:
        (out / "summary.json").write_text(json.dumps(report, indent=2), encoding="utf-8")
        # Remove only the private tags. Never prune shared layers or named volumes.
        subprocess.run(["docker", "image", "rm", *images.values()], stdout=subprocess.DEVNULL)
    return int(any(item["exit"] for item in report["results"].values()))


if __name__ == "__main__":
    sys.exit(main())
