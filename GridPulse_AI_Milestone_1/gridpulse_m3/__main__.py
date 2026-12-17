from __future__ import annotations
import argparse,sys
from pathlib import Path

def main():
    p=argparse.ArgumentParser(description="GridPulse M3 streaming pipeline")
    s=p.add_subparsers(dest="command",required=True)
    for cmd in ("provision","archive","views"):
        q=s.add_parser(cmd)
        if cmd=="archive":q.add_argument("--restore")
    for cmd in ("bootstrap","submit","writer","fixture","verify","restart-taskmanager","status","cancel"):
        q=s.add_parser(cmd);q.add_argument("--run-dir",required=True)
        if cmd=="bootstrap":q.add_argument("--timeout",type=int,default=300)
        if cmd=="submit":q.add_argument("--deployment",default="demo");q.add_argument("--restore")
        if cmd=="writer":q.add_argument("--idle-exit",type=int,default=0);q.add_argument("--max-rows",type=int,default=20000)
        if cmd=="fixture":q.add_argument("--phase",choices=["first","after"],required=True)
        if cmd=="verify":q.add_argument("--skip-astra",action="store_true")
        if cmd=="cancel":q.add_argument("--job",choices=["j01","archive"],required=True)
    a=p.parse_args()
    try:
        from . import deploy
        if a.command=="provision":deploy.provision()
        elif a.command=="archive":deploy.archive(a.restore)
        elif a.command=="views":deploy.install_views()
        elif a.command=="bootstrap":
            from .bootstrap import bootstrap
            bootstrap(a.run_dir,a.timeout)
        elif a.command=="submit":deploy.submit(a.run_dir,a.deployment,a.restore)
        elif a.command=="writer":
            from .astra import writer
            if a.max_rows<=0 or a.idle_exit<0:raise ValueError("Invalid budget or idle timeout")
            writer(a.run_dir,a.idle_exit,a.max_rows)
        elif a.command=="status":deploy.status(a.run_dir)
        elif a.command=="cancel":deploy.cancel(a.run_dir,a.job)
        else:
            from . import acceptance
            if a.command=="fixture":acceptance.fixture(a.run_dir,a.phase)
            elif a.command=="verify":acceptance.verify(a.run_dir,a.skip_astra)
            elif a.command=="restart-taskmanager":acceptance.restart_taskmanager(a.run_dir)
    except (RuntimeError,ValueError,OSError,KeyError,ImportError) as e:
        print("ERROR:",str(e),file=sys.stderr);return 1
    return 0
if __name__=="__main__":sys.exit(main())
