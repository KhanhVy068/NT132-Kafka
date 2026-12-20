"""Host side. Never forward a shell command or Compose arguments from an HTTP client."""
import json
import os
from pathlib import Path
import subprocess
import sys
from threading import Lock
from fastapi import HTTPException

ROOT = Path(__file__).resolve().parents[2]
PROJECT = 'nt132-kafka-test-4b'
ENV = dict(os.environ,COMPOSE_PROJECT_NAME=PROJECT,STACK_ENV='.env.test4b',
           PYTHONUTF8='1',MSYS_NO_PATHCONV='1')
ENV.pop('COMPOSE_PROFILES',None)
DC = ['docker','compose','-p',PROJECT,'--env-file','.env.test4b']
for suffix in ('','.local','.cdc','.cdc.local'):
    DC.extend(['-f',f'docker-compose{suffix}.yml'])
DC += ['--profile','inventory']
TOOLS = DC+['run','--rm','--no-deps','-T']
LOCK = Lock()


def call(args, data=None, timeout=140):
    if not (ROOT/'.env.test4b').is_file():
        raise HTTPException(503,'Thiếu .env.test4b')
    try:
        result=subprocess.run(args,cwd=ROOT,env=ENV,capture_output=True,text=True,
                              input=data,encoding='utf8',errors='replace',timeout=timeout)
    except subprocess.TimeoutExpired:
        raise HTTPException(504,'Quá hạn. Kiểm tra trạng thái trước khi thử lại.')
    except OSError:
        raise HTTPException(503,'Kiểm tra Docker CLI và Python.')
    if result.returncode:
        for msg in ('Existing case','Unknown run_id','Phiên đã tồn tại','Chưa có phiên',
                    'Không thể chạy','Inventory must be running','Không thấy StockUpdated',
                    'Cannot obtain requested result','Timeout or unexpected result'):
            if msg in result.stderr:
                raise HTTPException(409,msg+' · Kiểm tra status.')
        raise HTTPException(502,'Không chạy được lệnh. Kiểm tra CLI gốc, Docker và trạng thái phiên.')
    return result.stdout.strip()


def services():
    rows=call(['docker','ps','-a','--no-trunc','--filter','label=com.docker.compose.project='+PROJECT,
               '--format','{{json .}}'])
    out=[]
    for line in rows.splitlines():
        r=json.loads(line)
        name=r['Names'].removeprefix(PROJECT+'-')
        out.append(dict(name=name,state=r['State'],status=r['Status']))
    return sorted(out,key=lambda x:x['name'])


def service(name,op):
    base,no=name.rsplit('-',1)
    ids=call(['docker','ps','-aq','--no-trunc','--filter','label=com.docker.compose.project='+PROJECT,
              '--filter','label=com.docker.compose.service='+base,
              '--filter','label=com.docker.compose.container-number='+no,
              '--filter','name=^/'+PROJECT+'-'+name+'$']).split()
    if len(ids)!=1:
        raise HTTPException(404,'Không tìm thấy đúng một container.')
    with LOCK:
        call(['docker',op,ids[0]])
    return services()


def product(op,**fields):
    code=Path(__file__).with_name('product_job.py').read_text(encoding='utf8')
    res=json.loads(call(TOOLS+['--entrypoint','python','uc02','-Bu','-c',code],
                        json.dumps([op,fields])))
    if 'error' in res:
        raise HTTPException(res['code'],res['error'])
    return res['data']


def rb(*args):
    return json.loads(call([sys.executable,'-m','demo.rebalancing',*args]))


def multi(uc, action, key=None, **fields):
    job = (ROOT / "scripts" / "multi_orders.py").read_text(encoding="utf-8")
    settings = {}
    if action == "order":
        env = json.loads(call(["docker", "inspect", PROJECT+"-payment-1",
                               "--format", "{{json .Config.Env}}"]))
        settings = {k: v for k, v in (line.split("=", 1) for line in env)
                    if k in {"PAYMENT_MODE", "PAYMENT_SUCCESS_RATE", "PAYMENT_SEED"}}
    # Only the local module is executable. Request fields always travel as JSON.
    runner = ("import sys,json,os; settings,payload=json.load(sys.stdin); "
              "os.environ.update(settings)\n" + job)
    request = dict(uc=uc, action=action, key=key, **fields)
    result = json.loads(call(TOOLS+["--entrypoint", "python", "uc02", "-Bu", "-c", runner],
                             json.dumps([settings, request]), timeout=210))
    if "error" in result:
        raise HTTPException(result["code"], result["error"])
    return result


def cli(number,action,sid,*extra):
    filename={4:'uc04_controller.py',5:'uc05_distribution.py'}[number]
    output=call([sys.executable,'scripts/'+filename,action,sid,*extra],timeout=240)
    rows=[json.loads(line) for line in output.splitlines() if line.startswith('{"')]
    if action=='history':
        return rows
    if not rows:
        raise HTTPException(502,'Không có JSON từ CLI.')
    return rows[-1]


def fs(*args):
    return json.loads(call(TOOLS+['uc02',*args]))
