from __future__ import annotations
import asyncio
from io import BytesIO
import json
from pathlib import Path
import subprocess
from threading import Lock,Thread
import time
import re
from typing import Annotated,Literal
from uuid import uuid4

from fastapi import APIRouter,FastAPI,HTTPException,Path as Param,Request,UploadFile,WebSocket,WebSocketDisconnect
from fastapi.staticfiles import StaticFiles
from fastapi.middleware.trustedhost import TrustedHostMiddleware
from PIL import Image,ImageOps
from pydantic import BaseModel,Field,ConfigDict,AwareDatetime,field_validator
from . import bridge as b

app=FastAPI(title='NT132 · Dashboard API',version='0.9.0')
app.add_middleware(TrustedHostMiddleware,allowed_hosts=['localhost','127.0.0.1','testserver'])
router=APIRouter(prefix='/api/v1')
images=Path(__file__).parent/'uploads'
images.mkdir(exist_ok=True)
app.mount('/images',StaticFiles(directory=images),name='images')
origins={'http://localhost:18001','http://127.0.0.1:18001'}
Sid=Annotated[str,Param(pattern='^[a-z0-9]{1,12}$')]
Pid=Annotated[str,Param(pattern='^[a-zA-Z0-9_-]{1,50}$')]
Rid=Annotated[str,Param(pattern='^[a-zA-Z0-9-]{1,64}$')]
Service=Annotated[str,Param(pattern='^((inventory-[1-3])|((payment|notification|stock-view|cdc-adapter|connect|broker|inventory-postgres|stock-view-postgres)-1))$')]
Stock=Annotated[int,Field(ge=0,le=2147483647,strict=True)]
ImagePath=Annotated[str,Field(pattern=r'^/images/[a-f0-9]{32}\.jpg$')]


@app.middleware('http')
async def local_only(request:Request,call_next):
    from fastapi.responses import JSONResponse
    # Allow only top-level Swagger navigation from an external link.
    docs_navigation = (
        request.method == "GET"
        and request.url.path in {"/docs", "/ui", "/ui/"}
        and request.headers.get("sec-fetch-mode") == "navigate"
        and request.headers.get("sec-fetch-dest") == "document"
    )
    external = (
        request.headers.get("origin") not in origins | {None}
        or request.headers.get("sec-fetch-site") == "cross-site"
    )
    if external and not docs_navigation:
        return JSONResponse({'detail':'Local dashboard only'},403)
    return await call_next(request)


@app.get('/')
def root():
    return {'docs':'/docs','health':'/api/v1/health'}


@router.get('/health',tags=['9A'])
def health():
    return dict(status='ok',project=b.PROJECT,service='dashboard-host',
                mode='distributed' if b.REMOTE else 'local')


@router.get('/services',tags=['9B'])
def services():
    return b.services()


@router.post('/services/{name}/{action}',tags=['9B'])
def control(name:Service,action:Literal['start','stop']):
    return b.service(name,action)


class Form(BaseModel):
    model_config=ConfigDict(extra='forbid',str_strip_whitespace=True)


class Product(Form):
    product_id:str=Field(pattern='^[A-Za-z0-9_-]{1,50}$')
    product_name:str=Field(min_length=1,max_length=255)
    stock:Stock
    image_url:ImagePath|None=None


class Edit(Form):
    expected_updated_at:AwareDatetime
    product_name:str|None=Field(default=None,min_length=1,max_length=255)
    image_url:ImagePath|None=None


class Adjust(Form):
    expected_version:int=Field(ge=0,strict=True)
    stock:Stock


@router.get('/products',tags=['9C'])
def products(q:str='',active_only:bool=True):
    if q.strip():
        return b.product('search_products',query=q.strip(),active_only=active_only)
    return b.product('list_products',active_only=active_only)


@router.get('/products/{pid}',tags=['9C'])
def one(pid:Pid):
    return b.product('get_product',product_id=pid)


@router.post('/products',tags=['9C'],status_code=201)
def create(item:Product):
    return b.product('create_product',**item.model_dump())


@router.patch('/products/{pid}',tags=['9C'])
def edit(pid:Pid,item:Edit):
    fields=item.model_dump(exclude_unset=True,mode='json')
    if len(fields)<2 or fields.get('product_name','ok') is None:
        raise HTTPException(422,'Cần tên hoặc ảnh hợp lệ.')
    return b.product('update_product',product_id=pid,**fields)


@router.put('/products/{pid}/stock',tags=['9C'])
def adjust(pid:Pid,item:Adjust):
    return b.product('update_stock',product_id=pid,**item.model_dump())


@router.delete('/products/{pid}',tags=['9C'])
def deactivate(pid:Pid):
    return b.product('deactivate_product',product_id=pid)


@router.post('/products/{pid}/restore',tags=['9C'])
def restore(pid:Pid):
    return b.product('reactivate_product',product_id=pid)


@router.post('/images',tags=['9C'])
def upload(file:UploadFile):
    raw=file.file.read(5*1024*1024+1)
    if len(raw)>5*1024*1024:
        raise HTTPException(413,'Tối đa 5 MiB.')
    try:
        with Image.open(BytesIO(raw),formats=['JPEG','PNG','WEBP']) as image:
            if image.width*image.height>16000000:
                raise ValueError()
            image.thumbnail((1200,1200))
            pic=ImageOps.exif_transpose(image).convert('RGB')
    except (OSError,ValueError,Image.DecompressionBombError):
        raise HTTPException(422,'Cần ảnh JPG, PNG hoặc WebP hợp lệ, tối đa 16 MP.')
    filename=uuid4().hex+'.jpg'
    pic.save(images/filename,quality=88)
    return {'image_url':'/images/'+filename}


class Sale(Form):
    product_id:str=Field(pattern='^[A-Za-z0-9_-]{1,50}$')
    count:int=Field(ge=1,le=10000)
    quantity:int=Field(ge=1,le=1000)
    rate:float=Field(gt=0,le=1000)


sale_lock=Lock()
jobs={}


def worker(rid,item):
    cmd=b.TOOLS+['uc02','start','--run-id',rid,'--product',item.product_id,
                 '--count',str(item.count),'--quantity',str(item.quantity),'--rate',str(item.rate)]
    try:
        with subprocess.Popen(cmd,cwd=b.ROOT,env=b.ENV,stdout=subprocess.PIPE,stderr=subprocess.DEVNULL,
                              text=True,encoding='utf8') as proc:
            for line in proc.stdout:
                if line.startswith('{'):
                    jobs[rid]=json.loads(line)
            if proc.wait()!=0 or jobs[rid].get('status')=='STARTING':
                jobs[rid]={'run_id':rid,'status':'WORKER_ERROR','check':'Check history and CLI.'}
    except Exception:
        jobs[rid]={'run_id':rid,'status':'WORKER_ERROR'}
    finally:
        sale_lock.release()


@router.post('/sales',status_code=202,tags=['9D'])
def sale(item:Sale):
    if sale_lock.locked():
        raise HTTPException(409,'Flash Sale đang chạy.')
    if not one(item.product_id)['is_active']:
        raise HTTPException(409,'Sản phẩm đã ngừng hoạt động.')
    if not sale_lock.acquire(False):
        raise HTTPException(409,'Flash Sale đang chạy.')
    rid='FS-'+uuid4().hex[:12]
    jobs[rid]={'run_id':rid,'status':'STARTING'}
    Thread(target=worker,args=(rid,item),daemon=True).start()
    return {'run_id':rid}


@router.get('/sales',tags=['9D'])
def history():
    return b.fs('history')


@router.get('/sales/{rid}',tags=['9D'])
def snapshot(rid:Rid):
    return jobs.get(rid) or b.fs('status','--run-id',rid)


@router.get('/sales/{rid}/result',tags=['9D'])
def result(rid:Rid):
    return b.fs('result','--run-id',rid,'--timeline')


@router.post('/sales/{rid}/stop',tags=['9D'])
def stop(rid:Rid):
    return b.fs('stop','--run-id',rid)


@router.get('/rebalance/{view}',tags=['9E'])
def observe(view:Literal['status','assignment','history']):
    return b.rb(view)


@router.post('/rebalance/scale/{count}',tags=['9E'])
def scale(count:Annotated[int,Param(ge=0,le=3)]):
    with b.LOCK:
        return b.rb('scale','--count',str(count))


@router.post('/rebalance/{member}/{action}',tags=['9E'])
def member_action(member:Annotated[str,Param(pattern='^inventory-[1-3]$')],action:Literal['start','stop','restart']):
    with b.LOCK:
        return b.rb(action,'--consumer',member)


class OrderLine(BaseModel):
    model_config = ConfigDict(extra="forbid")
    product_id: str = Field(min_length=1, max_length=50, pattern=r"^\S(?:.*\S)?$")
    quantity: int = Field(strict=True, gt=0, le=2147483647)


class Basket(BaseModel):
    model_config = ConfigDict(extra="forbid")
    items: list[OrderLine] = Field(min_length=1)

    @field_validator("items")
    @classmethod
    def unique_products(cls, items):
        if len({item.product_id for item in items}) != len(items):
            raise ValueError("Trùng mã sản phẩm")
        return items


class DistributionOrder(Basket):
    payment_result: Literal["success", "failure"]


SessionKey = Annotated[str, Param(pattern="^[a-f0-9]{32}$")]


@router.post("/replay/orders", tags=["UC04"], status_code=201)
def normal_replay_order(body: Basket):
    """Tạo phiên bình thường và cập nhật Stock View UC04 từ Kafka."""
    return b.multi(4, "normal", **body.model_dump())


@router.post("/replay/sessions", tags=["UC04"], status_code=201)
def create_fault_session():
    return b.multi(4, "create")


@router.post("/replay/sessions/{session_id}/orders", tags=["UC04"], status_code=201)
def replay_order(session_id: SessionKey, body: Basket):
    return b.multi(4, "order", session_id, **body.model_dump())


@router.post("/replay/sessions/{session_id}/{action}", tags=["UC04"])
def replay_step(session_id: SessionKey, action: Literal["fault-off", "prepare", "reset-offset", "replay"]):
    return b.multi(4, action, session_id)


@router.get("/replay/sessions/{session_id}", tags=["UC04"])
def compare_stock(session_id: SessionKey):
    return b.multi(4, "status", session_id)


@router.get("/replay/sessions/{session_id}/history", tags=["UC04"])
def replay_log(session_id: SessionKey):
    return b.multi(4, "history", session_id)


@router.post("/distribution/orders", tags=["UC05"], status_code=201)
def distribute_order(body: DistributionOrder):
    return b.multi(5, "order", **body.model_dump())


@router.get("/distribution/orders/{parent_order_id}", tags=["UC05"])
def distribution_status(parent_order_id: SessionKey):
    return b.multi(5, "status", parent_order_id)


@router.get("/distribution/orders/{parent_order_id}/history", tags=["UC05"])
def distribution_log(parent_order_id: SessionKey):
    return b.multi(5, "history", parent_order_id)


@router.post('/replay/{sid}/{action}',tags=['9F'])
def replay(sid:Sid,action:Literal['init','order','fault-on','fault-off','prepare','reset-offset','replay']):
    return b.cli(4,action,sid)


@router.get('/replay/{sid}/{view}',tags=['9F'])
def replay_info(sid:Sid,view:Literal['status','history']):
    return b.cli(4,view,sid)


@router.post('/distribution/{sid}/{case}/{outcome}',tags=['9G'])
def distribute(sid:Sid,case:Sid,outcome:Literal['success','failure']):
    return b.cli(5,'order',sid,case,outcome)


@router.get('/distribution/{sid}/{case}',tags=['9G'])
def delivery(sid:Sid,case:Sid):
    return b.cli(5,'status',sid,case)


@router.get('/distribution/{sid}',tags=['9G'])
def deliveries(sid:Sid):
    return b.cli(5,'history',sid)


@app.websocket('/ws/{channel}')
async def realtime(ws:WebSocket,channel:Literal['services','sales','rebalance'],run_id:str=''):
    if ws.headers.get('origin') not in origins|{None}:
        await ws.close(code=1008)
        return
    await ws.accept()
    try:
        while True:
            try:
                if channel=='sales':
                    data=jobs.get(run_id,{'status':'UNKNOWN','run_id':run_id})
                elif channel=='services':
                    data=await asyncio.to_thread(b.services)
                else:
                    data=await asyncio.to_thread(b.rb,'status')
                await ws.send_json(dict(channel=channel,at=time.time(),data=data))
            except HTTPException as e:
                await ws.send_json({'error':e.detail})
            try:
                await asyncio.wait_for(ws.receive_text(),timeout={'services':3,'sales':1,'rebalance':5}[channel])
            except asyncio.TimeoutError:
                pass
    except WebSocketDisconnect:
        return


app.include_router(router)
