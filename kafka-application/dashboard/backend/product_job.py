"""Executed in uc02 tools container with the actual project modules."""
import sys
import json
from datetime import datetime
from common.event_validation import InvalidEvent
from services.inventory import database, product_service as p

op,kw=json.load(sys.stdin)
try:
    if 'expected_updated_at' in kw:
        kw['expected_updated_at']=datetime.fromisoformat(kw['expected_updated_at'])
    with database.get_connection() as db:
        result=getattr(p,op)(db,**kw)
        if result is None:
            raise KeyError()
    print(json.dumps(dict(data=result),default=str))
except KeyError:
    print(json.dumps(dict(code=409 if op=='create_product' else 404,error='Duplicate or missing product')))
except p.ProductConflict:
    print(json.dumps(dict(code=409,error='Reload product before editing')))
except (InvalidEvent,ValueError):
    print(json.dumps(dict(code=422,error='Invalid product data')))
