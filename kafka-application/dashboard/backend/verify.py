"""Runtime checks (UC03 observer may log status) against the running local dashboard."""
import httpx
from websockets.sync.client import connect
import json
with httpx.Client(base_url='http://127.0.0.1:18001',timeout=150,trust_env=False) as client:
    for path in ['/api/v1/health','/docs','/openapi.json','/api/v1/services',
                 '/api/v1/products?q=P01','/api/v1/sales','/api/v1/rebalance/status']:
        r=client.get(path)
        r.raise_for_status()
        if path.endswith('/services'):
            assert any(item['name']=='broker-1' and item['state']=='running' for item in r.json())
        if path.endswith('P01'):
            assert any(item['product_id']=='P01' for item in r.json())
        print('OK',path)
with connect('ws://127.0.0.1:18001/ws/services',open_timeout=10,proxy=None) as ws:
    data=json.loads(ws.recv(timeout=30))
    assert data.get('channel')=='services' and data['data']
    print('OK WebSocket services')
