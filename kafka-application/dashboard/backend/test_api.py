"""Offline contract tests. No Docker, mutation of lab data or real service control."""
import unittest
from unittest.mock import patch
from fastapi.testclient import TestClient
from . import main as m

class TestAPI(unittest.TestCase):
    def setUp(self):
        self.c=TestClient(m.app)
        self.addCleanup(self.c.close)

    def test_health(self):
        self.assertEqual(self.c.get('/api/v1/health').json()['project'],m.b.PROJECT)

    def test_remote_is_read_only(self):
        with patch.object(m.b, 'REMOTE', True), patch.object(m.b, 'call') as call:
            self.assertEqual(self.c.post('/api/v1/services/broker-1/stop').status_code, 403)
            call.assert_not_called()

    def test_spec(self):
        self.assertIn('/api/v1/distribution/{sid}/{case}',self.c.get('/openapi.json').json()['paths'])

    def test_service_scope(self):
        self.assertEqual(self.c.post('/api/v1/services/gateway-auth/stop').status_code,422)

    def test_foreign_origin(self):
        self.assertEqual(self.c.post('/api/v1/services/payment-1/stop',headers={'origin':'https://example.org'}).status_code,403)

    def test_negative(self):
        self.assertEqual(self.c.put('/api/v1/products/P01/stock',json=dict(stock=-1,expected_version=0)).status_code,422)

    def test_invalid_image(self):
        self.assertEqual(self.c.post('/api/v1/images',files={'file':('a.jpg',b'bad')}).status_code,422)

    def test_stock(self):
        with patch.object(m.b,'product',return_value={'version':2}) as job:
            self.assertEqual(self.c.put('/api/v1/products/NEW/stock',json=dict(stock=9,expected_version=1)).json()['version'],2)
            job.assert_called_once_with('update_stock',product_id='NEW',stock=9,expected_version=1)

    def test_sales(self):
        m.sale_lock.acquire()
        try:
            self.assertEqual(self.c.post('/api/v1/sales',json=dict(product_id='P01',count=50,quantity=1,rate=5)).status_code,409)
        finally:
            m.sale_lock.release()

    def test_rebalance(self):
        with patch.object(m.b,'rb',return_value={}) as job:
            self.c.post('/api/v1/rebalance/scale/2')
            job.assert_called_once_with('scale','--count','2')

    def test_replay(self):
        with patch.object(m.b,'cli',return_value={'phase':'DONE'}) as job:
            self.assertEqual(self.c.post('/api/v1/replay/api01/replay').json()['phase'],'DONE')
            job.assert_called_once_with(4,'replay','api01')

    def test_distribution(self):
        with patch.object(m.b,'cli',return_value={}) as job:
            self.c.post('/api/v1/distribution/test/c1/failure')
            job.assert_called_once_with(5,'order','test','c1','failure')

    def test_multi_validation(self):
        line = dict(product_id="P", quantity=1)
        with patch.object(m.b, "multi") as job:
            for items in ([], [line, line], [dict(line, product_id="  ")],
                          *([dict(line, quantity=q)] for q in (0, -1, True, "1", 1.2, 2147483648))):
                with self.subTest(items=items):
                    response = self.c.post("/api/v1/distribution/orders",
                                           json=dict(items=items, payment_result="success"))
                    self.assertEqual(response.status_code, 422)
            job.assert_not_called()

    def test_multi_routes(self):
        body = dict(items=[dict(product_id="A", quantity=3), dict(product_id="B", quantity=4)])
        key = "f"*32
        with patch.object(m.b, "multi", return_value={}) as job:
            self.assertEqual(self.c.post("/api/v1/replay/orders", json=body).status_code, 201)
            job.assert_called_with(4, "normal", **body)
            self.assertEqual(self.c.post(f"/api/v1/replay/sessions/{key}/orders", json=body).status_code, 201)
            job.assert_called_with(4, "order", key, **body)
            self.assertEqual(self.c.post("/api/v1/distribution/orders",
                                        json=dict(**body, payment_result="failure")).status_code, 201)
            job.assert_called_with(5, "order", **body, payment_result="failure")

    def test_ws(self):
        with patch.object(m.b,'services',return_value=[]):
            with self.c.websocket_connect('/ws/services') as ws:
                self.assertEqual(ws.receive_json()['data'],[])
