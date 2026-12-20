from pathlib import Path
from fastapi.staticfiles import StaticFiles
from dashboard.backend.main import app

app.mount('/ui', StaticFiles(directory=Path(__file__).parent/'dist', html=True), name='dashboard-ui')
