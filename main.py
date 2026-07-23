from fastapi import FastAPI, BackgroundTasks, Request
from fastapi.responses import HTMLResponse
from fastapi.templating import Jinja2Templates
from pydantic import BaseModel
import math

from database import state, files_db
from services import download_worker, calculate_statistics

app = FastAPI(title="File Downloader API")
templates = Jinja2Templates(directory="templates")


class CalculateRequest(BaseModel):
    filenames: list[str]


@app.get("/", response_class=HTMLResponse)
async def read_root(request: Request):
    return templates.TemplateResponse(request=request, name="index.html")


@app.get("/api/status")
async def get_status():
    return state


@app.post("/api/start-download")
async def start_download(background_tasks: BackgroundTasks):
    background_tasks.add_task(download_worker)
    return {"status": "started"}


@app.get("/api/files")
async def get_files(page: int = 1, limit: int = 10):
    sorted_files = sorted(files_db.items(), key=lambda x: x[1]["dt"], reverse=True)

    total_files = len(sorted_files)
    total_pages = math.ceil(total_files / limit) if total_files > 0 else 1

    start_idx = (page - 1) * limit
    end_idx = start_idx + limit

    paginated = sorted_files[start_idx:end_idx]

    result = [
        {"name": k, "download_time": v["download_time"]}
        for k, v in paginated
    ]

    return {
        "items": result,
        "total": total_files,
        "page": page,
        "total_pages": total_pages,
        "limit": limit
    }


@app.get("/api/files/all-names")
async def get_all_filenames():
    return list(files_db.keys())


@app.post("/api/calculate")
async def calc_stats(req: CalculateRequest):
    return calculate_statistics(req.filenames)