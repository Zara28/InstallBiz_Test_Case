import asyncio
import os
import io
import zipfile
from collections import Counter
from datetime import datetime
from zoneinfo import ZoneInfo
import httpx
from dotenv import load_dotenv

from database import state, files_db

load_dotenv()

API_BASE_URL = os.getenv("API_BASE_URL", "http://default-domain.com")
CANDIDATE_ID = os.getenv("CANDIDATE_ID", "default-id")


def get_nsk_time_str() -> str:
    return datetime.now(ZoneInfo("Asia/Novosibirsk")).strftime("%Y-%m-%d %H:%M:%S")


def get_nsk_dt() -> datetime:
    return datetime.now(ZoneInfo("Asia/Novosibirsk"))


async def handle_rate_limit(response: httpx.Response) -> bool:
    if response.status_code in (429, 403):
        retry_after = int(response.headers.get("Retry-After", 30))
        print(f"[{response.status_code}] Лимит превышен. Ожидание {retry_after} сек...")
        await asyncio.sleep(retry_after)
        return True
    return False


def chunk_list(lst: list, n: int):
    for i in range(0, len(lst), n):
        yield lst[i:i + n]


async def download_worker():
    if state["is_downloading"]:
        return

    state["is_downloading"] = True
    state["start_time_nsk"] = get_nsk_time_str()
    headers = {"X-Candidate-Id": CANDIDATE_ID}

    try:
        async with httpx.AsyncClient(base_url=API_BASE_URL, headers=headers, timeout=30.0) as client:
            while True:
                # Небольшая пауза перед каждым новым циклом запроса имён
                await asyncio.sleep(0.5)

                # 1. Получаем имена
                resp = await client.get("/api/files/names")
                if await handle_rate_limit(resp):
                    continue

                data = resp.json()
                names = data.get('file_names', []) if isinstance(data, dict) else data

                if not names:
                    print("Загрузка завершена!")
                    break

                state["total_names_received"] += len(names)

                # 2. Качаем чанками по 3
                for chunk in chunk_list(names, 3):
                    downloaded = False
                    while not downloaded:
                        await asyncio.sleep(0.5)  # Пауза перед скачиванием
                        payload = {"file_names": chunk}

                        dl_resp = await client.post("/api/files/download", json=payload)

                        if await handle_rate_limit(dl_resp):
                            continue

                        if dl_resp.status_code == 200:
                            try:
                                zip_file = zipfile.ZipFile(io.BytesIO(dl_resp.content))
                                for file_info in zip_file.infolist():
                                    with zip_file.open(file_info) as f:
                                        files_db[file_info.filename] = {
                                            "content": f.read().decode('utf-8'),
                                            "download_time": get_nsk_time_str(),
                                            "dt": get_nsk_dt()
                                        }
                                downloaded = True
                            except zipfile.BadZipFile:
                                print("Ошибка: получен не ZIP архив")
                                await asyncio.sleep(5)
                        else:
                            print(f"КРИТИЧЕСКАЯ ОШИБКА API [{dl_resp.status_code}]: {dl_resp.text}")
                            break

                    state["total_downloaded"] += len(chunk)

                    # 3. Отмечаем как скачанные
                    marked = False
                    while not marked:
                        await asyncio.sleep(0.5)

                        payload = {"file_names": chunk}

                        mark_resp = await client.post("/api/files/downloaded", json=payload)
                        if await handle_rate_limit(mark_resp):
                            continue

                        if mark_resp.status_code == 200:
                            marked = True
                        else:
                            print(f"Ошибка при отметке файлов [{mark_resp.status_code}]: {mark_resp.text}")
                            break

    except Exception as e:
        print(f"Критическая ошибка в воркере: {e}")
    finally:
        state["is_downloading"] = False


def calculate_statistics(filenames: list[str]) -> dict:
    total_counter = Counter()
    file_stats = {}

    for fname in filenames:
        if fname in files_db:
            content = files_db[fname]["content"]
            digits = [c for c in content if c.isdigit()]
            c = Counter(digits)
            file_stats[fname] = dict(c)
            total_counter.update(c)

    return {
        "total_stats": dict(total_counter),
        "file_stats": file_stats
    }
