state = {
    "is_downloading": False,
    "start_time_nsk": None,
    "total_names_received": 0,
    "total_downloaded": 0
}

# Ключ - имя файла, значение - dict(content, download_time, dt_obj)
files_db = {}