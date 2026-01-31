import atexit
import os
import signal
import subprocess
import sys
import time

SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))

VENV_PYTHON = os.path.join(os.path.dirname(SCRIPT_DIR), ".venv", "bin", "python")

_prefect_server_process = None


def cleanup_prefect_server():
    global _prefect_server_process
    if _prefect_server_process is not None:
        print("\nЗупиняємо Prefect сервер...")
        _prefect_server_process.terminate()
        try:
            _prefect_server_process.wait(timeout=5)
        except subprocess.TimeoutExpired:
            _prefect_server_process.kill()
        _prefect_server_process = None


def start_prefect_server():
    global _prefect_server_process

    print("Запускаємо Prefect сервер...")

    atexit.register(cleanup_prefect_server)

    _prefect_server_process = subprocess.Popen(
        [sys.executable, "-m", "prefect", "server", "start", "--host", "127.0.0.1"],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )

    print("Очікуємо на запуск Prefect сервера...")
    for i in range(30):
        time.sleep(1)
        try:
            import httpx

            response = httpx.get("http://127.0.0.1:4200/api/health", timeout=2)
            if response.status_code == 200:
                print("Prefect сервер готовий!")
                return True
        except Exception:
            pass
        if i % 5 == 4:
            print(f"  Ще чекаємо... ({i + 1}с)")

    print("Попередження: Не вдалося підтвердити готовність Prefect сервера")
    return False


def check_prefect_server():
    try:
        import httpx

        response = httpx.get("http://127.0.0.1:4200/api/health", timeout=2)
        return response.status_code == 200
    except Exception:
        return False


def run_script(script_name: str) -> bool:
    script_path = os.path.join(SCRIPT_DIR, f"{script_name}.py")

    python_cmd = VENV_PYTHON if os.path.exists(VENV_PYTHON) else sys.executable

    result = subprocess.run(
        [python_cmd, script_path], capture_output=True, text=True, cwd=SCRIPT_DIR
    )

    if result.stdout:
        print(result.stdout)
    if result.stderr:
        for line in result.stderr.split("\n"):
            if line and "WARN" not in line and "INFO" not in line:
                print(line)

    return result.returncode == 0


def run_with_prefect():
    from prefect import flow, task
    from prefect.logging import get_run_logger

    @task(name="landing_to_bronze", log_prints=True)
    def task_landing_to_bronze():
        logger = get_run_logger()
        logger.info("=" * 60)
        logger.info("Завдання 1: Landing to Bronze")
        logger.info("=" * 60)

        success = run_script("landing_to_bronze")

        if not success:
            raise Exception("landing_to_bronze.py завершився з помилкою")

        logger.info("Landing to Bronze завершено успішно!")
        return True

    @task(name="bronze_to_silver", log_prints=True)
    def task_bronze_to_silver():
        logger = get_run_logger()
        logger.info("=" * 60)
        logger.info("Завдання 2: Bronze to Silver")
        logger.info("=" * 60)

        success = run_script("bronze_to_silver")

        if not success:
            raise Exception("bronze_to_silver.py завершився з помилкою")

        logger.info("Bronze to Silver завершено успішно!")
        return True

    @task(name="silver_to_gold", log_prints=True)
    def task_silver_to_gold():
        logger = get_run_logger()
        logger.info("=" * 60)
        logger.info("Завдання 3: Silver to Gold")
        logger.info("=" * 60)

        success = run_script("silver_to_gold")

        if not success:
            raise Exception("silver_to_gold.py завершився з помилкою")

        logger.info("Silver to Gold завершено успішно!")
        return True

    @flow(name="data_lake_etl_pipeline", log_prints=True)
    def data_lake_pipeline():
        logger = get_run_logger()

        logger.info("=" * 70)
        logger.info("Запускаємо Data Lake ETL пайплайн")
        logger.info("=" * 70)

        task_landing_to_bronze()

        task_bronze_to_silver()

        task_silver_to_gold()

        logger.info("=" * 70)
        logger.info("Data Lake ETL пайплайн завершено успішно!")
        logger.info("=" * 70)

        data_dir = os.path.join(SCRIPT_DIR, "data")
        logger.info("\nРозташування даних:")
        logger.info(f"  Landing: {os.path.join(data_dir, 'landing')}")
        logger.info(f"  Bronze:  {os.path.join(data_dir, 'bronze')}")
        logger.info(f"  Silver:  {os.path.join(data_dir, 'silver')}")
        logger.info(f"  Gold:    {os.path.join(data_dir, 'gold')}")

        return {"status": "success", "data_dir": data_dir}

    return data_lake_pipeline()


def main():
    server_running = check_prefect_server()

    if not server_running:
        print("Prefect сервер не виявлено.")
        print("Автоматично запускаємо Prefect сервер...")
        start_prefect_server()

    try:
        result = run_with_prefect()
        print(f"\nРезультат пайплайну: {result}")
    finally:
        cleanup_prefect_server()


if __name__ == "__main__":
    main()
