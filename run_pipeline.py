import subprocess
import time
import os
from pathlib import Path

_ROOT = Path(__file__).resolve().parent

def run_pipeline():
    """
    Unified execution script for NYC Taxi Analytics Pipeline.
    1. Starts Docker containers (Kafka/Zookeeper)
    2. Launches Consumer in a new window
    3. Launches Producer in a new window
    Handles coordinated startup and status monitoring.
    """
    print("Starting NYC Taxi Analytics Pipeline...")

    # 1. Start Docker services
    try:
        print("Starting Kafka & Zookeeper via Docker...")
        subprocess.run(
            ["docker", "compose", "up", "-d"],
            check=True,
            cwd=_ROOT,
        )
    except Exception as e:
        print(f"Error starting docker-compose: {e}")
        return

    # 2. Path to venv python
    if os.name == "nt":
        venv_python = str(_ROOT / "venv" / "Scripts" / "python.exe")
    else:
        venv_python = str(_ROOT / "venv" / "bin" / "python")

    if not os.path.exists(venv_python):
        print(f"Virtual environment not found at {venv_python}")
        print("Please make sure 'venv' directory exists in the project root.")
        return

    # 3. Start Consumer (Flask + Rich UI)
    print("Starting Consumer (Rich Dashboard)...")
    try:
        # CREATE_NEW_CONSOLE = 0x00000010 (Windows specific)
        creation_flags = 0x00000010 if os.name == "nt" else 0
        consumer_proc = subprocess.Popen(
            [venv_python, "consumer.py"],
            cwd=_ROOT,
            creationflags=creation_flags,
        )
    except Exception as e:
        print(f"Error launching consumer: {e}")
        return

    # 4. Wait for Kafka and Consumer to be fully initialized
    print("Waiting for Kafka & Consumer to initialize (15s)...")
    time.sleep(15)

    # 5. Start Producer (Data Streamer)
    print("Starting Producer (Data Streamer)...")
    try:
        producer_proc = subprocess.Popen(
            [venv_python, "producer.py"],
            cwd=_ROOT,
            creationflags=creation_flags,
        )
    except Exception as e:
        print(f"Error launching producer: {e}")
        consumer_proc.terminate()
        return

    print("\n" + "="*50)
    print("[SUCCESS] PIPELINE IS RUNNING!")
    print("="*50)
    print("Web Dashboard      : http://localhost:5050")
    print("Terminal Dashboards: [Check the newly opened windows]")
    print(f"PID: Consumer={consumer_proc.pid}, Producer={producer_proc.pid}")
    print("="*50)
    print("Keep THIS window open. Press Ctrl+C here to stop the pipeline.")

    try:
        while True:
            time.sleep(1)
            # Monitor if processes are still alive
            if consumer_proc.poll() is not None:
                print("\n[WARNING] Consumer window has been closed.")
                break
            if producer_proc.poll() is not None:
                print("\n[WARNING] Producer window has been closed.")
                break
    except KeyboardInterrupt:
        print("\nShutdown requested. Stopping processes...")
    finally:
        # Cleanup
        try:
            consumer_proc.terminate()
            producer_proc.terminate()
            print("Processes stopped.")
        except:
            pass
        
        # We leave Docker running as it's better for fast restarts, 
        # but the user can run 'docker compose down' if they want a clean wipe.
        print("\nDone. You can restart anytime by running: python run_pipeline.py")

if __name__ == "__main__":
    run_pipeline()