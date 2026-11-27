"""
Orquestrador simples para executar a pipeline localmente:
 1) roda o gerador (network_collector) por N eventos
 2) executa ETL Raw -> Trusted (etl_raw_to_trusted.py)
 3) executa ETL Trusted -> Curated (etl_trusted_to_curated.py)

Uso:
  - Ajuste as variáveis de ambiente necessárias (buckets, credenciais AWS, etc.)
  - Rode: python3 run_pipeline.py [--events N]

O orquestrador usa subprocess para executar cada etapa como um script separado.
"""

import os
import sys
import subprocess
from dotenv import load_dotenv, find_dotenv

# Load variables from a .env file if present so the orchestrator picks up
# bucket names and AWS creds when the user keeps them in .env instead of
# exporting in the shell.
load_dotenv(find_dotenv())

DEFAULT_EVENTS = 0  # 0 => run generator forever


def run_step(cmd, env=None):
    print(f"-> Executando: {' '.join(cmd)}")
    try:
        subprocess.run(cmd, check=True, env=env)
    except subprocess.CalledProcessError as e:
        print(f"Step falhou: {e}")
        raise


def main():
    # allow user to pass number of events as first arg or via ENV NUM_EVENTS
    args = sys.argv[1:]
    events = None
    # accept flags: --events N  and --enable-db / -d
    enable_db = False
    if args:
        i = 0
        while i < len(args):
            a = args[i]
            if a in ("--events", "-n"):
                i += 1
                if i >= len(args):
                    print("uso: run_pipeline.py [--events N] [--enable-db]")
                    sys.exit(2)
                try:
                    events = int(args[i])
                except Exception:
                    print("uso: run_pipeline.py [--events N] [--enable-db]")
                    sys.exit(2)
            elif a in ("--enable-db", "-d"):
                enable_db = True
            else:
                print(f"argumento desconhecido: {a}")
                sys.exit(2)
            i += 1
    else:
        events = int(os.getenv("NUM_EVENTS", str(DEFAULT_EVENTS)))

    # copy current environment but explicitly remove S3_ENDPOINT so subprocesses
    # don't accidentally try to use a local endpoint (localhost:9000) unless the
    # user intentionally sets it in the .env or shell that calls this script.
    env = os.environ.copy()
    env["NUM_EVENTS"] = str(events)
    # enable DB in subprocesses if requested
    if enable_db:
        env["ENABLE_DB"] = "true"
    # remove S3_ENDPOINT to avoid accidental local endpoints
    env.pop("S3_ENDPOINT", None)
    env.pop("LOCALSTACK_HOSTNAME", None)

    # 1) generator: start network_collector as a background process and keep it running
    gen_cmd = [sys.executable, "network_collector.py"]
    # ensure generator runs forever (NUM_EVENTS=0)
    env_gen = env.copy()
    env_gen["NUM_EVENTS"] = str(0)
    print(f"-> Iniciando gerador em background: {' '.join(gen_cmd)}")
    gen_proc = subprocess.Popen(gen_cmd, env=env_gen)

    try:
        # Continuously run the ETL steps in a loop so new data is processed as it arrives.
        while True:
            # ETL raw -> trusted
            try:
                run_step([sys.executable, "etl_raw_to_trusted.py"], env=env)
            except Exception:
                # log and continue; next loop will retry
                pass

            # ETL trusted -> curated
            try:
                run_step([sys.executable, "etl_trusted_to_curated.py"], env=env)
            except Exception:
                pass

            # small sleep to avoid tight loop; tuned for near-real-time
            time.sleep(5)
    except KeyboardInterrupt:
        print("Encerrando pipeline...")
    finally:
        try:
            gen_proc.terminate()
        except Exception:
            pass
        gen_proc.wait()
        print("Pipeline finalizada.")


if __name__ == "__main__":
    main()
