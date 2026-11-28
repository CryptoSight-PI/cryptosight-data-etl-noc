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
import time
try:
    # prefer python-dotenv when available
    from dotenv import load_dotenv, find_dotenv

    # Load variables from a .env file if present so the orchestrator picks up
    # bucket names and AWS creds when the user keeps them in .env instead of
    # exporting in the shell.
    load_dotenv(find_dotenv())
except ModuleNotFoundError:
    # Lightweight fallback so users without python-dotenv can still run the
    # orchestrator. This mirrors load_dotenv's default behaviour: load keys
    # from the closest .env file without overriding existing environment vars.
    def _find_dotenv_manual():
        p = os.getcwd()
        while True:
            candidate = os.path.join(p, ".env")
            if os.path.exists(candidate):
                return candidate
            parent = os.path.dirname(p)
            if parent == p:
                return None
            p = parent

    env_path = _find_dotenv_manual()
    if env_path:
        with open(env_path, "r") as f:
            for raw in f:
                line = raw.strip()
                if not line or line.startswith("#"):
                    continue
                if "=" not in line:
                    continue
                key, val = line.split("=", 1)
                key = key.strip()
                val = val.strip()
                # strip optional surrounding quotes
                if (val.startswith('"') and val.endswith('"')) or (
                    val.startswith("'") and val.endswith("'")
                ):
                    val = val[1:-1]
                # don't override existing environment variables
                if key not in os.environ:
                    os.environ[key] = val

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

    # Run pipeline once every PIPELINE_INTERVAL_SECONDS (default 60s).
    # For each iteration: run generator for a single event (NUM_EVENTS=1), then
    # run ETL raw->trusted and trusted->curated. If an ETL step fails, retry
    # until it succeeds. After all steps succeed, wait the remaining time until
    # the next interval boundary.
    interval = int(os.getenv("PIPELINE_INTERVAL_SECONDS", "60"))

    print(f"-> Executando pipeline a cada {interval}s")
    try:
        remaining = events if events and events > 0 else None
        while True:
            start = time.time()

            # 1) generator: run network_collector to emit a burst of events.
            gen_cmd = [sys.executable, "network_collector.py"]
            env_gen = env.copy()

            batch_events = os.getenv("BATCH_EVENTS")
            # support special value "ALL" to generate one record per farm
            if batch_events and batch_events.upper() == "ALL":
                env_gen["GENERATE_PER_FARM"] = "true"
                # If FARM_IDS not provided, enable DB so the generator can read farms
                if "FARM_IDS" not in env_gen:
                    env_gen["ENABLE_DB"] = "true"
            else:
                # numeric batch size (default 1)
                try:
                    n = int(batch_events) if batch_events else 1
                except Exception:
                    n = 1
                env_gen["NUM_EVENTS"] = str(n)

            # don't sleep between events during batch generation
            env_gen["SLEEP_BETWEEN_EVENTS"] = "false"

            print(f"-> Gerando lote de eventos: {' '.join(gen_cmd)} (env NUM_EVENTS={env_gen.get('NUM_EVENTS')} GENERATE_PER_FARM={env_gen.get('GENERATE_PER_FARM')})")
            try:
                run_step(gen_cmd, env=env_gen)
            except Exception:
                print("gerador falhou; continuando para ETL")

            # 2) ETL raw -> trusted: retry until success
            while True:
                try:
                    run_step([sys.executable, "etl_raw_to_trusted.py"], env=env)
                    break
                except Exception:
                    print("etl_raw_to_trusted falhou; retrying in 5s...")
                    time.sleep(5)

            # 3) ETL trusted -> curated: retry until success
            while True:
                try:
                    run_step([sys.executable, "etl_trusted_to_curated.py"], env=env)
                    break
                except Exception:
                    print("etl_trusted_to_curated falhou; retrying in 5s...")
                    time.sleep(5)

            if remaining is not None:
                remaining -= 1
                if remaining <= 0:
                    print("Executado o número solicitado de ciclos. Encerrando.")
                    break

            elapsed = time.time() - start
            to_sleep = interval - elapsed
            if to_sleep > 0:
                print(f"Ciclo concluído em {elapsed:.1f}s; dormindo {to_sleep:.1f}s até próximo minuto")
                time.sleep(to_sleep)
            else:
                print(f"Ciclo demorou {elapsed:.1f}s (> {interval}s); iniciando próximo ciclo imediatamente")
    except KeyboardInterrupt:
        print("Encerrando pipeline...")
    print("Pipeline finalizada.")


if __name__ == "__main__":
    main()
