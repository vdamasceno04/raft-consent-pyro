import Pyro5.api
import Pyro5.errors
import time


def find_leader_proxy():
    try:
        ns = Pyro5.api.locate_ns()
        uri = ns.lookup("Lider")
        proxy = Pyro5.api.Proxy(uri)
        proxy._pyroTimeout = 3.0
        return proxy
    except Pyro5.errors.NamingError:
        return None
    except Exception as e:
        print(f"Erro ao localizar líder: {e}")
        return None


def send_command(command, max_attempts=15):
    for attempt in range(max_attempts):
        leader = find_leader_proxy()
        if leader is None:
            print(f"  (sem líder eleito ainda, tentativa {attempt+1}/{max_attempts})")
            time.sleep(1.0)
            continue
        try:
            with leader as l:
                resp = l.submit_command(command)
            if resp.get("ok"): # Node respondeu que é lider
                if resp.get("committed"):
                    print(f"  OK: comando {command!r} commitado em idx={resp['index']}")
                else:
                    print(f"  Anexado em idx={resp['index']}, mas não commitado em 5s")
                return True
            else:
                print(f"  Nó contatado não é líder (leader_id={resp.get('leader_id')}); retry")
                time.sleep(0.5)
        except Exception as e:
            print(f"  Erro RPC: {e}; retry")
            time.sleep(0.5)
    print(f"  FALHOU após {max_attempts} tentativas")
    return False


def main():
    while True:
        try:
            cmd = input("comando> ").strip()
        except (EOFError, KeyboardInterrupt):
            print()
            break
        if not cmd:
            continue
        if cmd in ("exit"):
            break
        send_command(cmd)


if __name__ == "__main__":
    main()
