import Pyro5.api
import threading
import random
import time
import sys

# URIs hard-coded (objectId, porta) por node_id
PEERS = {
    1: ("node1", 9001),
    2: ("node2", 9002),
    3: ("node3", 9003),
    4: ("node4", 9004),
}

TIME_SCALE = 10               # fator multiplicativo para todos os tempos
HEARTBEAT_INTERVAL = 0.1 * TIME_SCALE       # 100ms * fator
ELECTION_TIMEOUT_MIN = 0.15 * TIME_SCALE    # 150ms * fator
ELECTION_TIMEOUT_MAX = 0.3 * TIME_SCALE     # 300ms * fator
RPC_TIMEOUT = 1.0


def peer_uri(pid):
    objname, port = PEERS[pid]
    return f"PYRO:{objname}@localhost:{port}"


@Pyro5.api.expose
class RaftNode:
    def __init__(self, node_id):
        self.node_id = node_id
        self.peer_ids = [pid for pid in PEERS if pid != node_id]

        self.current_term = 0
        self.voted_for = None
        self.log = []  # cada entrada: {"term": int, "command": str}

        self.commit_index = -1
        self.last_applied = -1

        self.next_index = {}
        self.match_index = {}

        self.state = "follower"
        self.leader_id = None

        self.last_heartbeat = time.time()
        self.election_timeout = self._rand_timeout()

        self.lock = threading.RLock()
        self.state_machine = []

        threading.Thread(target=self._timer_loop, daemon=True).start()

    def _rand_timeout(self):
        return random.uniform(ELECTION_TIMEOUT_MIN, ELECTION_TIMEOUT_MAX)

    def _log_msg(self, msg):
        print(f"[node{self.node_id}|mandato={self.current_term}|{self.state}] {msg}",
              flush=True)

    def _peer_proxy(self, pid):
        proxy = Pyro5.api.Proxy(peer_uri(pid))
        proxy._pyroTimeout = RPC_TIMEOUT
        return proxy

    def _last_log_index(self):
        return len(self.log) - 1

    def _last_log_term(self):
        return self.log[-1]["term"] if self.log else 0

    # ---------- RPCs ----------

    def request_vote(self, term, candidate_id, last_log_index, last_log_term):
        with self.lock:
            if term > self.current_term:
                self._become_follower(term)

            grant = False
            if term == self.current_term and self.voted_for in (None, candidate_id):
                my_last_term = self._last_log_term()
                my_last_idx = self._last_log_index()
                up_to_date = (last_log_term > my_last_term) or \
                             (last_log_term == my_last_term and last_log_index >= my_last_idx)
                if up_to_date:
                    grant = True
                    self.voted_for = candidate_id
                    self.last_heartbeat = time.time()

            self._log_msg(f"RequestVote de node{candidate_id} mandato={term} -> grant={grant}")
            return {"term": self.current_term, "vote_granted": grant}

    def append_entries(self, term, leader_id, prev_log_index, prev_log_term,
                       entries, leader_commit):
        with self.lock:
            if term > self.current_term:
                self._become_follower(term)

            if term < self.current_term:
                return {"term": self.current_term, "success": False, "match_index": -1}

            self.state = "follower"
            self.leader_id = leader_id
            self.last_heartbeat = time.time()
            self.election_timeout = self._rand_timeout()

            # Checagem de consistência do log
            if prev_log_index >= 0:
                if prev_log_index >= len(self.log):
                    return {"term": self.current_term, "success": False, "match_index": -1}
                if self.log[prev_log_index]["term"] != prev_log_term:
                    return {"term": self.current_term, "success": False, "match_index": -1}

            # Truncar conflitos e anexar
            if entries:
                insert_at = prev_log_index + 1
                self.log = self.log[:insert_at]
                self.log.extend(entries)
                self._log_msg(
                    f"Append {len(entries)} entradas de leader{leader_id}; log_len={len(self.log)}"
                )

            # Atualiza commit_index
            if leader_commit > self.commit_index:
                self.commit_index = min(leader_commit, len(self.log) - 1)
                self._apply_committed()

            return {
                "term": self.current_term,
                "success": True,
                "match_index": prev_log_index + len(entries),
            }

    def submit_command(self, command):
        """Chamado pelo cliente. Somente o líder aceita."""
        with self.lock:
            if self.state != "leader":
                return {"ok": False, "leader_id": self.leader_id}

            entry = {"term": self.current_term, "command": command}
            self.log.append(entry)
            idx = len(self.log) - 1
            self._log_msg(f"Cliente: comando anexado em idx={idx}: {command!r}")

        # Aguarda commit por até 5s
        deadline = time.time() + 5.0
        while time.time() < deadline:
            with self.lock:
                if self.commit_index >= idx:
                    return {"ok": True, "index": idx, "committed": True}
                if self.state != "leader":
                    return {"ok": False, "leader_id": self.leader_id}
            time.sleep(0.05)
        return {"ok": True, "index": idx, "committed": False}

    def _become_follower(self, term):
        if term > self.current_term:
            self.current_term = term
            self.voted_for = None
        self.state = "follower"
        self.leader_id = None
        self.last_heartbeat = time.time()
        self.election_timeout = self._rand_timeout()

    def _become_candidate(self):
        self.current_term += 1
        self.state = "candidate"
        self.voted_for = self.node_id
        self.leader_id = None
        self.last_heartbeat = time.time()
        self.election_timeout = self._rand_timeout()
        self._log_msg("Iniciando eleição como candidato")

    def _become_leader(self):
        self.state = "leader"
        self.leader_id = self.node_id
        for pid in self.peer_ids:
            self.next_index[pid] = len(self.log)
            self.match_index[pid] = -1
        self._log_msg(">>> ELEITO LÍDER <<<")
        # Sobrescrever "Lider" no ns
        try:
            ns = Pyro5.api.locate_ns()
            ns.register("Lider", peer_uri(self.node_id), safe=False)
            self._log_msg("Registrado como 'Lider' no servidor de nomes")
        except Exception as e:
            self._log_msg(f"Falha ao registrar 'Lider' no NS: {e}")
        threading.Thread(target=self._heartbeat_loop, daemon=True).start()

    def _apply_committed(self):
        while self.last_applied < self.commit_index:
            self.last_applied += 1
            cmd = self.log[self.last_applied]["command"]
            self.state_machine.append(cmd)
            self._log_msg(f"APLICADO idx={self.last_applied} cmd={cmd!r}")

    # ---------- loops em background ----------

    def _timer_loop(self):
        while True:
            time.sleep(0.05)
            with self.lock:
                if self.state == "leader":
                    continue
                if time.time() - self.last_heartbeat >= self.election_timeout:
                    self._start_election()

    def _start_election(self):
        # caller já segura o lock
        self._become_candidate()
        term = self.current_term
        last_idx = self._last_log_index()
        last_term = self._last_log_term()
        threading.Thread(
            target=self._gather_votes,
            args=(term, last_idx, last_term),
            daemon=True,
        ).start()

    def _gather_votes(self, term, last_idx, last_term):
        results = {}
        threads = []
        for pid in self.peer_ids:
            t = threading.Thread(
                target=self._request_vote_from,
                args=(pid, term, last_idx, last_term, results),
                daemon=True,
            )
            t.start()
            threads.append(t)
        for t in threads:
            t.join(timeout=RPC_TIMEOUT + 0.2)

        with self.lock:
            if self.state != "candidate" or self.current_term != term:
                return
            votes = 1  # proprio voto
            for resp in results.values():
                if not resp:
                    continue
                if resp["term"] > self.current_term:
                    self._become_follower(resp["term"])
                    return
                if resp.get("vote_granted"):
                    votes += 1
            majority = (len(PEERS) // 2) + 1
            self._log_msg(f"Eleição mandato={term}: {votes}/{len(PEERS)} votos (maioria={majority})")
            if votes >= majority:
                self._become_leader()

    def _request_vote_from(self, pid, term, last_idx, last_term, results):
        try:
            with self._peer_proxy(pid) as p:
                results[pid] = p.request_vote(term, self.node_id, last_idx, last_term)
        except Exception:
            results[pid] = None

    def _heartbeat_loop(self):
        while True:
            with self.lock:
                if self.state != "leader":
                    return
            self._send_append_entries_to_all()
            time.sleep(HEARTBEAT_INTERVAL)

    def _send_append_entries_to_all(self):
        threads = []
        for pid in self.peer_ids:
            t = threading.Thread(target=self._send_append_entries, args=(pid,), daemon=True)
            t.start()
            threads.append(t)
        for t in threads:
            t.join(timeout=RPC_TIMEOUT + 0.2)

    def _send_append_entries(self, pid):
        with self.lock:
            if self.state != "leader":
                return
            term = self.current_term
            ni = self.next_index.get(pid, len(self.log))
            prev_idx = ni - 1
            prev_term = self.log[prev_idx]["term"] if 0 <= prev_idx < len(self.log) else 0
            entries = list(self.log[ni:])
            commit = self.commit_index

        try:
            with self._peer_proxy(pid) as p:
                resp = p.append_entries(term, self.node_id, prev_idx, prev_term,
                                        entries, commit)
        except Exception:
            return

        with self.lock:
            if self.state != "leader" or self.current_term != term:
                return
            if resp["term"] > self.current_term:
                self._become_follower(resp["term"])
                return
            if resp["success"]:
                self.match_index[pid] = prev_idx + len(entries)
                self.next_index[pid] = self.match_index[pid] + 1
                self._update_commit_index()
            else:
                # Decrementa next_index para tentar novamente com prefixo menor
                self.next_index[pid] = max(0, ni - 1)

    def _update_commit_index(self):
        # caller já segura o lock
        for n in range(len(self.log) - 1, self.commit_index, -1):
            # Raft só commita entrada do mandato atual via contagem (Figura 8 do paper)
            if self.log[n]["term"] != self.current_term:
                continue
            count = 1  # próprio leader
            for pid in self.peer_ids:
                if self.match_index.get(pid, -1) >= n:
                    count += 1
            if count >= (len(PEERS) // 2) + 1:
                self.commit_index = n
                self._log_msg(f"COMMIT avançou para idx={n}")
                self._apply_committed()
                break


def main():
    if len(sys.argv) != 2:
        print("Uso: python raft_node.py <node_id 1..4>")
        sys.exit(1)
    node_id = int(sys.argv[1])
    if node_id not in PEERS:
        print(f"node_id deve ser um de {list(PEERS)}")
        sys.exit(1)

    objname, port = PEERS[node_id]
    node = RaftNode(node_id)

    daemon = Pyro5.api.Daemon(host="localhost", port=port)
    daemon.register(node, objectId=objname)

    # Registra também o nó pelo nome (útil para inspeção / cliente alternativo)
    try:
        ns = Pyro5.api.locate_ns()
        ns.register(objname, peer_uri(node_id), safe=False)
    except Exception as e:
        print(f"Aviso: não consegui registrar no NS: {e}")

    print(f"[node{node_id}] rodando em {peer_uri(node_id)}", flush=True)
    daemon.requestLoop()


if __name__ == "__main__":
    main()