# src/leader.py
import grpc
from concurrent import futures
import time
import socket
import threading
import json
import uuid  # Para gerar snapshot_id
import jwt
import datetime
from jwt.exceptions import InvalidTokenError
from flask import Flask, request, jsonify  # Para o servidor de autenticação HTTP
import sys  # Importar sys para sys.exit
import psutil  # usado em get_current_local_state

# Importar módulos gerados pelo gRPC
import monitor_pb2
import monitor_pb2_grpc

# Importar classes e utilitários
from lamport_clock import LamportClock
from common_utils import NODE_MAP, send_tcp_message, get_node_address, MULTICAST_GROUP, MULTICAST_PORT

# Configurações de Autenticação JWT
SECRET_KEY = "PBGB0oxqFumXY4VKK9obYFVIUulaYXJC"  # IMPORTANTE: Em produção, usar uma chave forte e gerada aleatoriamente, armazenada em variável de ambiente.
ALGORITHM = "HS256"
ACCESS_TOKEN_EXPIRE_MINUTES = 30

# Usuários de exemplo (em produção, viriam de um banco de dados)
USERS_DB = {
    "admin": {"password": "123456789"},
    "monitor": {"password": "123456789"}
}


class Leader:
    def __init__(self, leader_id):
        self.node_id = leader_id
        self.lamport_clock = LamportClock(leader_id)
        self.tcp_host, self.tcp_port = get_node_address(leader_id, "tcp")
        self.auth_host, self.auth_port = get_node_address(leader_id, "auth")

        # IDs de todos os nós (excluindo o próprio líder para certas operações, mas incluindo para eleição)
        self.all_node_ids = sorted(NODE_MAP.keys())
        self.other_nodes_ids = [nid for nid in self.all_node_ids if nid != self.node_id]

        # Leader heartbeat (para nós detectarem falha do líder)
        self.leader_hb_interval = 4  # segundos

        self.node_status = {}  # {node_id: {'last_seen': timestamp, 'missed_heartbeats': 0, 'is_active': True}}
        self.heartbeat_timeout = 15  # segundos (ex: 3 * intervalo do nó de 5s)
        self.max_missed_heartbeats = 3
        self.current_leader_id = self.node_id  # Inicialmente, o próprio nó é o líder
        self.is_active = True  # Estado de atividade do líder

        # Chandy-Lamport related
        self.current_snapshot_data = {}  # {snapshot_id: {'leader_state':..., 'node_states': {}, 'channel_states': {}, 'markers_received': {}}}
        self.pending_snapshots = {}  # {snapshot_id: set of nodes from which to receive partial snapshots}

        # Flask app para autenticação
        self.auth_app = Flask(__name__)
        self._setup_auth_routes()

        # Inicializa o status de todos os nós (exceto o próprio líder)
        for nid in self.other_nodes_ids:
            self.node_status[nid] = {
                'last_seen': time.time(),
                'missed_heartbeats': 0,
                'is_active': True
            }
        print(f"[{self.node_id}] Leader initialized.")

    def _setup_auth_routes(self):
        """Configura as rotas da API de autenticação Flask."""
        @self.auth_app.route('/login', methods=['POST'])
        def login():
            data = request.get_json() or {}
            username = data.get('username')
            password = data.get('password')

            user = USERS_DB.get(username)
            if user and user["password"] == password:
                token_data = {"sub": username}
                token = self._create_access_token(token_data)
                return jsonify({"access_token": token, "token_type": "bearer"}), 200
            return jsonify({"detail": "Invalid credentials"}), 401

    def _create_access_token(self, data: dict):
        """Cria um JSON Web Token (JWT)."""
        to_encode = data.copy()
        expire = datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(minutes=ACCESS_TOKEN_EXPIRE_MINUTES)
        to_encode.update({"exp": expire.timestamp()})
        encoded_jwt = jwt.encode(to_encode, SECRET_KEY, algorithm=ALGORITHM)
        return encoded_jwt

    def _verify_token(self, token: str):
        """Verifica a validade de um JWT."""
        try:
            payload = jwt.decode(token, SECRET_KEY, algorithms=[ALGORITHM])
            username: str = payload.get("sub")
            if username is None:
                return None
            return {"username": username}
        except InvalidTokenError:
            return None
        except Exception as e:
            print(f"[{self.node_id}] Erro inesperado na verificação do token: {e}")
            return None

    def start_auth_server(self):
        """Inicia o servidor HTTP Flask para autenticação."""
        print(f"[{self.node_id}] Auth Server starting on {self.auth_host}:{self.auth_port}")
        # Usar 0.0.0.0 para que seja acessível de fora do localhost em VMs/Docker
        self.auth_app.run(host='0.0.0.0', port=self.auth_port, debug=False, use_reloader=False)

    def start_tcp_server(self):
        """Inicia um servidor TCP para o líder para mensagens de controle."""
        server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        server_socket.bind((self.tcp_host, self.tcp_port))
        server_socket.listen(5)
        print(f"[{self.node_id}] TCP Server listening on {self.tcp_host}:{self.tcp_port}")
        while self.is_active:
            try:
                conn, addr = server_socket.accept()
                threading.Thread(target=self.handle_client_connection, args=(conn, addr), daemon=True).start()
            except Exception as e:
                print(f"[{self.node_id}] Erro no servidor TCP: {e}")
                break

    def handle_client_connection(self, conn, addr):
        """Lida com a comunicação de um cliente TCP conectado."""
        try:
            while True:
                data = conn.recv(4096).decode('utf-8')
                if not data:
                    break
                try:
                    message = json.loads(data)
                    self.handle_incoming_tcp_message(message, addr)
                except json.JSONDecodeError:
                    print(f"[{self.node_id}] Erro ao decodificar JSON de {addr}: {data}")
        except Exception as e:
            print(f"[{self.node_id}] Erro na comunicação TCP com {addr}: {e}")
        finally:
            conn.close()

    def handle_incoming_tcp_message(self, message, sender_addr):
        """Processa mensagens TCP recebidas e as encaminha para o manipulador correto."""
        sender_id = message.get("sender_id", "unknown")

        # Atualiza o relógio de Lamport ao receber qualquer mensagem
        self.lamport_clock.update_on_receive(message["lamport_timestamp"])

        print(f"[{self.node_id}][Lamport: {self.lamport_clock.get_time()}] Received {message['type']} from {sender_id}")

        if message["type"] == "HEARTBEAT":
            self.receive_heartbeat(message)
        elif message["type"] == "ELECTION":
            self.receive_election_message(message)
        elif message["type"] == "OK":
            self.receive_ok_message(message)
        elif message["type"] == "COORDINATOR":
            self.receive_coordinator_message(message)
        elif message["type"] == "MARKER":
            # Líder também pode receber MARKERs de outros nós
            self.handle_marker_message(message, sender_id)
        elif message["type"] == "PARTIAL_SNAPSHOT":
            self.receive_partial_snapshot(message["snapshot_id"], sender_id, message["data"])
        else:
            print(f"[{self.node_id}] Tipo de mensagem desconhecido: {message['type']}")

    # --- Heartbeat and Failure Detection ---
    def receive_heartbeat(self, heartbeat_msg):
        """Processa uma mensagem de heartbeat recebida."""
        sender_id = heartbeat_msg["sender_id"]
        # Lamport clock updated in handle_incoming_tcp_message

        # Atualiza o status do nó que enviou o heartbeat
        if sender_id in self.node_status:
            self.node_status[sender_id] = {
                'last_seen': time.time(),
                'missed_heartbeats': 0,
                'is_active': True
            }
        else:  # Novo nó ou nó não monitorado previamente
            self.node_status[sender_id] = {
                'last_seen': time.time(),
                'missed_heartbeats': 0,
                'is_active': True
            }
            self.other_nodes_ids.append(sender_id) # Adiciona ao monitoramento

    def check_node_health(self):
        """Verifica periodicamente a saúde dos nós e detecta falhas."""
        for node_id, status in list(self.node_status.items()):  # Usar list() para permitir modificação durante iteração
            if time.time() - status['last_seen'] > self.heartbeat_timeout:
                status['missed_heartbeats'] += 1
                if status['missed_heartbeats'] >= self.max_missed_heartbeats:
                    if status['is_active']:
                        print(f"[{self.node_id}] Node {node_id} considered INACTIVE after {status['missed_heartbeats']} missed heartbeats.")
                        status['is_active'] = False
                        # Acionar eleição de líder se o nó inativo for o líder atual
                        if node_id == self.current_leader_id:
                            print(f"[{self.node_id}] Detected current leader ({self.current_leader_id}) failure. Initiating election.")
                            self.initiate_election()  # Aciona a eleição de líder
                else:
                    print(f"[{self.node_id}] Node {node_id} missed heartbeat {status['missed_heartbeats']}/{self.max_missed_heartbeats}")
            else:
                status['missed_heartbeats'] = 0
                status['is_active'] = True

    def start_health_checker(self):
        """Inicia uma thread para verificar a saúde dos nós periodicamente."""
        threading.Thread(target=self._health_check_loop, daemon=True).start()

    def _health_check_loop(self):
        """Loop que verifica a saúde dos nós em intervalos regulares."""
        while self.is_active:
            self.check_node_health()
            time.sleep(self.heartbeat_timeout / self.max_missed_heartbeats)  # Verifica mais frequentemente

    # --- Bully Algorithm (Leader's perspective) ---
    def initiate_election(self):
        """
        O líder pode iniciar uma eleição se detectar sua própria falha (simulada)
        ou se precisar reconfirmar sua liderança.
        Para este exemplo, o líder *não* inicia uma eleição para si mesmo,
        mas sim espera que outros nós o elejam ou que ele se reestabeleça.
        A lógica de eleição para o líder é mais sobre *receber* mensagens de eleição
        e *enviar* mensagens de COORDENADOR se ele for o maior ID e estiver ativo.
        """
        print(f"[{self.node_id}] I am the current leader. If I detect my own failure, other nodes should initiate election.")
        # Para este projeto, o líder simplesmente reafirma sua liderança.
        self.become_coordinator()

    def receive_election_message(self, message):
        """Processa uma mensagem de ELECTION recebida."""
        sender_id = message["sender_id"]

        ok_msg = {
            "type": "OK",
            "sender_id": self.node_id,
            "lamport_timestamp": self.lamport_clock.update_on_send()
        }
        send_tcp_message(sender_id, ok_msg)

        # O líder também envia uma mensagem de COORDENADOR para todos para re-afirmar sua presença
        self.become_coordinator()

    def receive_ok_message(self, message):
        """Líder não espera OK de outros nós, mas pode receber se ele iniciou uma eleição (não o caso aqui)."""
        sender_id = message["sender_id"]
        print(f"[{self.node_id}] Received OK from {sender_id}. (Unexpected for leader, but noted).")

    def receive_coordinator_message(self, message):
        """Processa uma mensagem COORDINATOR recebida."""
        leader_id = message["leader_id"]
        if leader_id != self.node_id:
            print(f"[{self.node_id}] Acknowledges new leader: {leader_id}. (I am no longer the leader).")
            self.current_leader_id = leader_id
        else:
            print(f"[{self.node_id}] Confirmed as leader: {leader_id}.")
            self.current_leader_id = leader_id

    def become_coordinator(self):
        """O líder se declara o coordenador e notifica a todos."""
        self.current_leader_id = self.node_id
        self.lamport_clock.increment()
        print(f"[{self.node_id}][Lamport: {self.lamport_clock.get_time()}] IS THE COORDINATOR!")

        coordinator_msg = {
            "type": "COORDINATOR",
            "leader_id": self.node_id,
            "lamport_timestamp": self.lamport_clock.get_time()
        }
        # Enviar COORDINATOR para todos os outros nós
        for node_id_target in self.all_node_ids:
            if node_id_target != self.node_id:
                send_tcp_message(node_id_target, coordinator_msg)

    # --- Resource Collection and Global State Aggregation ---
    def get_node_status(self, node_id):
        """
        Função cliente gRPC para obter o status de recursos de um nó.
        O líder chama esta função para cada nó.
        """
        node_address = get_node_address(node_id, "grpc")
        if not node_address:
            print(f"[{self.node_id}] Erro: Endereço gRPC para {node_id} não encontrado.")
            return None

        # node_address é (host, porta)
        target_addr_str = f"{node_address[0]}:{node_address[1]}"
        with grpc.insecure_channel(target_addr_str) as channel:
            stub = monitor_pb2_grpc.MonitorServiceStub(channel)
            request = monitor_pb2.ResourceRequest(node_id=self.node_id, lamport_timestamp=self.lamport_clock.update_on_send())
            try:
                response = stub.GetStatus(request, timeout=5)
                self.lamport_clock.update_on_receive(response.lamport_timestamp)
                return {
                    'node_id': node_id,
                    'cpu_usage': response.cpu_usage,
                    'memory_usage': response.memory_usage,
                    'uptime': response.uptime,
                    'lamport_timestamp': response.lamport_timestamp
                }
            except grpc.RpcError as e:
                try:
                    details = e.details()
                except Exception:
                    details = str(e)
                print(f"[{self.node_id}] Error getting status from {node_id}: {details}")
                return None

    def collect_and_aggregate_global_state(self):
        """
        Coleta dados de todos os nós ativos e agrega o estado global.
        Também inicia um snapshot Chandy-Lamport.
        """
        if self.current_leader_id != self.node_id:
            print(f"[{self.node_id}] Not the current leader. Skipping resource collection.")
            return

        print(f"[{self.node_id}] Starting global state collection and snapshot initiation...")

        # Inicia um novo snapshot Chandy-Lamport
        snapshot_id = str(uuid.uuid4())
        self.initiate_snapshot(snapshot_id)

        # Coleta de recursos via gRPC
        global_state = {
            "leader_id": self.node_id,
            "lamport_timestamp": self.lamport_clock.get_time(),
            "nodes_data": {},
            "snapshot_id": snapshot_id
        }

        active_nodes_for_collection = [nid for nid, status in self.node_status.items() if status['is_active']]

        for node_id in active_nodes_for_collection:
            node_data = self.get_node_status(node_id)
            if node_data:
                global_state["nodes_data"][node_id] = node_data

        print(f"[{self.node_id}] Aggregated global state (gRPC data): {global_state}")
        self.send_multicast_status(global_state)

    # --- Chandy-Lamport Algorithm Implementation (Leader's role) ---
    def get_current_local_state(self):
        """Simula a coleta de recursos locais do líder."""
        cpu_usage = psutil.cpu_percent(interval=0.5)
        memory_info = psutil.virtual_memory()
        memory_usage = memory_info.percent
        uptime_seconds = time.time() - psutil.boot_time()
        uptime_str = str(time.strftime("%H:%M:%S", time.gmtime(uptime_seconds)))
        return {"cpu_usage": cpu_usage, "memory_usage": memory_usage, "uptime": uptime_str}

    def initiate_snapshot(self, snapshot_id):
        """
        Inicia o algoritmo Chandy-Lamport para capturar um snapshot global.
        """
        self.lamport_clock.increment()  # Evento local: iniciação do snapshot

        self.current_snapshot_data[snapshot_id] = {
            'leader_state': self.get_current_local_state(),
            'node_states': {},
            'channel_states': {},
            'markers_received': {nid: False for nid in self.other_nodes_ids},
            'recording_channels': {nid: [] for nid in self.other_nodes_ids}
        }
        self.pending_snapshots[snapshot_id] = set(self.other_nodes_ids)

        print(f"[{self.node_id}] Initiated snapshot {snapshot_id} at Lamport time {self.lamport_clock.get_time()}")

        marker_message = {
            "type": "MARKER",
            "snapshot_id": snapshot_id,
            "sender_id": self.node_id,
            "lamport_timestamp": self.lamport_clock.update_on_send()
        }
        for node_id in list(self.node_status.keys()):
            send_tcp_message(node_id, marker_message)

    def receive_partial_snapshot(self, snapshot_id, node_id, partial_data):
        """
        Recebe a parte do snapshot de um nó e a agrega ao estado global.
        """
        if 'lamport_timestamp' in partial_data:
            self.lamport_clock.update_on_receive(partial_data['lamport_timestamp'])

        if snapshot_id in self.current_snapshot_data:
            self.current_snapshot_data[snapshot_id]['node_states'][node_id] = partial_data.get('local_state', {})
            for channel_id, messages in partial_data.get('channel_states', {}).items():
                self.current_snapshot_data[snapshot_id]['channel_states'][f"{node_id}_to_{channel_id}"] = messages

            if node_id in self.pending_snapshots[snapshot_id]:
                self.pending_snapshots[snapshot_id].remove(node_id)

            print(f"[{self.node_id}] Received partial snapshot from {node_id} for snapshot {snapshot_id}. Remaining: {len(self.pending_snapshots[snapshot_id])}")

            if not self.pending_snapshots[snapshot_id]:
                print(f"[{self.node_id}] Snapshot {snapshot_id} COMPLETO!")
                global_snapshot = {
                    "leader": self.current_snapshot_data[snapshot_id]['leader_state'],
                    "nodes": self.current_snapshot_data[snapshot_id]['node_states'],
                    "channels": self.current_snapshot_data[snapshot_id]['channel_states'],
                    "snapshot_id": snapshot_id,
                    "lamport_timestamp": self.lamport_clock.get_time()
                }
                print(f"[{self.node_id}] Consistent Global Snapshot for {snapshot_id}: {json.dumps(global_snapshot, indent=2)}")
                del self.current_snapshot_data[snapshot_id]
                del self.pending_snapshots[snapshot_id]
        else:
            print(f"[{self.node_id}] Received partial snapshot for unknown/completed snapshot_id: {snapshot_id}")

    def handle_marker_message(self, message, sender_id):
        """
        Líder também pode receber MARKERs. Se ele estiver no meio de um snapshot,
        ele pode precisar registrar mensagens em trânsito que chegam de outros nós.
        """
        snapshot_id = message["snapshot_id"]
        if snapshot_id in self.current_snapshot_data:
            print(f"[{self.node_id}] Received MARKER from {sender_id} for snapshot {snapshot_id}. (Leader already initiated).")
        else:
            print(f"[{self.node_id}] Received unexpected MARKER from {sender_id} for snapshot {snapshot_id}.")

    # --- Multicast Communication ---
    def send_multicast_status(self, global_state_data):
        """Envia o estado global de monitoramento para um grupo multicast UDP."""
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM, socket.IPPROTO_UDP)
        sock.setsockopt(socket.IPPROTO_IP, socket.IP_MULTICAST_TTL, 32)
        try:
            message = json.dumps(global_state_data).encode('utf-8')
            sock.sendto(message, (MULTICAST_GROUP, MULTICAST_PORT))
            print(f"[{self.node_id}] Sent global state via multicast to {MULTICAST_GROUP}:{MULTICAST_PORT}")
        except Exception as e:
            print(f"[{self.node_id}] Error sending multicast: {e}")
        finally:
            sock.close()

        def _leader_heartbeat_loop(self):
            """Envia LEADER_HEARTBEAT periodicamente para todos os nós."""
        while self.is_active:
            hb = {
                "type": "LEADER_HEARTBEAT",
                "sender_id": self.node_id,
                "lamport_timestamp": self.lamport_clock.update_on_send()
            }
            for node_id in list(self.node_status.keys()):
                send_tcp_message(node_id, hb)
            time.sleep(self.leader_hb_interval)


    def start_resource_collection_and_multicast(self):
        """Loop periódico para coletar recursos, iniciar snapshots e enviar via multicast."""
        while self.is_active:
            self.collect_and_aggregate_global_state()
            time.sleep(10)  # Coleta a cada 10 segundos

    def run(self):
        threading.Thread(target=self.start_tcp_server, daemon=True).start()
        threading.Thread(target=self.start_auth_server, daemon=True).start()
        threading.Thread(target=self.start_health_checker, daemon=True).start()
        threading.Thread(target=self.start_resource_collection_and_multicast, daemon=True).start()


        # dá um respiro pro TCP subir e anuncia liderança
        time.sleep(0.5)
        self.become_coordinator()

        try:
            while self.is_active:
                time.sleep(1)
        except KeyboardInterrupt:
            print(f"[{self.node_id}] Shutting down...")
            self.is_active = False
            sys.exit(0)


if __name__ == "__main__":
    leader = Leader("leader")
    leader.run()
