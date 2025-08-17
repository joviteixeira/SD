# src/client.py
import socket
import struct
import json
import threading
import time
import requests # Para comunicação HTTP com o servidor de autenticação
import sys

from common_utils import NODE_MAP, MULTICAST_GROUP, MULTICAST_PORT, get_node_address

class MonitorClient:
    def __init__(self):
        self.leader_auth_address = get_node_address("leader", "auth")
        self.multicast_group = MULTICAST_GROUP
        self.multicast_port = MULTICAST_PORT
        self.auth_token = None
        self.is_active = True

    def authenticate(self, username, password):
        auth_host, auth_port = self.leader_auth_address  # ('127.0.0.1', 5002)
        auth_url = f"http://{auth_host}:{auth_port}/login"

        try:
            response = requests.post(auth_url, json={"username": username, "password": password})
            response.raise_for_status() # Levanta exceção para status de erro HTTP
            token_data = response.json()
            self.auth_token = token_data.get("access_token")
            print(f"[Client] Autenticação bem-sucedida. Token recebido: {self.auth_token[:10]}...")
            return True
        except requests.exceptions.ConnectionError:
            print(f"[Client] Erro de conexão ao servidor de autenticação em {auth_url}. O líder está ativo?")
            return False
        except requests.exceptions.HTTPError as e:
            print(f"[Client] Erro de autenticação: {e.response.status_code} - {e.response.json().get('detail', 'Unknown error')}")
            return False
        except Exception as e:
            print(f"[Client] Erro inesperado na autenticação: {e}")
            return False

    def start_multicast_receiver(self):
        """
        Inicia um receptor UDP multicast para receber atualizações do estado global.
        """
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM, socket.IPPROTO_UDP)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)

        sock.bind(('', self.multicast_port))

        mreq = struct.pack("=4sl", socket.inet_aton(self.multicast_group), socket.INADDR_ANY)
        sock.setsockopt(socket.IPPROTO_IP, socket.IP_ADD_MEMBERSHIP, mreq)

        print(f"[Client] Listening for multicast on {self.multicast_group}:{self.multicast_port}")
        while self.is_active:
            try:
                data, address = sock.recvfrom(4096) # Buffer maior para dados de snapshot
                global_state = json.loads(data.decode('utf-8'))

                # Em uma aplicação real, o cliente enviaria o token para o líder
                # para verificar se tem permissão para receber estes dados.
                # Para este exemplo, assumimos que se o cliente está rodando, ele está autorizado.
                # A validação do token é feita no líder antes do envio multicast.

                print(f"\n--- [Client] Received Global State Update ---")
                print(f"  Leader: {global_state.get('leader_id')}")
                print(f"  Lamport Timestamp: {global_state.get('lamport_timestamp')}")
                print(f"  Snapshot ID: {global_state.get('snapshot_id')}")
                print(f"  Nodes Data:")
                for node_id, data in global_state.get('nodes_data', {}).items():
                    print(f"    - {node_id}: CPU={data['cpu_usage']}%, Mem={data['memory_usage']}%, Uptime={data['uptime']} (Lamport: {data['lamport_timestamp']})")
                print(f"--------------------------------------------")

            except Exception as e:
                print(f"[Client] Error receiving multicast: {e}")
                time.sleep(1) # Evita loop rápido em caso de erro persistente

    def run(self):
        """Inicia o cliente."""
        print("[Client] Iniciando cliente de monitoramento.")

        # Autenticação
        authenticated = False
        while not authenticated:
            username = input("Digite o nome de usuário: ")
            password = input("Digite a senha: ")
            authenticated = self.authenticate(username, password)
            if not authenticated:
                print("Tentativa de autenticação falhou. Tente novamente.")
            time.sleep(1) # Pequena pausa para evitar spam de tentativas

        if self.auth_token:
            # Inicia o receptor multicast em uma thread separada
            threading.Thread(target=self.start_multicast_receiver, daemon=True).start()

            try:
                while True:
                    time.sleep(1) # Mantém o processo principal vivo
            except KeyboardInterrupt:
                print("[Client] Shutting down...")
                self.is_active = False
                sys.exit(0)
        else:
            print("[Client] Não foi possível obter um token de autenticação. Encerrando.")

if __name__ == "__main__":
    client = MonitorClient()
    client.run()