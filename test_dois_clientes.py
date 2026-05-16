"""
╔══════════════════════════════════════════════════════════╗
║   Validação — Servidor com 2 Clientes Simultâneos        ║
╚══════════════════════════════════════════════════════════╝
Inicia o servidor em background e executa dois clientes
concorrentes, cada um testando todas as operações.
A saída é colorida para facilitar a leitura.
"""

import math
import time
import threading
import subprocess
import sys
import os

import grpc
import calculator_pb2 as pb2
import calculator_pb2_grpc as pb2_grpc

# ── Cores ANSI ────────────────────────────────────────────
RESET  = "\033[0m"
BOLD   = "\033[1m"
VERDE  = "\033[32m"
AMARELO = "\033[33m"
AZUL   = "\033[34m"
MAGENTA = "\033[35m"
CIANO  = "\033[36m"
VERMELHO = "\033[31m"

CORES_CLIENTE = [AZUL, MAGENTA]

LINHA  = "─" * 60
LINHA2 = "═" * 60

# Sincroniza impressão entre threads
_lock = threading.Lock()

def log(cliente_id: int, msg: str):
    cor = CORES_CLIENTE[cliente_id % len(CORES_CLIENTE)]
    with _lock:
        print(f"{cor}[Cliente {cliente_id + 1}]{RESET} {msg}")

def titulo(msg: str):
    with _lock:
        print(f"\n{BOLD}{AMARELO}{LINHA2}")
        print(f"  {msg}")
        print(f"{LINHA2}{RESET}\n")

def secao(cliente_id: int, msg: str):
    cor = CORES_CLIENTE[cliente_id % len(CORES_CLIENTE)]
    with _lock:
        print(f"\n{cor}{BOLD}{'─'*50}")
        print(f"  Cliente {cliente_id + 1} — {msg}")
        print(f"{'─'*50}{RESET}")

def resultado_ok(cliente_id: int, operacao: str, valor, esperado=None):
    cor = CORES_CLIENTE[cliente_id % len(CORES_CLIENTE)]
    emoji = "✔"
    sufixo = ""
    if esperado is not None:
        if isinstance(esperado, float):
            ok = math.isclose(valor, esperado, rel_tol=1e-6)
        else:
            ok = (valor == esperado)
        sufixo = f"  (esperado: {esperado})" if ok else f"  {VERMELHO}✘ ERRO! Esperado: {esperado}{cor}"
        emoji = "✔" if ok else "✘"
    with _lock:
        print(f"  {cor}{emoji}  {operacao:<28} = {valor:>14g}{sufixo}{RESET}")

def resultado_erro(cliente_id: int, operacao: str, msg: str):
    cor = CORES_CLIENTE[cliente_id % len(CORES_CLIENTE)]
    with _lock:
        print(f"  {cor}⚠  {operacao:<28} → {msg}{RESET}")


# ══════════════════════════════════════════════════════════
#  Suite de Testes por Cliente
# ══════════════════════════════════════════════════════════

def executar_cliente(cliente_id: int, host: str):
    """Executa todos os testes para um cliente específico."""
    channel = grpc.insecure_channel(host)
    try:
        grpc.channel_ready_future(channel).result(timeout=8)
    except grpc.FutureTimeoutError:
        log(cliente_id, f"{VERMELHO}Não foi possível conectar ao servidor!{RESET}")
        return

    stub = pb2_grpc.CalculadoraStub(channel)
    log(cliente_id, f"{VERDE}Conectado com sucesso!{RESET}")
    time.sleep(cliente_id * 0.3)   # pequeno offset para intercalar logs

    try:
        # ── 1. Operações Unary ─────────────────────────────
        secao(cliente_id, "Operações Unary")

        # Somar
        r = stub.Somar(pb2.DoisNumeros(a=10, b=5))
        resultado_ok(cliente_id, "Somar(10, 5)", r.valor, 15)

        # Subtrair
        r = stub.Subtrair(pb2.DoisNumeros(a=10, b=5))
        resultado_ok(cliente_id, "Subtrair(10, 5)", r.valor, 5)

        # Multiplicar
        r = stub.Multiplicar(pb2.DoisNumeros(a=7, b=6))
        resultado_ok(cliente_id, "Multiplicar(7, 6)", r.valor, 42)

        # Dividir normal
        r = stub.Dividir(pb2.DoisNumeros(a=15, b=3))
        resultado_ok(cliente_id, "Dividir(15, 3)", r.valor, 5)

        # Dividir por zero
        r = stub.Dividir(pb2.DoisNumeros(a=10, b=0))
        if r.erro:
            resultado_erro(cliente_id, "Dividir(10, 0) [div/0]", r.erro)
        else:
            resultado_ok(cliente_id, "Dividir(10, 0) [div/0]", r.valor)

        # Potência
        r = stub.CalcularPotencia(pb2.Potencia(base=2, expoente=10))
        resultado_ok(cliente_id, "Potencia(2, 10)", r.valor, 1024)

        # Raiz quadrada
        r = stub.CalcularRaizQuadrada(pb2.UmNumero(valor=144))
        resultado_ok(cliente_id, "RaizQuadrada(144)", r.valor, 12)

        # Raiz de número negativo
        r = stub.CalcularRaizQuadrada(pb2.UmNumero(valor=-4))
        if r.erro:
            resultado_erro(cliente_id, "RaizQuadrada(-4) [erro]", r.erro)

        # ── 2. Client Streaming ────────────────────────────
        secao(cliente_id, "Client Streaming — SomarStream")

        numeros = [1, 2, 3, 4, 5, 6, 7, 8, 9, 10]   # soma = 55
        def gen_numeros():
            for n in numeros:
                yield pb2.UmNumero(valor=n)

        r = stub.SomarStream(gen_numeros())
        resultado_ok(cliente_id,
                     f"SomarStream({numeros})",
                     r.valor,
                     sum(numeros))

        # ── 3. Server Streaming ────────────────────────────
        secao(cliente_id, "Server Streaming — GerarTabuada")

        n_tabuada = 7
        log(cliente_id, f"Tabuada do {n_tabuada}:")
        for item in stub.GerarTabuada(pb2.UmNumero(valor=n_tabuada)):
            cor = CORES_CLIENTE[cliente_id % len(CORES_CLIENTE)]
            with _lock:
                print(f"  {cor}  {n_tabuada} × {item.multiplicador:2d} = {item.resultado:4g}{RESET}")

        # ── 4. Bidirectional Streaming ─────────────────────
        secao(cliente_id, "Bidirecional — CalcularMediaMovel")

        dados = [10.0, 20.0, 30.0, 40.0, 50.0]
        def gen_media():
            for v in dados:
                yield pb2.UmNumero(valor=v)

        log(cliente_id, "Médias móveis:")
        medias_esperadas = []
        acum = 0
        for i, d in enumerate(dados, 1):
            acum += d
            medias_esperadas.append(acum / i)

        for i, res in enumerate(stub.CalcularMediaMovel(gen_media())):
            if res.erro:
                resultado_erro(cliente_id, f"  Após {i+1} número(s)", res.erro)
            else:
                resultado_ok(cliente_id,
                             f"  Média após {i+1} nro(s)",
                             res.valor,
                             medias_esperadas[i])

    except grpc.RpcError as e:
        log(cliente_id, f"{VERMELHO}Erro gRPC [{e.code().name}]: {e.details()}{RESET}")
    finally:
        channel.close()
        log(cliente_id, f"{VERDE}Testes concluídos.{RESET}")


# ══════════════════════════════════════════════════════════
#  Main
# ══════════════════════════════════════════════════════════

def main():
    host = "localhost:50051"

    titulo("VALIDAÇÃO — 2 CLIENTES SIMULTÂNEOS | Calculadora gRPC")

    print(f"{BOLD}Iniciando servidor em background…{RESET}")
    servidor = subprocess.Popen(
        [sys.executable, "server.py"],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )

    # Aguarda o servidor subir
    time.sleep(1.5)
    if servidor.poll() is not None:
        print(f"{VERMELHO}Servidor encerrou prematuramente!{RESET}")
        out, err = servidor.communicate()
        print(err.decode())
        sys.exit(1)

    print(f"{VERDE}Servidor PID {servidor.pid} iniciado.{RESET}\n")

    # Inicia os dois clientes em threads paralelas
    threads = []
    for i in range(2):
        t = threading.Thread(target=executar_cliente, args=(i, host), daemon=True)
        threads.append(t)

    for t in threads:
        t.start()

    for t in threads:
        t.join()

    titulo("VALIDAÇÃO CONCLUÍDA")

    servidor.terminate()
    try:
        servidor.wait(timeout=5)
    except subprocess.TimeoutExpired:
        servidor.kill()

    print(f"{VERDE}Servidor encerrado.{RESET}")


if __name__ == "__main__":
    # Garante que o CWD é o diretório do script (proto stubs precisam ser importáveis)
    os.chdir(os.path.dirname(os.path.abspath(__file__)))
    main()
