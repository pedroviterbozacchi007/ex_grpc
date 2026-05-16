"""
╔══════════════════════════════════════════════════════════╗
║         Cliente gRPC — Calculadora Distribuída           ║
╚══════════════════════════════════════════════════════════╝
Menu interativo com validação de entrada e tratamento
de erros de conexão para todas as operações do servidor.
"""

import sys
import grpc
import calculator_pb2 as pb2
import calculator_pb2_grpc as pb2_grpc

# ══════════════════════════════════════════════════════════
#  Utilitários de UI
# ══════════════════════════════════════════════════════════

LINHA  = "─" * 54
LINHA2 = "═" * 54

def cabecalho(titulo: str):
    print(f"\n{LINHA2}")
    print(f"  {titulo}")
    print(LINHA2)

def secao(titulo: str):
    print(f"\n{LINHA}")
    print(f"  {titulo}")
    print(LINHA)

def ok(msg: str):
    print(f"  ✔  {msg}")

def erro(msg: str):
    print(f"  ✘  {msg}")

def info(msg: str):
    print(f"  ▸  {msg}")

def ler_float(prompt: str) -> float:
    """Lê um float com validação em loop."""
    while True:
        try:
            return float(input(f"  {prompt}: ").strip())
        except ValueError:
            erro("Valor inválido. Digite um número (ex: 3.14).")

def ler_inteiro(prompt: str, minimo: int = None, maximo: int = None) -> int:
    """Lê um inteiro com validação e limites opcionais."""
    while True:
        try:
            v = int(input(f"  {prompt}: ").strip())
            if minimo is not None and v < minimo:
                erro(f"O valor mínimo é {minimo}.")
                continue
            if maximo is not None and v > maximo:
                erro(f"O valor máximo é {maximo}.")
                continue
            return v
        except ValueError:
            erro("Valor inválido. Digite um número inteiro.")

def exibir_resultado(res: pb2.Resultado, label: str = "Resultado"):
    if res.erro:
        erro(res.erro)
    else:
        ok(f"{label} = {res.valor:,.6g}")


# ══════════════════════════════════════════════════════════
#  Operações
# ══════════════════════════════════════════════════════════

def op_somar(stub):
    secao("Soma")
    a = ler_float("Primeiro número (a)")
    b = ler_float("Segundo número  (b)")
    res = stub.Somar(pb2.DoisNumeros(a=a, b=b))
    exibir_resultado(res, f"{a} + {b}")

def op_subtrair(stub):
    secao("Subtração")
    a = ler_float("Minuendo  (a)")
    b = ler_float("Subtraendo (b)")
    res = stub.Subtrair(pb2.DoisNumeros(a=a, b=b))
    exibir_resultado(res, f"{a} - {b}")

def op_multiplicar(stub):
    secao("Multiplicação")
    a = ler_float("Fator a")
    b = ler_float("Fator b")
    res = stub.Multiplicar(pb2.DoisNumeros(a=a, b=b))
    exibir_resultado(res, f"{a} × {b}")

def op_dividir(stub):
    secao("Divisão")
    a = ler_float("Dividendo (a)")
    b = ler_float("Divisor   (b)")
    res = stub.Dividir(pb2.DoisNumeros(a=a, b=b))
    exibir_resultado(res, f"{a} ÷ {b}")

def op_potencia(stub):
    secao("Potência")
    base = ler_float("Base")
    exp  = ler_float("Expoente")
    res = stub.CalcularPotencia(pb2.Potencia(base=base, expoente=exp))
    exibir_resultado(res, f"{base}^{exp}")

def op_raiz(stub):
    secao("Raiz Quadrada")
    v = ler_float("Número")
    res = stub.CalcularRaizQuadrada(pb2.UmNumero(valor=v))
    exibir_resultado(res, f"√{v}")

def op_somar_stream(stub):
    secao("Soma via Client Streaming")
    n = ler_inteiro("Quantos números deseja somar?", minimo=1)

    def gerador():
        for i in range(1, n + 1):
            v = ler_float(f"  Número {i}/{n}")
            yield pb2.UmNumero(valor=v)

    res = stub.SomarStream(gerador())
    exibir_resultado(res, f"Soma de {n} números")

def op_tabuada(stub):
    secao("Tabuada via Server Streaming")
    n = ler_float("Número para a tabuada")
    print()
    for item in stub.GerarTabuada(pb2.UmNumero(valor=n)):
        info(f"{n:g}  ×  {item.multiplicador:2d}  =  {item.resultado:g}")

def op_media_movel(stub):
    secao("Média Móvel via Streaming Bidirecional")
    n = ler_inteiro("Quantos números deseja enviar?", minimo=1)

    def gerador():
        for i in range(1, n + 1):
            v = ler_float(f"  Número {i}/{n}")
            yield pb2.UmNumero(valor=v)

    print()
    idx = 0
    for res in stub.CalcularMediaMovel(gerador()):
        idx += 1
        if res.erro:
            erro(res.erro)
        else:
            ok(f"Média após {idx} número(s): {res.valor:,.6g}")


# ══════════════════════════════════════════════════════════
#  Menu Principal
# ══════════════════════════════════════════════════════════

MENU = """
  ┌─────────────────────────────────────────┐
  │        CALCULADORA DISTRIBUÍDA gRPC     │
  ├──────┬──────────────────────────────────┤
  │  [1] │ Somar                            │
  │  [2] │ Subtrair                         │
  │  [3] │ Multiplicar                      │
  │  [4] │ Dividir                          │
  │  [5] │ Potência                         │
  │  [6] │ Raiz Quadrada                    │
  ├──────┼──────────────────────────────────┤
  │  [7] │ Soma por Client Streaming        │
  │  [8] │ Tabuada por Server Streaming     │
  │  [9] │ Média Móvel Bidirecional         │
  ├──────┼──────────────────────────────────┤
  │  [0] │ Sair                             │
  └──────┴──────────────────────────────────┘"""

OPERACOES = {
    1: op_somar,
    2: op_subtrair,
    3: op_multiplicar,
    4: op_dividir,
    5: op_potencia,
    6: op_raiz,
    7: op_somar_stream,
    8: op_tabuada,
    9: op_media_movel,
}


# ══════════════════════════════════════════════════════════
#  Bootstrap
# ══════════════════════════════════════════════════════════

def main():
    host = "localhost:50051"
    if len(sys.argv) > 1:
        host = sys.argv[1]

    cabecalho(f"Conectando ao servidor gRPC em  {host}")

    channel = grpc.insecure_channel(
        host,
        options=[
            ("grpc.max_send_message_length",    50 * 1024 * 1024),
            ("grpc.max_receive_message_length", 50 * 1024 * 1024),
        ],
    )

    # Testa conexão antes de exibir o menu
    try:
        grpc.channel_ready_future(channel).result(timeout=5)
        ok("Conexão estabelecida com sucesso!\n")
    except grpc.FutureTimeoutError:
        erro(f"Não foi possível conectar ao servidor em {host}.")
        erro("Verifique se o servidor está em execução e tente novamente.")
        sys.exit(1)

    stub = pb2_grpc.CalculadoraStub(channel)

    while True:
        print(MENU)
        try:
            opcao = ler_inteiro("Escolha uma opção", minimo=0, maximo=9)
        except (EOFError, KeyboardInterrupt):
            print()
            break

        if opcao == 0:
            info("Encerrando cliente. Até logo!")
            break

        fn = OPERACOES.get(opcao)
        if fn is None:
            erro("Opção inválida.")
            continue

        try:
            fn(stub)
        except grpc.RpcError as e:
            erro(f"Erro gRPC [{e.code().name}]: {e.details()}")
        except (KeyboardInterrupt, EOFError):
            print()
            info("Operação cancelada pelo usuário.")

    channel.close()


if __name__ == "__main__":
    main()
