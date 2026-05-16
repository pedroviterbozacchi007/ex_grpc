"""
╔══════════════════════════════════════════════════════════╗
║         Servidor gRPC — Calculadora Distribuída          ║
╚══════════════════════════════════════════════════════════╝
Implementa todas as operações definidas em calculator.proto:
  • Unary:                Somar, Subtrair, Multiplicar, Dividir,
                          CalcularPotencia, CalcularRaizQuadrada
  • Client Streaming:     SomarStream
  • Server Streaming:     GerarTabuada
  • Bidirecional:         CalcularMediaMovel
"""

import math
import time
import logging
import concurrent.futures

import grpc
import calculator_pb2 as pb2
import calculator_pb2_grpc as pb2_grpc

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [SERVER] %(levelname)s — %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger(__name__)


# ══════════════════════════════════════════════════════════
#  Implementação do Serviço
# ══════════════════════════════════════════════════════════

class CalculadoraServicer(pb2_grpc.CalculadoraServicer):

    # ── helpers ──────────────────────────────────────────

    def _ok(self, valor: float) -> pb2.Resultado:
        return pb2.Resultado(valor=valor, erro="")

    def _err(self, msg: str) -> pb2.Resultado:
        return pb2.Resultado(valor=0.0, erro=msg)

    def _log_unary(self, op: str, **kwargs):
        params = ", ".join(f"{k}={v}" for k, v in kwargs.items())
        log.info("%-22s ← %s", op, params)

    # ── Unary RPCs ────────────────────────────────────────

    def Somar(self, request, context):
        self._log_unary("Somar", a=request.a, b=request.b)
        return self._ok(request.a + request.b)

    def Subtrair(self, request, context):
        self._log_unary("Subtrair", a=request.a, b=request.b)
        return self._ok(request.a - request.b)

    def Multiplicar(self, request, context):
        self._log_unary("Multiplicar", a=request.a, b=request.b)
        return self._ok(request.a * request.b)

    def Dividir(self, request, context):
        self._log_unary("Dividir", a=request.a, b=request.b)
        if request.b == 0:
            log.warning("Dividir — divisão por zero!")
            return self._err("Erro: divisão por zero não é permitida.")
        return self._ok(request.a / request.b)

    def CalcularPotencia(self, request, context):
        self._log_unary("CalcularPotencia", base=request.base, exp=request.expoente)
        try:
            resultado = math.pow(request.base, request.expoente)
            if math.isnan(resultado) or math.isinf(resultado):
                return self._err("Erro: resultado indefinido para esses valores.")
            return self._ok(resultado)
        except Exception as exc:
            return self._err(f"Erro: {exc}")

    def CalcularRaizQuadrada(self, request, context):
        self._log_unary("CalcularRaizQuadrada", valor=request.valor)
        if request.valor < 0:
            return self._err("Erro: raiz quadrada de número negativo não é real.")
        return self._ok(math.sqrt(request.valor))

    # ── Client Streaming ──────────────────────────────────

    def SomarStream(self, request_iterator, context):
        """Recebe um stream de números e devolve a soma total."""
        total = 0.0
        count = 0
        for msg in request_iterator:
            total += msg.valor
            count += 1
            log.info("SomarStream   ← parcial #%d  valor=%.4g  acum=%.4g",
                     count, msg.valor, total)
        log.info("SomarStream   → soma total=%.4g  (%d números)", total, count)
        return self._ok(total)

    # ── Server Streaming ──────────────────────────────────

    def GerarTabuada(self, request, context):
        """Recebe um número e emite 10 resultados (tabuada de 1 a 10)."""
        n = request.valor
        log.info("GerarTabuada  ← n=%.4g", n)
        for i in range(1, 11):
            resultado = n * i
            log.info("GerarTabuada  → %g x %d = %g", n, i, resultado)
            yield pb2.ResultadoTabuada(multiplicador=i, resultado=resultado)
            time.sleep(0.05)   # simula latência realista

    # ── Bidirectional Streaming ───────────────────────────

    def CalcularMediaMovel(self, request_iterator, context):
        """
        Para cada número recebido, calcula a média de todos os números
        vistos até agora e envia de volta ao cliente.
        """
        soma = 0.0
        count = 0
        for msg in request_iterator:
            soma += msg.valor
            count += 1
            media = soma / count
            log.info("MediaMovel    ← valor=%.4g  media_parcial=%.4g", msg.valor, media)
            yield self._ok(media)


# ══════════════════════════════════════════════════════════
#  Bootstrap
# ══════════════════════════════════════════════════════════

def serve(host: str = "[::]:50051"):
    server = grpc.server(
        concurrent.futures.ThreadPoolExecutor(max_workers=10),
        options=[
            ("grpc.max_send_message_length",    50 * 1024 * 1024),
            ("grpc.max_receive_message_length", 50 * 1024 * 1024),
        ],
    )
    pb2_grpc.add_CalculadoraServicer_to_server(CalculadoraServicer(), server)
    server.add_insecure_port(host)
    server.start()

    print("=" * 58)
    print("  Servidor gRPC — Calculadora Distribuída")
    print(f"  Escutando em  {host}")
    print("  Pressione Ctrl+C para encerrar.")
    print("=" * 58)

    try:
        server.wait_for_termination()
    except KeyboardInterrupt:
        log.info("Encerrando servidor…")
        server.stop(grace=5)


if __name__ == "__main__":
    serve()
