# Calculadora Distribuída — gRPC

Sistema de calculadora distribuída implementado com gRPC em Python,
cobrindo todos os tipos de RPC: **Unary**, **Client Streaming**,
**Server Streaming** e **Bidirecional**.

---

## Estrutura do Projeto

```
grpc_calculator/
├── calculator.proto          # Definição do serviço (Protocol Buffers)
├── calculator_pb2.py         # Gerado pelo compilador protoc
├── calculator_pb2_grpc.py    # Gerado pelo compilador protoc
├── server.py                 # Servidor gRPC
├── client.py                 # Cliente interativo (menu)
├── test_dois_clientes.py     # Validação com 2 clientes simultâneos
└── README.md
```

---

## Pré-requisitos

```bash
pip install grpcio grpcio-tools
```

---

## Como executar

### 1. Gerar os stubs Python (se necessário)

```bash
python -m grpc_tools.protoc -I. --python_out=. --grpc_python_out=. calculator.proto
```

### 2. Iniciar o servidor

```bash
python server.py
```

O servidor escuta por padrão em `localhost:50051`.

### 3. Iniciar um ou mais clientes interativos

```bash
# Terminal 2
python client.py

# Terminal 3 (cliente adicional)
python client.py
```

O cliente aceita um endereço opcional como argumento:

```bash
python client.py localhost:50051
```

### 4. Validação automática com 2 clientes simultâneos

```bash
python test_dois_clientes.py
```

O script sobe o servidor automaticamente, conecta dois clientes em
threads paralelas e executa todas as operações, exibindo os resultados
com cores distintas para cada cliente.

---

## Operações Implementadas

| RPC                  | Tipo                   | Descrição                                      |
|----------------------|------------------------|------------------------------------------------|
| `Somar`              | Unary                  | Retorna a + b                                  |
| `Subtrair`           | Unary                  | Retorna a - b                                  |
| `Multiplicar`        | Unary                  | Retorna a × b                                  |
| `Dividir`            | Unary                  | Retorna a ÷ b (trata divisão por zero)         |
| `CalcularPotencia`   | Unary                  | Retorna base^expoente                          |
| `CalcularRaizQuadrada` | Unary               | Retorna √n (trata n < 0)                       |
| `SomarStream`        | Client Streaming       | Soma um stream de N números                    |
| `GerarTabuada`       | Server Streaming       | Envia tabuada de 1 a 10                        |
| `CalcularMediaMovel` | Bidirectional Streaming| Média parcial a cada número recebido           |

---

## Validações de Erro

- **Divisão por zero** → retorna mensagem de erro no campo `erro` da resposta.
- **Raiz de número negativo** → retorna mensagem de erro.
- **Potência com resultado indefinido** → captura e retorna erro.
- **Servidor indisponível** → cliente detecta com timeout e exibe mensagem clara.
- **Interrupção de operação** → `KeyboardInterrupt` tratado no menu do cliente.
