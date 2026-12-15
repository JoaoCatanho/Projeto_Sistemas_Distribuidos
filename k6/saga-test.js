// Teste k6 da Parte II, Fase 2: padrão Saga orquestrado
// Correr (na raiz do projeto, com a stack do Docker Compose ligada):
//   docker compose --profile testing run --rm k6 run saga-test.js
//
// Usa só os endpoints do enunciado: POST /orders, GET /orders/{id},
// POST /inventory/stock, GET /inventory/{event_id}, POST /payments/configure-faults
// e GET /metrics de cada serviço.
//
// O que o enunciado pede e como o teste o faz:
//
// 1. "Configure um evento com apenas 20 bilhetes disponíveis."
//    setup: POST /inventory/stock deixa exatamente 20 bilhetes livres em EVENT_ID.
//
// 2. "Execute 1.000 VUs simultaneamente para comprar bilhetes para esse evento
//    no mesmo segundo."
//    Cenário "compras": 1000 VUs, 1 compra cada, todos a arrancar ao mesmo tempo.
//
// 3. "Verifique se exatamente 20 encomendas foram concluídas com sucesso enquanto
//    980 passam por transações compensatórias."
//    Thresholds: exatamente 20 respostas 201 e exatamente 980 Sagas falhadas.
//      - 409: o stock já tinha acabado; a Saga aborta no 1.º passo e não há
//        nada a compensar (a reserva nunca aconteceu);
//      - 502/503: o bilhete foi reservado mas o pagamento falhou; a compensação
//        POST /inventory/release devolve-o ao stock e outro comprador pode
//        ficar com ele.
//    O Payment fica com PAYMENT_ERROR_RATE de falhas (30%) para que algumas
//    Sagas cheguem a reservar e tenham de ser compensadas.
//
// 4. "Valide a consistência dos dados entre bases de dados de Inventory, Payment
//    e Order após o teste, e compare a latência de execução das Sagas
//    bem-sucedidas versus as compensadas."
//    - Order: cada compra com 201 é lida com GET /orders/{id} e tem de estar
//      CONFIRMED.
//    - teardown: compara o que cada serviço registou durante o teste
//      (diferença das métricas /metrics entre o início e o fim, mais o stock):
//        Order     sagas concluídas == 20, abortadas == falhadas, compensações OK
//        Inventory bilhetes vendidos == 20 e reservas - libertações == 20
//        Payment   pagamentos com sucesso (201) == 20
//    - Latências no resumo do k6: saga_latencia_sucesso vs saga_latencia_compensada
//      (e saga_latencia_abortada para as 409).
//    Como o Order repete o pagamento até 3 vezes, com 30% de falhas quase todos
//    os pagamentos acabam por passar e a rajada gera poucas Sagas compensadas.
//    Para haver sempre Sagas compensadas para comparar, o cenário "compensacoes"
//    faz a seguir 10 compras noutro evento (COMPENSACAO_EVENT_ID) com o Payment
//    sempre a falhar. Não entra nas contas dos 20/980. Como o circuit breaker
//    abre nessa fase, o teardown espera que volte a fechar antes de terminar.
//
// Fala diretamente com os serviços (order:8002, ...), NÃO com o API Gateway,
// porque o rate limiter (5 pedidos/s por IP) cortaria quase tudo com 429.

import http from 'k6/http';
import { check, sleep } from 'k6';
import { Counter, Trend } from 'k6/metrics';

const ORDER_URL = __ENV.ORDER_URL || 'http://order:8002';
const INVENTORY_URL = __ENV.INVENTORY_URL || 'http://inventory:8005';
const PAYMENT_URL = __ENV.PAYMENT_URL || 'http://payment:8003';
const EVENT_ID = __ENV.EVENT_ID || 'evt-104';                         // tem de existir no Catalog
const COMPENSACAO_EVENT_ID = __ENV.COMPENSACAO_EVENT_ID || 'evt-103'; // idem
const BILHETES = 20;
const VUS = 1000;
const COMPENSACOES = 10;
const PAYMENT_ERROR_RATE = Number(__ENV.PAYMENT_ERROR_RATE || 0.3);
const CB_TEMPO_ABERTO = 15; // segundos que o circuit breaker do Order fica OPEN

const confirmadas = new Counter('saga_201_confirmadas');
const falhadas = new Counter('saga_falhadas');
const abortadas = new Counter('saga_409_abortadas_sem_stock');
const compensadas = new Counter('saga_502_503_compensadas');
const outras = new Counter('saga_outras_respostas');
const medidas = new Counter('compensacoes_medidas');

const latSucesso = new Trend('saga_latencia_sucesso', true);
const latCompensada = new Trend('saga_latencia_compensada', true);
const latAbortada = new Trend('saga_latencia_abortada', true);

export const options = {
  scenarios: {
    compras: {
      executor: 'per-vu-iterations',
      vus: VUS,
      iterations: 1,
      maxDuration: '25s',
      exec: 'comprar',
    },
    compensacoes: {
      executor: 'per-vu-iterations',
      vus: 1,
      iterations: COMPENSACOES,
      startTime: '30s', // depois de a rajada terminar
      exec: 'comprarComPagamentoAvariado',
    },
  },
  thresholds: {
    saga_201_confirmadas: [`count==${BILHETES}`],
    saga_falhadas: [`count==${VUS - BILHETES}`],
    saga_outras_respostas: ['count==0'],
    compensacoes_medidas: [`count==${COMPENSACOES}`],
    checks: ['rate==1'], // inclui as verificações de consistência do teardown
  },
  teardownTimeout: '1m',
  summaryTrendStats: ['count', 'avg', 'med', 'p(95)', 'max'],
};

const json = { headers: { 'Content-Type': 'application/json' } };

// ---------- auxiliares ----------

function stock(eventId) {
  const r = http.get(`${INVENTORY_URL}/inventory/${eventId}`);
  return r.status === 200 ? r.json() : null;
}

// Deixa "livres" bilhetes disponíveis: os de testes anteriores continuam
// reservados (compras confirmadas), por isso o total é "reservados + livres".
function definirStock(eventId, livres) {
  const atual = stock(eventId);
  const reservados = atual ? atual.total_tickets - atual.available_tickets : 0;
  const r = http.post(`${INVENTORY_URL}/inventory/stock`,
    JSON.stringify({ event_id: eventId, total_tickets: reservados + livres }), json);
  if (![200, 201].includes(r.status)) {
    throw new Error(`Não consegui definir o stock de ${eventId}: ${r.status} ${r.body}`);
  }
}

function configurarPayment(errorRate) {
  http.post(`${PAYMENT_URL}/payments/configure-faults`, JSON.stringify({ error_rate: errorRate }), json);
}

function comprarBilhete(eventId) {
  return http.post(`${ORDER_URL}/orders`, JSON.stringify({
    costumer_id: `cliente-${__VU}`,
    event_id: eventId,
    tickets_quantity: 1,
    email: `cliente-${__VU}@ticketmei.pt`,
  }), { headers: json.headers, timeout: '60s' });
}

// Soma as séries de uma métrica do Prometheus que tenham as etiquetas pedidas.
function metrica(texto, nome, etiquetas = {}) {
  let total = 0;
  for (const linha of texto.split('\n')) {
    if (!linha.startsWith(nome)) continue;
    const m = linha.match(/^([a-zA-Z_:][a-zA-Z0-9_:]*)(\{[^}]*\})?\s+(\S+)/);
    if (!m || m[1] !== nome) continue;
    const labels = m[2] || '';
    if (Object.entries(etiquetas).every(([k, v]) => labels.includes(`${k}="${v}"`))) {
      total += Number(m[3]);
    }
  }
  return total;
}

// Contadores de cada serviço, lidos do /metrics de cada um.
function contadores() {
  const order = http.get(`${ORDER_URL}/metrics`).body;
  const inventory = http.get(`${INVENTORY_URL}/metrics`).body;
  const payment = http.get(`${PAYMENT_URL}/metrics`).body;
  return {
    sagasIniciadas: metrica(order, 'saga_transactions_initiated_total'),
    sagasConcluidas: metrica(order, 'saga_transactions_success_total'),
    sagasAbortadas: metrica(order, 'saga_transactions_aborted_total'),
    compensacoesOk: metrica(order, 'saga_compensations_executed_total', { outcome: 'success' }),
    compensacoesFalhadas: metrica(order, 'saga_compensations_executed_total', { outcome: 'failed' }),
    reservas: metrica(inventory, 'inventory_reservations_total', { outcome: 'reserved' }),
    libertacoes: metrica(inventory, 'inventory_releases_total', { outcome: 'released' }),
    pagamentosOk: metrica(payment, 'payment_requests_total', { http_status: '201' }),
  };
}

// ---------- teste ----------

export function setup() {
  definirStock(EVENT_ID, BILHETES);
  definirStock(COMPENSACAO_EVENT_ID, COMPENSACOES + 1);
  const livres = stock(EVENT_ID).available_tickets;
  if (livres !== BILHETES) throw new Error(`Esperava ${BILHETES} bilhetes livres, há ${livres}`);
  configurarPayment(PAYMENT_ERROR_RATE);
  console.log(`>>> ${EVENT_ID}: ${livres} bilhetes livres, ${VUS} compradores em simultâneo, ` +
    `Payment com ${PAYMENT_ERROR_RATE * 100}% de falhas`);
  return { livresAntes: livres, antes: contadores() };
}

// Cenário "compras": a rajada de 1000 compradores
export function comprar() {
  const res = comprarBilhete(EVENT_ID);
  const ms = res.timings.duration;
  if (res.status === 201) {
    confirmadas.add(1);
    latSucesso.add(ms);
    // Consistência no Order: a compra ficou mesmo CONFIRMED na OrderDB
    const id = res.json('id');
    const lida = http.get(`${ORDER_URL}/orders/${id}`);
    check(lida, { 'Order: compra com 201 está CONFIRMED': (r) => r.json('status') === 'CONFIRMED' });
  } else if (res.status === 409) {
    falhadas.add(1);
    abortadas.add(1);
    latAbortada.add(ms);
  } else if (res.status === 502 || res.status === 503) {
    falhadas.add(1);
    compensadas.add(1);
    latCompensada.add(ms);
  } else {
    outras.add(1);
  }
  check(res, {
    'resposta da Saga (201, 409, 502 ou 503)': (r) => [201, 409, 502, 503].includes(r.status),
  });
}

// Cenário "compensacoes": Sagas que reservam e são sempre compensadas
export function comprarComPagamentoAvariado() {
  if (__ITER === 0) configurarPayment(1);
  const res = comprarBilhete(COMPENSACAO_EVENT_ID);
  if (res.status === 502 || res.status === 503) {
    medidas.add(1);
    latCompensada.add(res.timings.duration);
  }
  check(res, { 'compensação: Saga compensada (502 ou 503)': (r) => [502, 503].includes(r.status) });
}

export function teardown(data) {
  configurarPayment(0); // Payment volta ao normal

  // --- Consistência entre Order, Inventory e Payment ---
  const depois = contadores();
  const d = {};
  for (const k of Object.keys(depois)) d[k] = depois[k] - data.antes[k];
  const vendidos = data.livresAntes - stock(EVENT_ID).available_tickets;
  const livresComp = stock(COMPENSACAO_EVENT_ID).available_tickets;
  const total = VUS + COMPENSACOES;

  console.log('>>> Consistência entre serviços (o que cada um registou durante o teste)');
  console.log(`    Order:     ${d.sagasIniciadas} Sagas iniciadas, ${d.sagasConcluidas} concluídas, ` +
    `${d.sagasAbortadas} abortadas, ${d.compensacoesOk} compensações OK, ` +
    `${d.compensacoesFalhadas} falhadas`);
  console.log(`    Inventory: ${d.reservas} reservas, ${d.libertacoes} libertações; ` +
    `${vendidos} bilhetes vendidos em ${EVENT_ID}`);
  console.log(`    Payment:   ${d.pagamentosOk} pagamentos com sucesso`);

  check(null, {
    'Order: 1010 Sagas iniciadas (1000 + 10 da fase de compensações)': () =>
      d.sagasIniciadas === total,
    'Order: exatamente 20 Sagas concluídas': () => d.sagasConcluidas === BILHETES,
    'Order: todas as outras Sagas abortadas (990)': () => d.sagasAbortadas === total - BILHETES,
    'Order: nenhuma compensação falhou': () => d.compensacoesFalhadas === 0,
    'Inventory: exatamente 20 bilhetes vendidos, 0 livres (sem overbooking)': () =>
      vendidos === BILHETES,
    'Inventory: reservas - libertações == 20 (só ficam os bilhetes pagos)': () =>
      d.reservas - d.libertacoes === BILHETES,
    'Inventory: cada compensação do Order libertou um bilhete': () =>
      d.libertacoes === d.compensacoesOk,
    'Inventory: os 10 bilhetes da fase de compensações voltaram ao stock': () =>
      livresComp === COMPENSACOES + 1,
    'Payment: exatamente 20 pagamentos com sucesso': () => d.pagamentosOk === BILHETES,
  });

  // O circuit breaker abriu no cenário "compensacoes": espera que volte a fechar,
  // para a próxima execução (ou o teste do circuit breaker) começar limpa.
  console.log(`>>> A aguardar ${CB_TEMPO_ABERTO + 1} s para o circuit breaker voltar a fechar`);
  sleep(CB_TEMPO_ABERTO + 1);
  const fecho = comprarBilhete(COMPENSACAO_EVENT_ID);
  check(fecho, { 'circuit breaker voltou a fechar (compra seguinte: 201)': (r) => r.status === 201 });
}
