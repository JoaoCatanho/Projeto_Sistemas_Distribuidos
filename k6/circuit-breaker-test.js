// Teste k6 da Parte II, Fase 1: retry + circuit breaker
// Correr (na raiz do projeto, com a stack do Docker Compose ligada):
//   docker compose --profile testing run --rm k6 run circuit-breaker-test.js
//
// Usa só os endpoints do enunciado: POST /orders, POST /inventory/stock,
// GET /inventory/{event_id}, POST /payments/configure-faults e GET /metrics.
//
// O que o enunciado pede e como o teste o faz:
//
// 1. "Manter uma carga constante de 50 pedidos/s no POST /orders."
//    Cenário "compras": constant-arrival-rate de 50/s durante 5 minutos.
//    Antes, o setup garante bilhetes no Inventory (desde a Saga, uma compra sem
//    stock dava 404 e nunca chegava ao Payment).
//
// 2. "Injetar degradação no Payment a meio do teste (atraso de 10 segundos ou 80%
//    de respostas HTTP 500) durante 2 minutos e depois restaurar."
//    Cenário "avaria": ao minuto 1 põe 80% de erros 500 (DEGRADACAO=erros) ou
//    10 s de atraso (DEGRADACAO=atraso); ao minuto 3 restaura o Payment.
//      0:00 - 1:00  Payment normal       -> circuito CLOSED
//      1:00 - 3:00  Payment degradado    -> OPEN, HALF_OPEN, OPEN, ...
//      3:00 - 5:00  Payment recuperado   -> HALF_OPEN -> CLOSED
//
// 3. "Monitorizar o tempo de transição de FECHADO para ABERTO no Prometheus."
//    Cenário "monitor": lê a métrica circuit_breaker_state no /metrics do Order
//    (a mesma que o Prometheus recolhe) a cada 200 ms e regista cada mudança de
//    estado. Métrica cb_tempo_ate_abrir_s: segundos entre a degradação e o
//    circuito abrir. No Grafana: painel "Histórico do circuito".
//
// 4. "Confirmar que a latência diminui imediatamente quando o circuito abre
//    (devido à falha rápida) e verificar a recuperação autónoma para SEMI-ABERTO
//    e FECHADO assim que o Serviço de Pagamento recuperar."
//    - Latência por resposta: cb_latencia_503_circuito_aberto (falha rápida)
//      vs cb_latencia_502_pagamento_falhou (3 tentativas) vs cb_latencia_201.
//    - Latência por fase: cb_latencia_antes / _durante / _depois da degradação.
//    - Recuperação: métrica cb_tempo_ate_fechar_s (segundos entre restaurar o
//      Payment e o circuito voltar a CLOSED) e o estado final tem de ser CLOSED.
//      O estado SEMI-ABERTO dura só o pedido de teste (milissegundos), por isso
//      o monitor raramente o apanha; mas no Order o circuito só passa de OPEN
//      para CLOSED através de HALF_OPEN (pedido de teste com sucesso), por isso
//      cada OPEN -> CLOSED observado é uma passagem por SEMI-ABERTO.
//
// Fala diretamente com o Order (order:8002), NÃO com o API Gateway,
// porque o rate limiter (5 pedidos/s por IP) cortaria quase tudo com 429.

import http from 'k6/http';
import { check, sleep } from 'k6';
import { Counter, Trend } from 'k6/metrics';

const ORDER_URL = __ENV.ORDER_URL || 'http://order:8002';
const INVENTORY_URL = __ENV.INVENTORY_URL || 'http://inventory:8005';
const PAYMENT_URL = __ENV.PAYMENT_URL || 'http://payment:8003';
const EVENT_ID = __ENV.EVENT_ID || 'evt-101'; // tem de existir no Catalog
const DEGRADACAO = __ENV.DEGRADACAO || 'erros'; // 'erros' (80% de 500) ou 'atraso' (10 s)

const TAXA = 50;              // pedidos por segundo
const DURACAO_S = 300;        // 5 minutos
const INICIO_AVARIA_S = 60;   // a degradação começa ao minuto 1
const DURACAO_AVARIA_S = 120; // e dura 2 minutos
const FIM_AVARIA_S = INICIO_AVARIA_S + DURACAO_AVARIA_S;
const BILHETES_NECESSARIOS = TAXA * DURACAO_S; // 1 bilhete por compra

const ESTADOS = { 0: 'FECHADO', 1: 'ABERTO', 2: 'SEMI-ABERTO' };

const confirmadas = new Counter('compras_201_confirmadas');
const pagamentoFalhou = new Counter('compras_502_pagamento_falhou');
const circuitoAberto = new Counter('compras_503_circuito_aberto');

const lat201 = new Trend('cb_latencia_201_confirmada', true);
const lat502 = new Trend('cb_latencia_502_pagamento_falhou', true);
const lat503 = new Trend('cb_latencia_503_circuito_aberto', true);
const latAntes = new Trend('cb_latencia_antes_degradacao', true);
const latDurante = new Trend('cb_latencia_durante_degradacao', true);
const latDepois = new Trend('cb_latencia_depois_degradacao', true);

const aberturas = new Counter('cb_transicoes_para_aberto');
const semiAberturas = new Counter('cb_transicoes_para_semi_aberto');
const fechos = new Counter('cb_transicoes_para_fechado');
const tempoAteAbrir = new Trend('cb_tempo_ate_abrir_s');
const tempoAteFechar = new Trend('cb_tempo_ate_fechar_s');

export const options = {
  scenarios: {
    compras: {
      executor: 'constant-arrival-rate',
      rate: TAXA,
      timeUnit: '1s',
      duration: `${DURACAO_S}s`,
      preAllocatedVUs: 50,
      maxVUs: 700, // com 10 s de atraso, o k6 precisa de muitas VUs para manter os 50/s
      exec: 'comprar',
    },
    avaria: {
      executor: 'per-vu-iterations',
      vus: 1,
      iterations: 1,
      startTime: `${INICIO_AVARIA_S}s`,
      maxDuration: `${DURACAO_AVARIA_S + 30}s`,
      exec: 'degradarPayment',
    },
    monitor: {
      executor: 'constant-vus', // 1 VU: guarda o estado anterior entre leituras
      vus: 1,
      duration: `${DURACAO_S}s`,
      exec: 'monitorizarCircuito',
    },
  },
  thresholds: {
    cb_transicoes_para_aberto: ['count>0'],       // o circuito abriu
    cb_transicoes_para_fechado: ['count>0'],      // e voltou a fechar sozinho
    cb_latencia_503_circuito_aberto: ['p(95)<100'], // falha rápida: sem chamar o Payment
    checks: ['rate==1'],
  },
  summaryTrendStats: ['count', 'avg', 'med', 'p(95)', 'max'],
};

const json = { headers: { 'Content-Type': 'application/json' } };

function segundosDesde(inicio) {
  return (Date.now() - inicio) / 1000;
}

export function setup() {
  // Bilhetes suficientes para os 5 minutos (mantém os já reservados)
  const r = http.get(`${INVENTORY_URL}/inventory/${EVENT_ID}`);
  const atual = r.status === 200 ? r.json() : null;
  if (!atual || atual.available_tickets < BILHETES_NECESSARIOS) {
    const reservados = atual ? atual.total_tickets - atual.available_tickets : 0;
    const s = http.post(`${INVENTORY_URL}/inventory/stock`, JSON.stringify(
      { event_id: EVENT_ID, total_tickets: reservados + BILHETES_NECESSARIOS }), json);
    if (![200, 201].includes(s.status)) {
      throw new Error(`Não consegui definir o stock de ${EVENT_ID}: ${s.status} ${s.body}`);
    }
  }
  http.post(`${PAYMENT_URL}/payments/configure-faults`, '{}', json); // começa normal
  console.log(`>>> ${EVENT_ID}: ${TAXA} compras/s durante ${DURACAO_S / 60} min; ` +
    `degradação (${DEGRADACAO}) do minuto 1 ao minuto 3`);
  return { inicio: Date.now() };
}

// Cenário "compras": 50 compras por segundo
export function comprar(data) {
  const res = http.post(`${ORDER_URL}/orders`, JSON.stringify({
    costumer_id: `cliente-${__VU}`,
    event_id: EVENT_ID,
    tickets_quantity: 1,
    email: 'teste@ticketmei.pt',
  }), { headers: json.headers, timeout: '60s' });

  const ms = res.timings.duration;
  if (res.status === 201) { confirmadas.add(1); lat201.add(ms); }
  else if (res.status === 502) { pagamentoFalhou.add(1); lat502.add(ms); }
  else if (res.status === 503) { circuitoAberto.add(1); lat503.add(ms); }

  const t = segundosDesde(data.inicio);
  if (t < INICIO_AVARIA_S) latAntes.add(ms);
  else if (t < FIM_AVARIA_S) latDurante.add(ms);
  else latDepois.add(ms);

  check(res, {
    'resposta esperada (201, 502 ou 503)': (r) => [201, 502, 503].includes(r.status),
    '503 traz a mensagem do enunciado': (r) =>
      r.status !== 503 || r.json('error') === 'Payment system unavailable, try again later',
  });
}

// Cenário "avaria": degrada o Payment durante 2 minutos e depois restaura
export function degradarPayment() {
  const falha = DEGRADACAO === 'atraso' ? { latency_seconds: 10 } : { error_rate: 0.8 };
  console.log(`>>> Minuto 1: Payment degradado ${JSON.stringify(falha)} durante 2 minutos`);
  http.post(`${PAYMENT_URL}/payments/configure-faults`, JSON.stringify(falha), json);
  sleep(DURACAO_AVARIA_S);
  console.log('>>> Minuto 3: Payment restaurado');
  http.post(`${PAYMENT_URL}/payments/configure-faults`, '{}', json);
}

function estadoCircuito() {
  const r = http.get(`${ORDER_URL}/metrics`, { tags: { name: 'monitor' } });
  const m = r.body && r.body.match(/^circuit_breaker_state\s+(\S+)/m);
  return m ? Number(m[1]) : null;
}

// Cenário "monitor": regista as mudanças de estado do circuito
let anterior = null;
let abriuDepoisDaAvaria = false;
let fechouDepoisDeRestaurar = false;

export function monitorizarCircuito(data) {
  const estado = estadoCircuito();
  const t = segundosDesde(data.inicio);
  if (estado !== null && anterior !== null && estado !== anterior) {
    let nota = '';
    if (estado === 1) aberturas.add(1);
    if (estado === 2) semiAberturas.add(1);
    if (estado === 0) fechos.add(1);
    if (estado === 0 && anterior === 1) nota = ' (passou por SEMI-ABERTO entre leituras)';
    if (estado === 1 && !abriuDepoisDaAvaria && t >= INICIO_AVARIA_S) {
      abriuDepoisDaAvaria = true;
      tempoAteAbrir.add(t - INICIO_AVARIA_S);
      nota = ` -> abriu ${(t - INICIO_AVARIA_S).toFixed(1)} s depois da degradação`;
    }
    if (estado === 0 && !fechouDepoisDeRestaurar && t >= FIM_AVARIA_S) {
      fechouDepoisDeRestaurar = true;
      tempoAteFechar.add(t - FIM_AVARIA_S);
      nota += ` -> fechou ${(t - FIM_AVARIA_S).toFixed(1)} s depois de restaurar o Payment`;
    }
    console.log(`[${t.toFixed(1)} s] ${ESTADOS[anterior]} -> ${ESTADOS[estado]}${nota}`);
  }
  if (estado !== null) anterior = estado;
  sleep(0.2);
}

export function teardown() {
  http.post(`${PAYMENT_URL}/payments/configure-faults`, '{}', json); // por segurança
  const estado = estadoCircuito();
  console.log(`>>> Estado final do circuito: ${ESTADOS[estado]}`);
  check(estado, { 'circuito recuperou sozinho (estado final FECHADO)': (e) => e === 0 });
}
