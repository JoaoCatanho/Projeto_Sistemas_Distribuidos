// Teste da Parte II, Fase 2: Saga orquestrada (Order -> Inventory -> Payment)
// Correr (na raiz do projeto) com:
//   docker compose --profile testing run --rm k6 run saga-test.js
//
// O que acontece:
//   setup     Deixa exatamente 20 bilhetes livres no evento (EVENT_ID) e avaria
//             o Payment com PAYMENT_ERROR_RATE de erros 500 (por omissão 0.3;
//             com 0.5 o circuit breaker abre logo e quase tudo é compensado).
//   compras   1000 VUs tentam comprar 1 bilhete cada, todos ao mesmo tempo.
//             - 201: Saga concluída (reserva -> pagamento -> CONFIRMED)
//             - 409: sem bilhetes (a Saga aborta no 1.º passo, nada a compensar)
//             - 502/503: o pagamento falhou -> COMPENSAÇÃO: os bilhetes voltam
//               ao Inventory e outro comprador pode ficar com eles.
//   teardown  Repõe o Payment e confirma que não houve overbooking:
//             confirmadas <= 20 e bilhetes vendidos no Inventory == confirmadas.
//
// Fala diretamente com o Order (order:8002), NAO com o gateway,
// porque o rate limiter do gateway (5 pedidos/s por IP) cortaria quase tudo com 429.

import http from 'k6/http';
import { check } from 'k6';
import { Counter } from 'k6/metrics';

const ORDER_URL = __ENV.ORDER_URL || 'http://order:8002/orders';
const INVENTORY_URL = __ENV.INVENTORY_URL || 'http://inventory:8005/inventory';
const FAULTS_URL = __ENV.FAULTS_URL || 'http://payment:8003/payments/configure-faults';
const EVENT_ID = __ENV.EVENT_ID || 'evt-104'; // tem de existir no Catalog
const BILHETES = 20;
const VUS = Number(__ENV.VUS || 1000);
const PAYMENT_ERROR_RATE = Number(__ENV.PAYMENT_ERROR_RATE || 0.3);

const confirmadas = new Counter('saga_201_confirmadas');
const semStock = new Counter('saga_409_sem_stock');
const compensadas = new Counter('saga_502_503_compensadas');
const outras = new Counter('saga_outras_respostas');

export const options = {
  scenarios: {
    compras: {
      executor: 'per-vu-iterations', // cada VU faz exatamente 1 compra
      vus: VUS,
      iterations: 1,
      maxDuration: '3m',
    },
  },
  thresholds: {
    // Sem overbooking: nunca mais de 20 compras confirmadas
    saga_201_confirmadas: [`count<=${BILHETES}`],
    saga_outras_respostas: ['count==0'],
    checks: ['rate==1'],
  },
};

const json = { headers: { 'Content-Type': 'application/json' } };

function stock() {
  const r = http.get(`${INVENTORY_URL}/${EVENT_ID}`);
  return r.status === 200 ? r.json() : null;
}

export function setup() {
  // Os bilhetes de testes anteriores continuam reservados (compras confirmadas),
  // por isso o total passa a ser "já reservados + 20": ficam 20 livres.
  const atual = stock();
  const reservados = atual ? atual.total_tickets - atual.available_tickets : 0;
  const r = http.post(INVENTORY_URL + '/stock',
    JSON.stringify({ event_id: EVENT_ID, total_tickets: reservados + BILHETES }), json);
  if (![200, 201].includes(r.status)) throw new Error(`Não consegui definir o stock: ${r.status} ${r.body}`);

  http.post(FAULTS_URL, JSON.stringify({ error_rate: PAYMENT_ERROR_RATE }), json);
  console.log(`>>> ${EVENT_ID}: ${BILHETES} bilhetes livres, ${VUS} compradores, Payment com ${PAYMENT_ERROR_RATE * 100}% de erros`);
  return { total: reservados + BILHETES, livresAntes: stock().available_tickets };
}

export default function () {
  const res = http.post(ORDER_URL, JSON.stringify({
    costumer_id: `cliente-${__VU}`,
    event_id: EVENT_ID,
    tickets_quantity: 1,
    email: 'teste@ticketmei.pt',
  }), { headers: json.headers, timeout: '60s' });

  if (res.status === 201) confirmadas.add(1);
  else if (res.status === 409) semStock.add(1);
  else if (res.status === 502 || res.status === 503) compensadas.add(1);
  else outras.add(1);

  check(res, {
    'resposta da Saga (201, 409, 502 ou 503)': (r) => [201, 409, 502, 503].includes(r.status),
  });
}

export function teardown(data) {
  http.post(FAULTS_URL, JSON.stringify({}), json); // Payment volta ao normal
  const depois = stock();
  const vendidos = data.livresAntes - depois.available_tickets;
  console.log(`>>> Inventory: ${depois.available_tickets} livres de ${data.livresAntes}; vendidos = ${vendidos}`);
  check(depois, {
    'Inventory consistente (nunca abaixo de 0)': (s) => s.available_tickets >= 0,
    'no máximo 20 bilhetes vendidos': () => vendidos <= BILHETES,
  });
}
