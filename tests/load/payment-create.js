
import http from 'k6/http';
import { check } from 'k6';

export const options = {
  vus: 10,
  iterations: 1000,
};

const BASE_URL = 'http://localhost:30080';

export default function () {
  const idempotencyKey = `payflow-load-${__VU}-${__ITER}`;

  const payload = JSON.stringify({
    amount: 1000,
    currency: 'USD',
  });

  const params = {
    headers: {
      'Content-Type': 'application/json',
      'Idempotency-Key': idempotencyKey,
    },
  };

  const response = http.post(
    `${BASE_URL}/payments`,
    payload,
    params
  );

  let payment = null;

  try {
    payment = response.json();
  } catch (_) {
    // Invalid or empty JSON response.
  }

  check(response, {
    'status is 201': (r) => r.status === 201,
    'payment ID exists': () =>
      payment !== null &&
    typeof payment.ID === 'string' &&
    payment.ID.length > 0
  });
}
