
import http from 'k6/http';
import { check } from 'k6';

export const options = {
  stages: [
    { duration: '15s', target: 10 },
    { duration: '15s', target: 25 },
    { duration: '15s', target: 50 },
    { duration: '10s', target: 0 },
  ],
};

const BASE_URL = 'http://localhost:30080';

export default function () {
  const response = http.get(`${BASE_URL}/health`);

  check(response, {
    'status is 200': (r) => r.status === 200,
  });
}
