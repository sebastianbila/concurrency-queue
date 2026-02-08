export class CircuitBreakerError extends Error {
  constructor(message = 'Circuit breaker is OPEN — requests are being rejected') {
    super(message);
    this.name = 'CircuitBreakerError';
  }
}
