// Shared exponential backoff for connection and message delivery.
export function createBackoff(options = {}) {
    const positive = (value, fallback) => Number.isFinite(value) && value > 0 ? value : fallback;
    const maxDelay = positive(options.maxDelay, 600000);
    const initial = Math.min(positive(options.delay, 1000), maxDelay);
    const multiplier = Math.max(1, positive(options.multiplier, 2));
    const jitter = Number.isFinite(options.jitter) ? Math.max(0, Math.min(1, options.jitter)) : 0.2;
    let delay = initial;
    return {
        next() {
            const wait = Math.min(maxDelay, Math.max(1, Math.round(delay * (1 - jitter + Math.random() * jitter * 2))));
            delay = Math.min(maxDelay, delay * multiplier);
            return wait;
        },
        reset() { delay = initial; }
    };
}
