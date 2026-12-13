// Shared defaults and configuration resolution for both socket runtimes.
export const defaultSocketConfig = {
    defer: { memory: { on: 85, off: 80 }, duration: 3000 },
    reconnect: { delay: 1000, maxDelay: 600000, multiplier: 2 },
    retry: { delay: 100, maxDelay: 2000, multiplier: 2, timeout: 10000 }
};

export function mergeConfig(target, source) {
    for (const [key, value] of Object.entries(source || {})) {
        if (key === '__proto__' || key === 'constructor' || key === 'prototype') continue;
        if (value && typeof value === 'object' && !Array.isArray(value)) {
            target[key] = mergeConfig({ ...(target[key] || {}) }, value);
        } else if (value !== undefined) target[key] = value;
    }
    return target;
}

export async function resolveSocketConfig(config, organizationId) {
    const socketConfig = mergeConfig({}, defaultSocketConfig);
    mergeConfig(socketConfig, await config?.get?.('socket'));
    if (organizationId) mergeConfig(socketConfig, await config?.query?.('socket'));
    return socketConfig;
}
