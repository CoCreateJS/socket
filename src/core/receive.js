const hasUUID = payload =>
    typeof payload?.uuid === "string" && payload.uuid.length > 0;

function errorResult(payload, error) {
    return {
        ...payload,
        success: false,
        error: [error?.message || String(error)]
    };
}

/**
 * Process one decoded CoCreate message: correlate a response, otherwise execute
 * the destination module, publish the complete path, then answer a request.
 */
export async function receiveMessage(payload, {
    pendingRequests,
    emit,
    onCorrelated,
    beforeProcess,
    execute,
    respond,
    shouldProcess,
    respondOnUUID = false
}) {
    const uuid = hasUUID(payload) ? payload.uuid : null;
    const pending = uuid && pendingRequests.get(uuid);
    if (pending) {
        if (typeof pending.accept === "function" && !pending.accept(payload))
            return { correlated: false, ignored: true, uuid, payload };
        emit(uuid, payload);
        onCorrelated?.(uuid, payload);
        return { correlated: true, uuid, payload };
    }
    if (payload?.response === true)
        return { correlated: false, ignored: true, uuid, payload };
    if (shouldProcess && !shouldProcess(payload))
        return { correlated: false, uuid, filtered: true, payload };
    await beforeProcess?.(payload);

    const moduleName = typeof payload?.execute === "string"
        ? payload.execute.split(".")[0]
        : null;
    let result;
    let error;
    try {
        result = moduleName ? await execute(moduleName, payload) : undefined;
    } catch (cause) {
        error = cause;
        result = errorResult(payload, cause);
    }

    if (typeof payload?.execute === "string") emit(payload.execute, payload);
    const shouldRespond = payload.request === true || respondOnUUID;
    if (uuid && shouldRespond) {
        let response = result && typeof result === "object"
            ? { ...payload, ...result }
            : { ...payload, ...(result === undefined ? {} : { result }) };
        if (error) response = errorResult(response, error);
        response.uuid = uuid;
        response.execute = payload.execute;
        delete response.request;
        response.response = true;
        await respond(response);
    }

    return { correlated: false, uuid, moduleName, result, error };
}

export default receiveMessage;
