// -----------------------------------------------------------------------------------------------------------------------------------------
// request_linux: a bridge's requests, over MQTT - the house's huustool protocol, for a bridge in C (with mqtt_linux.h and cJSON).
//
//   <prefix>/request    {"id":"…","op":"…",…its arguments}
//   <prefix>/response   {"id":"…","op":"…","ok":true,"result":{…},"ts":…} or {"id","op","ok":false,"error":"…","ts"}
//
// Requests arrive on the MQTT thread and wait in a queue; the bridge's own loop answers them (request_poll), so they're served on the
// thread that owns the device's connection, between its own reads. ping and describe are answered here; every other op by the bridge's
// handler. The policy (requests=all|read|none, all by default) lets every op through, refuses the ops that write, or takes none
// (nothing subscribed). Each op that writes is logged, with its outcome.
// -----------------------------------------------------------------------------------------------------------------------------------------

#include <cjson/cJSON.h>
#include <pthread.h>

// -----------------------------------------------------------------------------------------------------------------------------------------
// -----------------------------------------------------------------------------------------------------------------------------------------

#ifndef REQUEST_QUEUE_SIZE
#define REQUEST_QUEUE_SIZE 16 // waiting at once: more are refused
#endif
#ifndef REQUEST_MESSAGE_MAXIMUM
#define REQUEST_MESSAGE_MAXIMUM 4096
#endif
#define REQUEST_PROTOCOL 1

typedef enum { REQUESTS_ALL = 0, REQUESTS_READ, REQUESTS_NONE } request_policy_t;

typedef struct {
    const char *op;
    const char *args; // what it takes, for describe: "register, count (1..125)"
    const char *help;
    bool write; // it changes the device: refused under requests=read, and logged
} request_op_t;

// the bridge's: answer op - fill result (an object) and return true, or write the reason to error and return false
typedef bool (*request_handler_t)(const char *op, const cJSON *request, cJSON *result, char *error, size_t error_size);
// the bridge's, optional: add its own to ping's answer (its connections, say)
typedef void (*request_ping_t)(cJSON *result);

static struct {
    const char *name;
    char topic_request[160];
    char topic_response[160];
    const request_op_t *ops;
    int ops_count;
    request_policy_t policy;
    bool debug;
    time_t started;
    pthread_mutex_t lock;
    char queue[REQUEST_QUEUE_SIZE][REQUEST_MESSAGE_MAXIMUM];
    int queue_head, queue_count, refused;
} request_state = { .lock = PTHREAD_MUTEX_INITIALIZER };

static const char *const REQUEST_POLICY_NAMES[] = { "all", "read", "none" };

// -----------------------------------------------------------------------------------------------------------------------------------------
// -----------------------------------------------------------------------------------------------------------------------------------------

bool request_policy_parse(const char *text, request_policy_t *policy) {
    for (int i = 0; i < (int)(sizeof(REQUEST_POLICY_NAMES) / sizeof(REQUEST_POLICY_NAMES[0])); i++)
        if (strcmp(text, REQUEST_POLICY_NAMES[i]) == 0) {
            *policy = (request_policy_t)i;
            return true;
        }
    return false;
}

const char *request_policy_name(void) {
    return REQUEST_POLICY_NAMES[request_state.policy];
}

// subscribed to <prefix>/request (unless none); the MQTT message callback is the bridge's, and passes them to request_receive
bool request_begin(const char *name, const char *prefix, const request_op_t *ops, const int ops_count, const request_policy_t policy, const bool debug) {
    request_state.name = name;
    request_state.ops = ops;
    request_state.ops_count = ops_count;
    request_state.policy = policy;
    request_state.debug = debug;
    request_state.started = time(NULL);
    snprintf(request_state.topic_request, sizeof(request_state.topic_request), "%s/request", prefix);
    snprintf(request_state.topic_response, sizeof(request_state.topic_response), "%s/response", prefix);
    if (policy == REQUESTS_NONE) {
        printf("requests: none taken (requests=none)\n");
        return true;
    }
    printf("requests: on '%s', answered on '%s' (requests=%s)\n", request_state.topic_request, request_state.topic_response, request_policy_name());
    return mqtt_subscribe(request_state.topic_request);
}

// on the MQTT thread: a request, queued for request_poll; true if it was one
bool request_receive(const char *topic, const char *payload, const int length) {
    if (request_state.policy == REQUESTS_NONE || strcmp(topic, request_state.topic_request) != 0)
        return false;
    pthread_mutex_lock(&request_state.lock);
    if (request_state.queue_count < REQUEST_QUEUE_SIZE && length >= 0 && length < REQUEST_MESSAGE_MAXIMUM) {
        char *slot = request_state.queue[(request_state.queue_head + request_state.queue_count) % REQUEST_QUEUE_SIZE];
        memcpy(slot, payload, (size_t)length);
        slot[length] = '\0';
        request_state.queue_count++;
    } else
        request_state.refused++;
    pthread_mutex_unlock(&request_state.lock);
    return true;
}

static bool request_take(char *message, const size_t size) {
    bool taken = false;
    pthread_mutex_lock(&request_state.lock);
    if (request_state.queue_count > 0) {
        snprintf(message, size, "%s", request_state.queue[request_state.queue_head]);
        request_state.queue_head = (request_state.queue_head + 1) % REQUEST_QUEUE_SIZE;
        request_state.queue_count--;
        taken = true;
    }
    pthread_mutex_unlock(&request_state.lock);
    return taken;
}

static const request_op_t *request_find(const char *op) {
    for (int i = 0; i < request_state.ops_count; i++)
        if (strcmp(request_state.ops[i].op, op) == 0)
            return &request_state.ops[i];
    return NULL;
}

static void request_ping(cJSON *result, const request_ping_t ping) {
    char host[128] = "";
    gethostname(host, sizeof(host) - 1);
    const time_t now = time(NULL);
    cJSON_AddStringToObject(result, "name", request_state.name);
    cJSON_AddStringToObject(result, "host", host);
    cJSON_AddNumberToObject(result, "pid", (double)getpid());
    cJSON_AddNumberToObject(result, "started", (double)request_state.started);
    cJSON_AddNumberToObject(result, "uptime", (double)(now - request_state.started));
    cJSON_AddStringToObject(result, "requests", request_policy_name());
    cJSON_AddNumberToObject(result, "protocol", REQUEST_PROTOCOL);
    if (request_state.refused > 0)
        cJSON_AddNumberToObject(result, "refused", request_state.refused);
    if (ping != NULL)
        ping(result);
}

static void request_describe(cJSON *result) {
    cJSON *ops = cJSON_AddArrayToObject(result, "ops");
    static const request_op_t builtins[] = {
        { "ping", "", "who and where the bridge is, how long it's been up, its connections", false },
        { "describe", "", "these", false },
    };
    for (int pass = 0; pass < 2; pass++) {
        const request_op_t *list = pass == 0 ? builtins : request_state.ops;
        const int count = pass == 0 ? (int)(sizeof(builtins) / sizeof(builtins[0])) : request_state.ops_count;
        for (int i = 0; i < count; i++) {
            cJSON *op = cJSON_CreateObject();
            cJSON_AddStringToObject(op, "op", list[i].op);
            cJSON_AddStringToObject(op, "args", list[i].args ? list[i].args : "");
            cJSON_AddStringToObject(op, "help", list[i].help ? list[i].help : "");
            cJSON_AddBoolToObject(op, "write", list[i].write && request_state.policy == REQUESTS_ALL);
            if (list[i].write && request_state.policy != REQUESTS_ALL)
                cJSON_AddBoolToObject(op, "refused", true);
            cJSON_AddItemToArray(ops, op);
        }
    }
}

// on the bridge's own loop: each waiting request answered
void request_poll(const request_handler_t handler, const request_ping_t ping) {
    static char message[REQUEST_MESSAGE_MAXIMUM];
    while (request_take(message, sizeof(message))) {
        cJSON *request = cJSON_Parse(message), *response = cJSON_CreateObject(), *result = cJSON_CreateObject();
        char error[256] = "";
        const cJSON *id = request ? cJSON_GetObjectItemCaseSensitive(request, "id") : NULL;
        const cJSON *op_item = request ? cJSON_GetObjectItemCaseSensitive(request, "op") : NULL;
        const char *op = cJSON_IsString(op_item) ? op_item->valuestring : NULL;
        const request_op_t *known = op ? request_find(op) : NULL;
        bool ok = false;
        if (request == NULL || !cJSON_IsObject(request))
            snprintf(error, sizeof(error), "not a JSON object");
        else if (op == NULL)
            snprintf(error, sizeof(error), "no op (describe lists them)");
        else if (strcmp(op, "ping") == 0)
            request_ping(result, ping), ok = true;
        else if (strcmp(op, "describe") == 0)
            request_describe(result), ok = true;
        else if (known == NULL)
            snprintf(error, sizeof(error), "no op '%s' (describe lists them)", op);
        else if (known->write && request_state.policy != REQUESTS_ALL)
            snprintf(error, sizeof(error), "%s writes, and this bridge takes no writes (requests=%s)", op, request_policy_name());
        else
            ok = handler(op, request, result, error, sizeof(error));
        if (id != NULL)
            cJSON_AddItemToObject(response, "id", cJSON_Duplicate(id, true));
        if (op != NULL)
            cJSON_AddStringToObject(response, "op", op);
        cJSON_AddBoolToObject(response, "ok", ok);
        if (ok)
            cJSON_AddItemToObject(response, "result", result);
        else {
            cJSON_AddStringToObject(response, "error", error[0] ? error : "failed");
            cJSON_Delete(result);
        }
        cJSON_AddNumberToObject(response, "ts", (double)time(NULL));
        char *text = cJSON_PrintUnformatted(response);
        if (text != NULL) {
            mqtt_send_with(request_state.topic_response, text, (int)strlen(text), 1, false);
            if ((known != NULL && known->write) || request_state.debug)
                printf("request: %s: %s%s\n", message, ok ? "ok" : "refused: ", ok ? "" : error);
            free(text);
        }
        cJSON_Delete(response);
        cJSON_Delete(request);
    }
}

// a request's integer argument: false (and the reason) if it's missing or not a whole number within minimum..maximum
bool request_integer(const cJSON *request, const char *name, const int minimum, const int maximum, int *value, char *error, const size_t error_size) {
    const cJSON *item = cJSON_GetObjectItemCaseSensitive(request, name);
    if (!cJSON_IsNumber(item)) {
        snprintf(error, error_size, "%s: a number, please", name);
        return false;
    }
    const double v = item->valuedouble;
    const long whole = (long)v;
    if (v < (double)minimum || v > (double)maximum || (double)whole < v || (double)whole > v) {
        snprintf(error, error_size, "%s: a whole number, %d..%d (not %g)", name, minimum, maximum, v);
        return false;
    }
    *value = (int)v;
    return true;
}

// -----------------------------------------------------------------------------------------------------------------------------------------
// -----------------------------------------------------------------------------------------------------------------------------------------
