
// -----------------------------------------------------------------------------------------------------------------------------------------
// -----------------------------------------------------------------------------------------------------------------------------------------

#include <mosquitto.h>
#include <time.h>
#include <unistd.h>

// -----------------------------------------------------------------------------------------------------------------------------------------
// -----------------------------------------------------------------------------------------------------------------------------------------

typedef struct {
    const char *server;
    const char *client;
    bool debug;
    const char *username;     // optional (NULL or ""): the broker's login
    const char *password;     //   and its password
    const char *status_topic; // optional: "online" there (retained) on each connect, "offline" as its will and when it ends
} MqttConfig;

typedef struct {
    void (*message_processor)(const char *topic, const char *payload, int length);
} mqtt_callback_data;

// -----------------------------------------------------------------------------------------------------------------------------------------
// -----------------------------------------------------------------------------------------------------------------------------------------

#ifndef MQTT_CONNECT_TIMEOUT
#define MQTT_CONNECT_TIMEOUT 60
#endif
#ifndef MQTT_PUBLISH_QOS
#define MQTT_PUBLISH_QOS 0
#endif
#ifndef MQTT_PUBLISH_RETAIN
#define MQTT_PUBLISH_RETAIN false
#endif
#ifndef MQTT_SUBSCRIBE_QOS
#define MQTT_SUBSCRIBE_QOS 0
#endif

#ifndef MQTT_MAX_SUBSCRIPTIONS
#define MQTT_MAX_SUBSCRIPTIONS 64
#endif
#ifndef MQTT_RECONNECT_DELAY
#define MQTT_RECONNECT_DELAY 2
#endif
#ifndef MQTT_RECONNECT_DELAY_MAX
#define MQTT_RECONNECT_DELAY_MAX 30
#endif

bool mosq_debug = false;
struct mosquitto *mosq = NULL;
mqtt_callback_data *mosq_callback_data = NULL;

// Subscriptions are recorded here and (re)applied from the connect callback so they
// survive reconnects and don't depend on the broker being reachable at startup.
static const char *mqtt_subscriptions[MQTT_MAX_SUBSCRIPTIONS];
static int mqtt_subscription_count = 0;
static volatile bool mqtt_connected = false;
static const char *mqtt_status_topic = NULL;
static volatile int mqtt_published_mid = -1;

#define MQTT_STATUS_ONLINE  "online"
#define MQTT_STATUS_OFFLINE "offline"

static void mqtt_subscribe_apply(const char *topic) {
    const int result = mosquitto_subscribe(mosq, NULL, topic, MQTT_SUBSCRIBE_QOS);
    if (result != MOSQ_ERR_SUCCESS)
        fprintf(stderr, "mqtt: subscribe failed '%s': %s\n", topic, mosquitto_strerror(result));
    else
        printf("mqtt: subscribed '%s' (QoS %d)\n", topic, MQTT_SUBSCRIBE_QOS);
}

bool mqtt_parse(const char *string, char *host, const int length, int *port, bool *ssl) {
    host[0] = '\0';
    *port = 1883;
    *ssl = false;
    if (strncmp(string, "mqtt://", 7) == 0) {
        strncpy(host, string + 7, (size_t)length - 1);
    } else if (strncmp(string, "mqtts://", 8) == 0) {
        strncpy(host, string + 8, (size_t)length - 1);
        *ssl = true;
        *port = 8883;
    } else {
        strncpy(host, string, (size_t)length);
    }
    char *port_str = strchr(host, ':');
    if (port_str) {
        *port_str = '\0'; // Terminate host string at colon
        *port = atoi(port_str + 1);
    }
    return true;
}

void mqtt_connect_callback(struct mosquitto *m, void *o __attribute__((unused)), int r) {
    if (m != mosq)
        return;
    if (r != 0) {
        fprintf(stderr, "mqtt: connect failed: %s\n", mosquitto_connack_string(r));
        return;
    }
    mqtt_connected = true;
    printf("mqtt: connected\n");
    // (Re)subscribe on every successful connect so monitoring resumes after reconnects.
    for (int i = 0; i < mqtt_subscription_count; i++)
        mqtt_subscribe_apply(mqtt_subscriptions[i]);
    if (mqtt_status_topic != NULL)
        mosquitto_publish(mosq, NULL, mqtt_status_topic, (int)strlen(MQTT_STATUS_ONLINE), MQTT_STATUS_ONLINE, 1, true);
}

void mqtt_publish_callback(struct mosquitto *m, void *o __attribute__((unused)), int mid) {
    if (m != mosq)
        return;
    mqtt_published_mid = mid;
}

void mqtt_disconnect_callback(struct mosquitto *m, void *o __attribute__((unused)), int rc) {
    if (m != mosq)
        return;
    mqtt_connected = false;
    if (mosq_debug)
        printf("mqtt: disconnected (rc=%d)\n", rc);
}

bool mqtt_begin(const MqttConfig *config) {
    char host[256]; // the server, as configured (config_linux.h: up to 255)
    int port;
    bool ssl;
    mosq_debug = config->debug;
    if (!mqtt_parse(config->server, host, sizeof(host), &port, &ssl)) {
        fprintf(stderr, "mqtt: error parsing details in '%s'\n", config->server);
        return false;
    }
    printf("mqtt: connecting (host='%s', port=%d, ssl=%s, client='%s')\n", host, port, ssl ? "true" : "false", config->client);
    // the suffix tells this process from any other with the same client (a second copy, a test run): the broker
    // drops a client when another connects with its id. Not rand(): unseeded, every process gets the same one
    char client_id[128];
    snprintf(client_id, sizeof(client_id), "%s-%06X", config->client ? config->client : "mqtt-linux", (unsigned int)(time(NULL) ^ getpid()) & 0xFFFFFF);
    int result;
    mosquitto_lib_init();
    mosq = mosquitto_new(client_id, true, NULL);
    if (!mosq) {
        fprintf(stderr, "mqtt: error creating client instance\n");
        return false;
    }
    if (ssl)
        mosquitto_tls_insecure_set(mosq, true); // Skip certificate validation
    if (config->username != NULL && *config->username != '\0' && (result = mosquitto_username_pw_set(mosq, config->username, config->password)) != MOSQ_ERR_SUCCESS)
        fprintf(stderr, "mqtt: can't set the login: %s\n", mosquitto_strerror(result));
    if (config->status_topic != NULL && *config->status_topic != '\0') {
        mqtt_status_topic = config->status_topic;
        if ((result = mosquitto_will_set(mosq, mqtt_status_topic, (int)strlen(MQTT_STATUS_OFFLINE), MQTT_STATUS_OFFLINE, 1, true)) != MOSQ_ERR_SUCCESS)
            fprintf(stderr, "mqtt: can't set the will: %s\n", mosquitto_strerror(result));
    }
    mosquitto_connect_callback_set(mosq, mqtt_connect_callback);
    mosquitto_disconnect_callback_set(mosq, mqtt_disconnect_callback);
    mosquitto_publish_callback_set(mosq, mqtt_publish_callback);
    mosquitto_reconnect_delay_set(mosq, MQTT_RECONNECT_DELAY, MQTT_RECONNECT_DELAY_MAX, true);
    // A failed DNS lookup or unreachable broker at startup must NOT abort the process
    // (e.g. the monitored host may simply be down). connect_async still resolves the
    // address up front, so a failure here is non-fatal: keep going and let mqtt_poll()
    // retry until the broker appears. connect_async stores host/port for the retries.
    if ((result = mosquitto_connect_async(mosq, host, port, MQTT_CONNECT_TIMEOUT)) != MOSQ_ERR_SUCCESS)
        fprintf(stderr, "mqtt: broker not reachable yet (%s); will keep retrying\n", mosquitto_strerror(result));
    if ((result = mosquitto_loop_start(mosq)) != MOSQ_ERR_SUCCESS) {
        fprintf(stderr, "mqtt: error starting loop: %s\n", mosquitto_strerror(result));
        mosquitto_disconnect(mosq);
        mosquitto_destroy(mosq);
        mosq = NULL;
        return false;
    }
    return true;
}

// Call periodically from the main loop. While disconnected, trigger a (non-blocking)
// reconnection attempt, self-throttled so a persistently-down broker doesn't spin.
void mqtt_poll(void) {
    static time_t last_attempt = 0;
    if (!mosq || mqtt_connected)
        return;
    const time_t now = time(NULL);
    if (last_attempt != 0 && (now - last_attempt) < MQTT_RECONNECT_DELAY_MAX)
        return;
    last_attempt = now;
    const int result = mosquitto_reconnect_async(mosq);
    if (result != MOSQ_ERR_SUCCESS && mosq_debug)
        fprintf(stderr, "mqtt: reconnect attempt failed (%s); will retry\n", mosquitto_strerror(result));
}

void mqtt_end(void) {
    if (mosq_callback_data) {
        free(mosq_callback_data);
        mosq_callback_data = NULL;
    }
    if (mosq) {
        // a clean disconnect doesn't fire the will: "offline" said here, and waited for (its acknowledgement, a moment at most)
        int mid = -1;
        if (mqtt_status_topic != NULL && mqtt_connected && mosquitto_publish(mosq, &mid, mqtt_status_topic, (int)strlen(MQTT_STATUS_OFFLINE), MQTT_STATUS_OFFLINE, 1, true) == MOSQ_ERR_SUCCESS)
            for (int waited = 0; waited < 20 && mqtt_published_mid != mid; waited++)
                usleep(100 * 1000);
        // disconnect first, and the network thread ends by itself: stopped by force, it's cancelled wherever it is, perhaps
        // holding one of libmosquitto's locks, which mosquitto_disconnect then waits on for ever (it did, 2026-11-28)
        mosquitto_disconnect(mosq);
        mosquitto_loop_stop(mosq, false);
        mosquitto_destroy(mosq);
        mosq = NULL;
    }
    mqtt_connected = false;
    mqtt_subscription_count = 0;
    mqtt_status_topic = NULL;
    mosquitto_lib_cleanup();
}

// -----------------------------------------------------------------------------------------------------------------------------------------
// -----------------------------------------------------------------------------------------------------------------------------------------

// as mqtt_send, with its own QoS and retain (a state, for the broker to hand each new subscriber)
void mqtt_send_with(const char *topic, const char *message, const int length, const int qos, const bool retain) {
    if (!mosq)
        return;
    const int result = mosquitto_publish(mosq, NULL, topic, length, message, qos, retain);
    if (result != MOSQ_ERR_SUCCESS)
        fprintf(stderr, "mqtt: publish error: %s\n", mosquitto_strerror(result));
}

void mqtt_send(const char *topic, const char *message, const int length) {
    mqtt_send_with(topic, message, length, MQTT_PUBLISH_QOS, MQTT_PUBLISH_RETAIN);
}

// -----------------------------------------------------------------------------------------------------------------------------------------
// -----------------------------------------------------------------------------------------------------------------------------------------

void mqtt_message_callback(struct mosquitto *m, void *obj, const struct mosquitto_message *message) {
    if (m != mosq)
        return;
    const mqtt_callback_data *callback_data = (mqtt_callback_data *)obj;
    if (callback_data && callback_data->message_processor)
        callback_data->message_processor(message->topic, (const char *)message->payload, message->payloadlen);
}

void mqtt_subscribe_callback(struct mosquitto *m, void *obj __attribute__((unused)), int mid, int qos_count __attribute__((unused)), const int *qos_granted __attribute__((unused))) {
    if (m != mosq)
        return;
    if (mosq_debug)
        printf("mqtt: subscribed (mid=%d)\n", mid);
}

bool mqtt_subscribe(const char *topic) {
    if (!mosq)
        return false;
    for (int i = 0; i < mqtt_subscription_count; i++)
        if (strcmp(mqtt_subscriptions[i], topic) == 0)
            return true; // already subscribed (several monitors can share a topic)
    if (mqtt_subscription_count >= MQTT_MAX_SUBSCRIPTIONS) {
        fprintf(stderr, "mqtt: too many subscriptions (max %d)\n", MQTT_MAX_SUBSCRIPTIONS);
        return false;
    }
    // Record it; the connect callback (re)applies all recorded subscriptions. If we are
    // already connected, apply it now too so late subscriptions take effect immediately.
    mqtt_subscriptions[mqtt_subscription_count++] = topic;
    if (mqtt_connected)
        mqtt_subscribe_apply(topic);
    return true;
}

bool mqtt_unsubscribe(const char *topic) {
    if (!mosq)
        return false;
    mosquitto_unsubscribe(mosq, NULL, topic);
    return true;
}

bool mqtt_message_callback_register(void (*message_processor)(const char *topic, const char *payload, int length)) {
    if (!mosq)
        return false;
    if (mosq_callback_data)
        free(mosq_callback_data);
    mosq_callback_data = malloc(sizeof(mqtt_callback_data));
    if (!mosq_callback_data) {
        fprintf(stderr, "mqtt: failed to allocate memory for callback data\n");
        return false;
    }
    mosq_callback_data->message_processor = message_processor;
    mosquitto_user_data_set(mosq, mosq_callback_data);
    mosquitto_message_callback_set(mosq, mqtt_message_callback);
    mosquitto_subscribe_callback_set(mosq, mqtt_subscribe_callback);
    return true;
}

void mqtt_message_callback_cancel(void) {
    if (!mosq)
        return;
    mosquitto_user_data_set(mosq, NULL);
    if (mosq_callback_data) {
        free(mosq_callback_data);
        mosq_callback_data = NULL;
    }
    mosquitto_message_callback_set(mosq, NULL);
    mosquitto_subscribe_callback_set(mosq, NULL);
}

// -----------------------------------------------------------------------------------------------------------------------------------------
// -----------------------------------------------------------------------------------------------------------------------------------------
