// -----------------------------------------------------------------------------------------------------------------------------------------
// -----------------------------------------------------------------------------------------------------------------------------------------

/**
 * Caleon to MQTT, over Nabto: the SOREL CALEONbox heating controller, through its uNabto RPC interface on the LAN - the one SOREL's
 * CALEON app uses (caleon2mqtt reads its CAN bus instead; this is the way to change it). Every interval its System Status page (as on
 * the controller: Service values > System Status) - each output's state (181.A HC Pump, 181.B Zone B, ...: not on the CAN bus), the
 * heating circuit's mode and target flow, the inputs - to <mqtt-topic>/system, and each output on its own, when it changes (and on
 * the refresh clock), to <mqtt-topic>/output/<output>. Every rooms-interval each room - its temperature, humidity, mode, season,
 * setpoint and vacation - to <mqtt-topic>/room/<index> (0-based, as caleon2mqtt's caleon/room/<index>). Every log-interval the
 * controller's message log, to <mqtt-topic>/log when it changes. Its firmware, to <mqtt-topic>/device. At the start and each refresh
 * the zones (Settings > Zones: the rooms each zone valve is for, by the room's type), to <mqtt-topic>/zones, and each output says its
 * rooms, each room its zones. All retained, each with a ts.
 *
 * And requests (the house's huustool protocol): <mqtt-topic>/request -> <mqtt-topic>/response - ping, describe, refresh, system, room,
 * log, zones, and the writes: setpoint (a room's, in the mode it's in: the controller keeps a setpoint per mode, so it's remembered for that
 * mode, as when set in the app), mode (a room's or every room's: regular, eco, turbo, off) and vacation (until a time). <mqtt-topic>/status:
 * online, offline (its will). requests=read refuses the writes, none takes none.
 *
 * The connection: the Nabto client library's (Nabto 4 / uNabto, libnabto_client_api.so), a session with a self-signed profile made
 * here at the first start (nabto-home); the controller takes it on the LAN, with no account.
 */

// -----------------------------------------------------------------------------------------------------------------------------------------
// -----------------------------------------------------------------------------------------------------------------------------------------

#define _GNU_SOURCE // strptime
#include <ctype.h>
#include <errno.h>
#include <math.h>
#include <signal.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <strings.h>
#include <sys/stat.h>
#include <time.h>
#include <unistd.h>

#include <nabto_client_api.h>

#define MQTT_CONNECT_TIMEOUT 60
#define MQTT_PUBLISH_QOS     0
#define MQTT_PUBLISH_RETAIN  true // states: the broker hands each new subscriber the latest
#include "include/mqtt_linux.h"
#include "include/request_linux.h"

#include "include/config_linux.h"

// -----------------------------------------------------------------------------------------------------------------------------------------
// -----------------------------------------------------------------------------------------------------------------------------------------

#define CONFIG_FILE_DEFAULT      "caleon-nabto2mqtt.cfg"

#define NABTO_HOME_DEFAULT       "/var/lib/caleon-nabto2mqtt"
#define NABTO_PROFILE_DEFAULT    "caleon-nabto2mqtt"
#define NABTO_INTERFACE_DEFAULT  "/usr/local/share/caleon-nabto2mqtt/unabto_queries.xml"
#define INTERVAL_DEFAULT         30    // System Status: on the clock, :00 and :30
#define ROOMS_INTERVAL_DEFAULT   300   // the rooms
#define LOG_INTERVAL_DEFAULT     3600  // the message log
#define REFRESH_DEFAULT          21600 // each output and the device said again, changed or not (00, 06, 12, 18:00 UTC)

#define MQTT_SERVER_DEFAULT      "mqtt://localhost"
#define MQTT_CLIENT_DEFAULT      "caleon-nabto2mqtt"
#define MQTT_TOPIC_DEFAULT       "caleon/nabto"

#define STATUS_PARENT            "cal:19" // the menu: Expert > Service values
#define STATUS_ACTION            "goto:9" //   > System Status (pages: cal:9, cal:9.1, ... each "forward")
#define STATUS_PAGES_MAXIMUM     8
#define ZONES_PARENT             "cal:1"  // the menu: Expert
#define ZONES_SETTINGS           "goto:18" //  > Settings, then "Zones" > "Zone B".. > "Room": the rooms it's for (those highlighted)
#define ZONES_MAXIMUM            16
#define ZONES_RETRY              300   // the zones not read: tried again then
#define STATUS_LINES_MAXIMUM     128
#define LINE_MAXIMUM             128
#define OUTPUTS_MAXIMUM          32
#define ROOMS_MAXIMUM            16
#define FAILURES_REOPEN          3     // calls failing in a row: the session's opened afresh
#define READBACK_TRIES           6     // a mode or vacation set: read back until it shows, a second apart
#define NABTO_ATTEMPTS           3     // a call, tried again (not when the device's application said no)
#define REQUEST_POLL_MS          100

#define SETPOINT_STEP            0.5   // a tdelta of 1: the controller's step (as the app's + and -)
#define SETPOINT_MINIMUM         5.0
#define SETPOINT_MAXIMUM         30.0
#define SETPOINT_STEPS_MAXIMUM   50

// -----------------------------------------------------------------------------------------------------------------------------------------
// -----------------------------------------------------------------------------------------------------------------------------------------

const struct option config_options[] = {
    { "config", required_argument, 0, 0 },
    { "mqtt-server", required_argument, 0, 0 },     // mqtt
    { "mqtt-client", required_argument, 0, 0 },     // mqtt
    { "mqtt-topic", required_argument, 0, 0 },      // mqtt
    { "mqtt-username", required_argument, 0, 0 },   // mqtt (optional)
    { "mqtt-password", required_argument, 0, 0 },   // mqtt (optional; in the startup line only as set)
    { "requests", required_argument, 0, 0 },        // requests: all, read, none
    { "nabto-device", required_argument, 0, 0 },    // nabto: <serial>.sorel-connect.net (empty: the first found on the LAN)
    { "nabto-home", required_argument, 0, 0 },      // nabto: the library's home (its profile)
    { "nabto-profile", required_argument, 0, 0 },   // nabto: the self-signed profile's name
    { "nabto-password", required_argument, 0, 0 },  // nabto: its private key's password (in the startup line only as set)
    { "nabto-interface", required_argument, 0, 0 }, // nabto: the RPC interface (unabto_queries.xml)
    { "interval", required_argument, 0, 0 },        // System Status
    { "rooms-interval", required_argument, 0, 0 },  // the rooms
    { "log-interval", required_argument, 0, 0 },    // the message log
    { "refresh", required_argument, 0, 0 },         // each output and the device, said again
    { "debug", required_argument, 0, 0 },           // debug
    { 0, 0, 0, 0 },
};

bool debug = false;
MqttConfig mqtt_config;
const char *mqtt_topic;
char topic_status[128], topic_system[128], topic_log[128], topic_device[128], topic_zones[128];
request_policy_t requests = REQUESTS_ALL;
char nabto_device[128];
const char *nabto_home, *nabto_profile, *nabto_password, *nabto_interface;
int interval, rooms_interval, log_interval, refresh;

bool config(const int argc, const char *argv[]) {
    if (!config_load(CONFIG_FILE_DEFAULT, argc, argv, config_options))
        return false;
    debug = config_get_bool("debug", false);
    mqtt_config.server = config_get_string("mqtt-server", MQTT_SERVER_DEFAULT);
    mqtt_config.client = config_get_string("mqtt-client", MQTT_CLIENT_DEFAULT);
    mqtt_config.debug = debug;
    mqtt_config.username = config_get_string("mqtt-username", "");
    mqtt_config.password = config_get_string("mqtt-password", "");
    mqtt_topic = config_get_string("mqtt-topic", MQTT_TOPIC_DEFAULT);
    snprintf(topic_status, sizeof(topic_status), "%s/status", mqtt_topic);
    snprintf(topic_system, sizeof(topic_system), "%s/system", mqtt_topic);
    snprintf(topic_log, sizeof(topic_log), "%s/log", mqtt_topic);
    snprintf(topic_device, sizeof(topic_device), "%s/device", mqtt_topic);
    snprintf(topic_zones, sizeof(topic_zones), "%s/zones", mqtt_topic);
    mqtt_config.status_topic = topic_status;
    const char *policy = config_get_string("requests", "all");
    if (!request_policy_parse(policy, &requests)) {
        fprintf(stderr, "config: requests: all, read or none (not '%s')\n", policy);
        return false;
    }
    snprintf(nabto_device, sizeof(nabto_device), "%s", config_get_string("nabto-device", ""));
    nabto_home = config_get_string("nabto-home", NABTO_HOME_DEFAULT);
    nabto_profile = config_get_string("nabto-profile", NABTO_PROFILE_DEFAULT);
    nabto_password = config_get_string("nabto-password", "");
    if (*nabto_password == '\0')
        nabto_password = "caleon-nabto2mqtt"; // a key kept here, for a profile made here: not a secret of anyone's
    nabto_interface = config_get_string("nabto-interface", NABTO_INTERFACE_DEFAULT);
    interval = config_get_integer("interval", INTERVAL_DEFAULT);
    if (interval < 10)
        interval = 10;
    rooms_interval = config_get_integer("rooms-interval", ROOMS_INTERVAL_DEFAULT);
    if (rooms_interval < interval)
        rooms_interval = interval;
    log_interval = config_get_integer("log-interval", LOG_INTERVAL_DEFAULT);
    if (log_interval < 60)
        log_interval = 60;
    refresh = config_get_integer("refresh", REFRESH_DEFAULT);
    if (refresh < 60)
        refresh = 60;
    return true;
}

// -----------------------------------------------------------------------------------------------------------------------------------------
// -----------------------------------------------------------------------------------------------------------------------------------------

nabto_handle_t nabto_session = NULL;
bool nabto_started = false;
char nabto_error[192] = "";
time_t nabto_last_ok = 0, nabto_failing_since = 0;
int nabto_failures = 0;

static char *file_read(const char *path) {
    FILE *file = fopen(path, "r");
    if (file == NULL)
        return NULL;
    char *text = NULL;
    if (fseek(file, 0, SEEK_END) == 0) {
        const long size = ftell(file);
        if (size > 0 && fseek(file, 0, SEEK_SET) == 0 && (text = malloc((size_t)size + 1)) != NULL) {
            const size_t got = fread(text, 1, (size_t)size, file);
            text[got] = '\0';
        }
    }
    fclose(file);
    return text;
}

// the session: the profile made at the first start, the interface set
bool nabto_open(void) {
    nabto_status_t status = nabtoOpenSession(&nabto_session, nabto_profile, nabto_password);
    if (status == NABTO_OPEN_CERT_OR_PK_FAILED || status == NABTO_NO_PROFILE) {
        printf("nabto: no profile '%s' in %s: making a self-signed one\n", nabto_profile, nabto_home);
        if ((status = nabtoCreateSelfSignedProfile(nabto_profile, nabto_password)) != NABTO_OK) {
            snprintf(nabto_error, sizeof(nabto_error), "can't make the profile: %s", nabtoStatusStr(status));
            return false;
        }
        status = nabtoOpenSession(&nabto_session, nabto_profile, nabto_password);
    }
    if (status != NABTO_OK) {
        snprintf(nabto_error, sizeof(nabto_error), "can't open a session: %s", nabtoStatusStr(status));
        nabto_session = NULL;
        return false;
    }
    char *interface = file_read(nabto_interface);
    if (interface == NULL) {
        snprintf(nabto_error, sizeof(nabto_error), "can't read the interface %s: %s", nabto_interface, strerror(errno));
        nabtoCloseSession(nabto_session);
        nabto_session = NULL;
        return false;
    }
    char *problem = NULL;
    status = nabtoRpcSetDefaultInterface(nabto_session, interface, &problem);
    free(interface);
    if (status != NABTO_OK) {
        snprintf(nabto_error, sizeof(nabto_error), "the interface %s: %s %s", nabto_interface, nabtoStatusStr(status), problem ? problem : "");
        if (problem != NULL)
            nabtoFree(problem);
        nabtoCloseSession(nabto_session);
        nabto_session = NULL;
        return false;
    }
    return true;
}

void nabto_close(void) {
    if (nabto_session != NULL)
        nabtoCloseSession(nabto_session);
    nabto_session = NULL;
}

bool nabto_begin(void) {
    mkdir(nabto_home, 0700);
    nabto_status_t status = nabtoStartup(nabto_home);
    if (status != NABTO_OK || (status = nabtoInstallDefaultStaticResources(NULL)) != NABTO_OK) {
        fprintf(stderr, "nabto: can't start the library (home %s): %s\n", nabto_home, nabtoStatusStr(status));
        return false;
    }
    nabto_started = true;
    char *version = NULL;
    if (nabtoVersionString(&version) == NABTO_OK && version != NULL) {
        printf("nabto: client library %s, home %s\n", version, nabto_home);
        nabtoFree(version);
    }
    if (!nabto_open()) {
        fprintf(stderr, "nabto: %s\n", nabto_error);
        return false;
    }
    return true;
}

void nabto_end(void) {
    nabto_close();
    if (nabto_started)
        nabtoShutdown();
    nabto_started = false;
}

// the first Nabto device found on the LAN (when nabto-device isn't set)
bool nabto_discover(void) {
    char **devices = NULL;
    int count = 0;
    if (nabtoGetLocalDevices(&devices, &count) != NABTO_OK)
        return false;
    for (int i = 0; i < count; i++) {
        if (i == 0)
            snprintf(nabto_device, sizeof(nabto_device), "%s", devices[i]);
        printf("nabto: found on the LAN: %s%s\n", devices[i], i == 0 ? " (taken)" : "");
        nabtoFree(devices[i]);
    }
    nabtoFree(devices);
    return count > 0;
}

// a query's raw string: URL-encoded, ended with a NUL (as the CALEON app sends them)
static void url_raw(char *out, const size_t size, const char *text) {
    size_t n = 0;
    for (const unsigned char *p = (const unsigned char *)text; *p != '\0' && n + 4 < size; p++)
        if (isalnum(*p) || *p == '-' || *p == '_' || *p == '.' || *p == '~')
            out[n++] = (char)*p;
        else
            n += (size_t)snprintf(out + n, size - n, "%%%02X", *p);
    snprintf(out + n, size - n, "%%00");
}

static const char *json_string(const cJSON *object, const char *name) {
    const cJSON *item = cJSON_GetObjectItemCaseSensitive(object, name);
    return cJSON_IsString(item) ? item->valuestring : "";
}

// a call: its response (the caller's to delete), or NULL with the reason in nabto_error. One that fails other than in the device's
// application (NP_E_...) is tried again: now and then the library goes by SOREL's relay, which refuses a self-signed profile, and the
// next goes on the LAN. A few failing in a row: the session afresh
cJSON *nabto_call(const char *query) {
    char url[512];
    snprintf(url, sizeof(url), "nabto://%s/%s", nabto_device, query);
    cJSON *response = NULL;
    for (int attempt = 1; attempt <= NABTO_ATTEMPTS && response == NULL; attempt++) {
        if (nabto_session == NULL && !nabto_open())
            break;
        char *json = NULL;
        const nabto_status_t status = nabtoRpcInvoke(nabto_session, url, &json);
        cJSON *document = json != NULL ? cJSON_Parse(json) : NULL;
        bool device = false; // the device's application said no: not worth another try
        if (status == NABTO_OK && document != NULL && cJSON_IsObject(cJSON_GetObjectItemCaseSensitive(document, "response")))
            response = cJSON_DetachItemFromObjectCaseSensitive(document, "response");
        else {
            const cJSON *problem = document ? cJSON_GetObjectItemCaseSensitive(document, "error") : NULL;
            const char *detail = json_string(problem, "detail"), *body = json_string(problem, "body"), *header = json_string(problem, "header");
            device = strncmp(detail, "NP_E_", 5) == 0;
            snprintf(nabto_error, sizeof(nabto_error), "%s: %s", query, device ? detail : *body ? body : *header ? header : nabtoStatusStr(status));
        }
        if (json != NULL)
            nabtoFree(json);
        cJSON_Delete(document);
        if (debug)
            printf("nabto: %s: %s (attempt %d)\n", url, response ? "ok" : nabto_error, attempt);
        if (device)
            break;
    }
    if (response != NULL) {
        nabto_failures = 0;
        nabto_last_ok = time(NULL);
        nabto_failing_since = 0;
    } else {
        if (nabto_failing_since == 0) {
            nabto_failing_since = time(NULL);
            fprintf(stderr, "nabto: %s (%s)\n", nabto_error, nabto_device);
        }
        if (++nabto_failures >= FAILURES_REOPEN) {
            nabto_close();
            nabto_failures = 0;
        }
    }
    return response;
}


// -----------------------------------------------------------------------------------------------------------------------------------------
// -----------------------------------------------------------------------------------------------------------------------------------------

// text as a number and its unit ("14.8°C": 14.8, "°C"; "40.2% RH": 40.2, "% RH"), or null ("--")
static void add_value(cJSON *object, const char *name, const char *text) {
    char *end = NULL;
    const double number = strtod(text, &end);
    if (end == text || !isfinite(number))
        cJSON_AddNullToObject(object, name);
    else
        cJSON_AddNumberToObject(object, name, number);
}

static void add_text_or_null(cJSON *object, const char *name, const char *text) {
    if (*text == '\0' || strcmp(text, "--") == 0)
        cJSON_AddNullToObject(object, name);
    else
        cJSON_AddStringToObject(object, name, text);
}

static void trim(char *text) {
    char *start = text;
    while (isspace((unsigned char)*start))
        start++;
    size_t length = strlen(start);
    while (length > 0 && isspace((unsigned char)start[length - 1]))
        length--;
    memmove(text, start, length);
    text[length] = '\0';
}

// "Target flow" -> "target_flow"
static void key_of(char *key, const size_t size, const char *text) {
    size_t n = 0;
    for (const unsigned char *p = (const unsigned char *)text; *p != '\0' && n + 1 < size; p++)
        if (isalnum(*p))
            key[n++] = (char)tolower(*p);
        else if (n > 0 && key[n - 1] != '_')
            key[n++] = '_';
    while (n > 0 && key[n - 1] == '_')
        n--;
    key[n] = '\0';
}

// an output's state: on (On, or a share over 0), off (Off), or not known (null)
static void add_on(cJSON *object, const char *state) {
    if (strncasecmp(state, "on", 2) == 0)
        cJSON_AddBoolToObject(object, "on", true);
    else if (strncasecmp(state, "off", 3) == 0)
        cJSON_AddBoolToObject(object, "on", false);
    else {
        char *end = NULL;
        const double share = strtod(state, &end);
        if (end != state && isfinite(share))
            cJSON_AddBoolToObject(object, "on", share > 0);
        else
            cJSON_AddNullToObject(object, "on");
    }
}

// -----------------------------------------------------------------------------------------------------------------------------------------
// -----------------------------------------------------------------------------------------------------------------------------------------

char status_lines[STATUS_LINES_MAXIMUM][LINE_MAXIMUM];
int status_lines_count = 0;

// System Status's pages, their lines in order: the page entered from Service values, then each "forward" while there's one
bool status_read(void) {
    char query[256], id[64], forward[64], parent[64], action[64];
    url_raw(parent, sizeof(parent), STATUS_PARENT);
    url_raw(action, sizeof(action), STATUS_ACTION);
    snprintf(query, sizeof(query), "action_2.json?id=%s&action=%s", parent, action);
    cJSON *node = nabto_call(query);
    if (node == NULL)
        return false;
    status_lines_count = 0;
    for (int page = 0; page < STATUS_PAGES_MAXIMUM; page++) {
        snprintf(id, sizeof(id), "%s", json_string(node, "id"));
        snprintf(forward, sizeof(forward), "%s", json_string(node, "forward"));
        const bool information = strcmp(json_string(node, "type"), "information") == 0;
        cJSON_Delete(node);
        if (!information || *id == '\0') {
            snprintf(nabto_error, sizeof(nabto_error), "System Status: page %d isn't one (%s)", page + 1, id);
            return false;
        }
        char encoded[96];
        url_raw(encoded, sizeof(encoded), id);
        snprintf(query, sizeof(query), "information.json?id=%s", encoded);
        cJSON *content = nabto_call(query);
        if (content == NULL)
            return false;
        const cJSON *line;
        cJSON_ArrayForEach(line, cJSON_GetObjectItemCaseSensitive(content, "menu")) {
            if (status_lines_count < STATUS_LINES_MAXIMUM) {
                snprintf(status_lines[status_lines_count], LINE_MAXIMUM, "%s", json_string(line, "text"));
                trim(status_lines[status_lines_count++]);
            }
        }
        cJSON_Delete(content);
        if (*forward == '\0')
            return true;
        char token[64];
        url_raw(token, sizeof(token), forward);
        snprintf(query, sizeof(query), "action_2.json?id=%s&action=%s", encoded, token);
        if ((node = nabto_call(query)) == NULL)
            return false;
    }
    return true;
}

// the lines as an object: time, outdoor, circuits [{name, mode, target_flow, flow, ...}], inputs [{input, value, unit, text}],
// outputs {"181.A": {label, state, on}, ...}, devices [{name, subscriber, version}]
cJSON *status_parse(const time_t ts) {
    enum { TOP, DATETIME, CIRCUIT, INPUTS, OUTPUTS, DEVICES } section = TOP;
    cJSON *system = cJSON_CreateObject();
    cJSON_AddNumberToObject(system, "ts", (double)ts);
    char when[LINE_MAXIMUM * 2 + 2] = "";
    int datetime_lines = 0;
    cJSON *circuits = cJSON_CreateArray(), *inputs = cJSON_CreateArray(), *outputs = cJSON_CreateObject(), *devices = cJSON_CreateArray();
    cJSON *circuit = NULL, *device = NULL;
    bool outdoor = false;
    for (int i = 0; i < status_lines_count; i++) {
        const char *line = status_lines[i];
        if (*line == '\0')
            continue;
        if (strcmp(line, "Date and Time:") == 0) {
            section = DATETIME, datetime_lines = 0;
            continue;
        }
        if (strcmp(line, "Inputs:") == 0) {
            section = INPUTS;
            continue;
        }
        if (strcmp(line, "Outputs:") == 0) {
            section = OUTPUTS;
            continue;
        }
        if (strncmp(line, "Privat CAN", 10) == 0 || strncmp(line, "Private CAN", 11) == 0) {
            section = DEVICES;
            continue;
        }
        const char *colon = strstr(line, ": ");
        char key[64], value[LINE_MAXIMUM];
        switch (section) {
        case DATETIME:
            snprintf(when + strlen(when), sizeof(when) - strlen(when), "%s%.*s", datetime_lines ? " " : "", LINE_MAXIMUM - 1, line);
            if (++datetime_lines == 2)
                section = TOP;
            break;
        case TOP:
        case CIRCUIT:
            if (colon != NULL && strncmp(line, "Outdoor", 7) == 0) {
                add_value(system, "outdoor", colon + 2);
                outdoor = true;
            } else if (colon == NULL) { // a circuit's name: "HC Pump 181.1"
                circuit = cJSON_CreateObject();
                cJSON_AddStringToObject(circuit, "name", line);
                cJSON_AddItemToArray(circuits, circuit);
                section = CIRCUIT;
            } else if (circuit != NULL) { // "Mode: Off", "Target flow: 30.0°C", "Flow: --"
                snprintf(value, sizeof(value), "%.*s", (int)(colon - line), line);
                key_of(key, sizeof(key), value);
                const char *text = colon + 2;
                char *end = NULL;
                const double number = strtod(text, &end);
                if (strcmp(text, "--") == 0)
                    cJSON_AddNullToObject(circuit, key);
                else if (end != text && isfinite(number))
                    cJSON_AddNumberToObject(circuit, key, number);
                else
                    cJSON_AddStringToObject(circuit, key, text);
            }
            break;
        case INPUTS:
            if (colon != NULL) { // "181.1: 14.4°C", "1: 40.2% RH", "181.N2: _/"
                cJSON *input = cJSON_CreateObject();
                snprintf(value, sizeof(value), "%.*s", (int)(colon - line), line);
                cJSON_AddStringToObject(input, "input", value);
                const char *text = colon + 2;
                add_value(input, "value", text);
                char *end = NULL;
                const double number = strtod(text, &end);
                if (end != text && isfinite(number)) {
                    while (*end == ' ')
                        end++;
                    cJSON_AddStringToObject(input, "unit", end);
                }
                cJSON_AddStringToObject(input, "text", text);
                cJSON_AddItemToArray(inputs, input);
            }
            break;
        case OUTPUTS:
            if (colon != NULL) { // "181.B Zone B: Off", "181.J --: Off": the output, its label (if any), its state
                const char *space = strchr(line, ' ');
                if (space == NULL || space > colon)
                    space = colon;
                char name[32];
                snprintf(name, sizeof(name), "%.*s", (int)(space - line), line);
                cJSON *output = cJSON_CreateObject();
                value[0] = '\0';
                if (space < colon)
                    snprintf(value, sizeof(value), "%.*s", (int)(colon - space - 1), space + 1);
                add_text_or_null(output, "label", value);
                cJSON_AddStringToObject(output, "state", colon + 2);
                add_on(output, colon + 2);
                cJSON_AddItemToObject(outputs, name, output);
            }
            break;
        case DEVICES: {
            const char *open = strrchr(line, '(');
            if (open != NULL) { // "°CALEON S(151)"
                device = cJSON_CreateObject();
                snprintf(value, sizeof(value), "%.*s", (int)(open - line), line);
                trim(value);
                cJSON_AddStringToObject(device, "name", value);
                cJSON_AddNumberToObject(device, "subscriber", atoi(open + 1));
                cJSON_AddItemToArray(devices, device);
            } else if (device != NULL && strncmp(line, "V:", 2) == 0) { // "V:33160"
                snprintf(value, sizeof(value), "%s", line + 2);
                trim(value);
                cJSON_AddStringToObject(device, "version", value);
            }
            break;
        }
        default:
            break;
        }
    }
    add_text_or_null(system, "time", when);
    if (!outdoor)
        cJSON_AddNullToObject(system, "outdoor");
    cJSON_AddItemToObject(system, "circuits", circuits);
    cJSON_AddItemToObject(system, "inputs", inputs);
    cJSON_AddItemToObject(system, "outputs", outputs);
    cJSON_AddItemToObject(system, "devices", devices);
    return system;
}

// -----------------------------------------------------------------------------------------------------------------------------------------
// -----------------------------------------------------------------------------------------------------------------------------------------

static void publish(const char *topic, cJSON *object) {
    char *text = cJSON_PrintUnformatted(object);
    if (text != NULL) {
        mqtt_send(topic, text, (int)strlen(text));
        free(text);
    }
}

int rooms_count = 0, rooms_said = ROOMS_MAXIMUM; // the rooms now, and those last published (at the start: any there might be)
char rooms_type[ROOMS_MAXIMUM][32];               // each room's type (its icon), as listed: how a zone names its rooms

// the zones (Settings > Zones): each one's output (System Status's "181.B Zone B") and the rooms it's for, by type, as the controller
// keeps them (a room's type stays with it when the rooms move up or down the list)
struct {
    char zone[32], output[32];
    int rooms;
    char type[ROOMS_MAXIMUM][32];
    int code[ROOMS_MAXIMUM];
} zones[ZONES_MAXIMUM];
int zones_count = 0;

static int room_of_type(const char *type) {
    for (int room = 0; room < rooms_count; room++)
        if (strcmp(rooms_type[room], type) == 0)
            return room;
    return -1;
}

// the outputs (zones) a room is on, as ["181.B", ...]
static void add_zones_of_room(cJSON *object, const int room) {
    if (zones_count == 0 || room < 0 || room >= rooms_count)
        return;
    cJSON *list = cJSON_AddArrayToObject(object, "zones");
    for (int z = 0; z < zones_count; z++)
        for (int r = 0; r < zones[z].rooms; r++)
            if (strcmp(zones[z].type[r], rooms_type[room]) == 0)
                cJSON_AddItemToArray(list, cJSON_CreateString(zones[z].output));
}

// the rooms an output (zone) is for, as [{room, type}] (room: its index now, null if not in the list)
static void add_rooms_of_output(cJSON *object, const char *output) {
    for (int z = 0; z < zones_count; z++) {
        if (strcmp(zones[z].output, output) != 0)
            continue;
        cJSON *list = cJSON_AddArrayToObject(object, "rooms");
        for (int r = 0; r < zones[z].rooms; r++) {
            cJSON *one = cJSON_CreateObject();
            const int room = room_of_type(zones[z].type[r]);
            if (room >= 0)
                cJSON_AddNumberToObject(one, "room", room);
            else
                cJSON_AddNullToObject(one, "room");
            cJSON_AddStringToObject(one, "type", zones[z].type[r]);
            cJSON_AddItemToArray(list, one);
        }
    }
}

struct {
    char name[32];
    char state[64];
} outputs_said[OUTPUTS_MAXIMUM];
int outputs_said_count = 0;
cJSON *system_last = NULL; // the last read, for a request

bool zones_moved = false; // the zones (or the rooms they're for) changed: each output said again

// System Status read and published, and each output that changed (or each, at a refresh, or when the zones moved)
bool system_publish(const time_t ts, bool everything) {
    if (!status_read())
        return false;
    everything = everything || zones_moved;
    zones_moved = false;
    cJSON *system = status_parse(ts);
    publish(topic_system, system);
    const cJSON *output;
    cJSON_ArrayForEach(output, cJSON_GetObjectItemCaseSensitive(system, "outputs")) {
        const char *state = json_string(output, "state");
        int i = 0;
        while (i < outputs_said_count && strcmp(outputs_said[i].name, output->string) != 0)
            i++;
        bool first = false;
        if (i == outputs_said_count) {
            if (outputs_said_count == OUTPUTS_MAXIMUM)
                continue;
            snprintf(outputs_said[outputs_said_count++].name, sizeof(outputs_said[0].name), "%s", output->string);
            outputs_said[i].state[0] = '\0', first = true;
        }
        if (!everything && !first && strcmp(outputs_said[i].state, state) == 0)
            continue;
        if (outputs_said[i].state[0] != '\0' && strcmp(outputs_said[i].state, state) != 0)
            printf("output: %s %s -> %s\n", output->string, outputs_said[i].state, state);
        snprintf(outputs_said[i].state, sizeof(outputs_said[i].state), "%s", state);
        cJSON *one = cJSON_Duplicate(output, true);
        cJSON_AddStringToObject(one, "output", output->string);
        add_rooms_of_output(one, output->string);
        cJSON_AddNumberToObject(one, "ts", (double)ts);
        char topic[192];
        snprintf(topic, sizeof(topic), "%s/output/%s", mqtt_topic, output->string);
        publish(topic, one);
        cJSON_Delete(one);
    }
    cJSON_Delete(system_last);
    system_last = system;
    return true;
}

// -----------------------------------------------------------------------------------------------------------------------------------------
// -----------------------------------------------------------------------------------------------------------------------------------------

// a room's state, as the app reads and sets it: a string empty is left as it is, and a step (tdelta) of 0 leaves the setpoint. A mode
// set ends a vacation; a vacation set ("YYYY-MM-DD HH:MM") starts one
cJSON *room_set(const int room, const int tdelta, const char *mode, const char *vacation) {
    char query[384], mode_raw[64], vacation_raw[96];
    url_raw(mode_raw, sizeof(mode_raw), mode ? mode : "");
    url_raw(vacation_raw, sizeof(vacation_raw), vacation ? vacation : "");
    snprintf(query, sizeof(query), "room_state.json?id=%d&tdelta=%d&vacation=%s&season=%%00&mode=%s&name=%%00", room, tdelta, vacation_raw, mode_raw);
    return nabto_call(query);
}

cJSON *room_state(const int room, const int tdelta) {
    return room_set(room, tdelta, NULL, NULL);
}

static double setpoint_of(const cJSON *state) {
    const char *text = json_string(state, "tset");
    char *end = NULL;
    const double value = strtod(text, &end);
    return end != text && isfinite(value) ? value : NAN;
}

// a room as published: <mqtt-topic>/room/<index>
cJSON *room_object(const time_t ts, const int room, const cJSON *listed, const cJSON *state) {
    cJSON *object = cJSON_CreateObject();
    cJSON_AddNumberToObject(object, "room", room);
    add_text_or_null(object, "name", listed ? json_string(listed, "name") : json_string(state, "name"));
    if (listed != NULL) {
        add_text_or_null(object, "type", json_string(listed, "type"));
        add_value(object, "temperature", json_string(listed, "temperature"));
        add_value(object, "humidity", json_string(listed, "humidity"));
    }
    if (state != NULL) {
        add_text_or_null(object, "mode", json_string(state, "mode"));
        add_text_or_null(object, "season", json_string(state, "season"));
        add_value(object, "tset", json_string(state, "tset"));
        add_text_or_null(object, "vacation", json_string(state, "vacation"));
    }
    add_zones_of_room(object, room);
    cJSON_AddNumberToObject(object, "ts", (double)ts);
    return object;
}

static void room_publish(const int room, cJSON *object) {
    char topic[160];
    snprintf(topic, sizeof(topic), "%s/room/%d", mqtt_topic, room);
    publish(topic, object);
}

// a menu node entered from another (action_2, as the app's tap): the node, or NULL
static cJSON *menu_enter(const char *id, const char *action) {
    char query[256], id_raw[96], action_raw[96];
    url_raw(id_raw, sizeof(id_raw), id);
    url_raw(action_raw, sizeof(action_raw), action);
    snprintf(query, sizeof(query), "action_2.json?id=%s&action=%s", id_raw, action_raw);
    cJSON *node = nabto_call(query);
    if (node != NULL && *json_string(node, "id") == '\0') {
        snprintf(nabto_error, sizeof(nabto_error), "menu: %s from %s isn't a node", action, id);
        cJSON_Delete(node);
        node = NULL;
    }
    return node;
}

// a node's list (string_list_2 for a "string list", dynamic_list_2 for a "dynamic list"): its menu, or NULL
static cJSON *menu_list(const char *query_name, const char *id) {
    char query[256], id_raw[96];
    url_raw(id_raw, sizeof(id_raw), id);
    snprintf(query, sizeof(query), "%s.json?id=%s", query_name, id_raw);
    return nabto_call(query);
}

// a node entered by the title of an entry in its string list: its id (into next), or false
static bool menu_follow(const char *id, const char *title, char *next, const size_t size) {
    cJSON *list = menu_list("string_list_2", id);
    if (list == NULL)
        return false;
    const char *action = NULL;
    const cJSON *entry;
    cJSON_ArrayForEach(entry, cJSON_GetObjectItemCaseSensitive(list, "menu"))
        if (strcmp(json_string(entry, "title"), title) == 0)
            action = json_string(entry, "action");
    cJSON *node = action != NULL && strncmp(action, "goto:", 5) == 0 ? menu_enter(id, action) : NULL;
    if (action == NULL || strncmp(action, "goto:", 5) != 0)
        snprintf(nabto_error, sizeof(nabto_error), "menu: no \"%s\" in %s", title, id);
    cJSON_Delete(list);
    if (node == NULL)
        return false;
    snprintf(next, size, "%s", json_string(node, "id"));
    cJSON_Delete(node);
    return true;
}

// an output's name from System Status (its label: "Zone B" is "181.B"), or the zone's own if not there
static void output_of_zone(char *output, const size_t size, const char *zone) {
    const cJSON *item, *outputs = cJSON_GetObjectItemCaseSensitive(system_last, "outputs"); // (none yet: NULL)
    cJSON_ArrayForEach(item, outputs)
        if (strcmp(json_string(item, "label"), zone) == 0) {
            snprintf(output, size, "%s", item->string);
            return;
        }
    snprintf(output, size, "%s", zone);
}

// the zones read from the menu, Expert > Settings > Zones > each "Zone X" > Room: the rooms highlighted are the zone's (each entry's
// action is "bit:<code>", the room's type: never sent, it'd toggle the room). Only entering and reading: nothing's changed
bool zones_read(void) {
    char settings[64], list_id[64];
    cJSON *node = menu_enter(ZONES_PARENT, ZONES_SETTINGS);
    if (node == NULL)
        return false;
    snprintf(settings, sizeof(settings), "%s", json_string(node, "id"));
    cJSON_Delete(node);
    if (!menu_follow(settings, "Zones", list_id, sizeof(list_id)))
        return false;
    cJSON *list = menu_list("string_list_2", list_id);
    if (list == NULL)
        return false;
    __typeof__(zones) found;
    memset(found, 0, sizeof(found));
    int count = 0;
    bool ok = true;
    const cJSON *entry;
    cJSON_ArrayForEach(entry, cJSON_GetObjectItemCaseSensitive(list, "menu")) {
        const char *title = json_string(entry, "title");
        if (strncmp(title, "Zone ", 5) != 0 || count == ZONES_MAXIMUM)
            continue;
        char zone_id[64], room_id[64];
        cJSON *zone = menu_enter(list_id, json_string(entry, "action"));
        if (zone == NULL) {
            ok = false;
            break;
        }
        snprintf(zone_id, sizeof(zone_id), "%s", json_string(zone, "id"));
        cJSON_Delete(zone);
        cJSON *rooms = menu_follow(zone_id, "Room", room_id, sizeof(room_id)) ? menu_list("dynamic_list_2", room_id) : NULL;
        if (rooms == NULL) {
            ok = false;
            break;
        }
        snprintf(found[count].zone, sizeof(found[count].zone), "%s", title);
        output_of_zone(found[count].output, sizeof(found[count].output), title);
        const cJSON *choice;
        cJSON_ArrayForEach(choice, cJSON_GetObjectItemCaseSensitive(rooms, "menu")) {
            const cJSON *highlighted = cJSON_GetObjectItemCaseSensitive(choice, "highlighted");
            const char *action = json_string(choice, "action");
            if (!cJSON_IsNumber(highlighted) || highlighted->valueint == 0 || found[count].rooms == ROOMS_MAXIMUM)
                continue;
            const int r = found[count].rooms++;
            snprintf(found[count].type[r], sizeof(found[count].type[r]), "%s", json_string(choice, "icon"));
            found[count].code[r] = strncmp(action, "bit:", 4) == 0 ? atoi(action + 4) : -1;
        }
        cJSON_Delete(rooms);
        count++;
    }
    cJSON_Delete(list);
    if (!ok || count == 0) {
        if (ok)
            snprintf(nabto_error, sizeof(nabto_error), "menu: no zones in %s", list_id);
        return false;
    }
    if (count != zones_count || memcmp(found, zones, sizeof(found)) != 0) {
        if (zones_count > 0)
            printf("zones: changed\n");
        memcpy(zones, found, sizeof(zones));
        zones_count = count;
        zones_moved = true;
    }
    return true;
}

// the zones, <mqtt-topic>/zones: {"181.B": {zone, rooms: [{room, type, code}]}, ...}
cJSON *zones_object(const time_t ts) {
    cJSON *object = cJSON_CreateObject(), *all = cJSON_AddObjectToObject(object, "zones");
    for (int z = 0; z < zones_count; z++) {
        cJSON *one = cJSON_AddObjectToObject(all, zones[z].output);
        cJSON_AddStringToObject(one, "zone", zones[z].zone);
        add_rooms_of_output(one, zones[z].output);
        cJSON *room;
        int r = 0;
        cJSON_ArrayForEach(room, cJSON_GetObjectItemCaseSensitive(one, "rooms"))
            cJSON_AddNumberToObject(room, "code", zones[z].code[r++]);
    }
    cJSON_AddNumberToObject(object, "ts", (double)ts);
    return object;
}

void zones_publish(const time_t ts) {
    cJSON *object = zones_object(ts);
    publish(topic_zones, object);
    cJSON_Delete(object);
}

// the rooms: the list (names, temperatures), then each one's state
bool rooms_publish(const time_t ts) {
    cJSON *list = nabto_call("room_list.json?");
    if (list == NULL)
        return false;
    const cJSON *rooms = cJSON_GetObjectItemCaseSensitive(list, "rooms");
    const int count = cJSON_GetArraySize(rooms);
    const int was = rooms_count;
    rooms_count = count < ROOMS_MAXIMUM ? count : ROOMS_MAXIMUM;
    bool moved = rooms_count != was;
    for (int room = 0; room < rooms_count; room++) {
        const char *type = json_string(cJSON_GetArrayItem(rooms, room), "type");
        moved = moved || strcmp(rooms_type[room], type) != 0;
        snprintf(rooms_type[room], sizeof(rooms_type[room]), "%s", type);
    }
    if (moved && zones_count > 0)
        zones_moved = true, zones_publish(ts); // the outputs (and zones) said afresh, with the rooms where they are now
    bool ok = true;
    for (int room = 0; room < rooms_count; room++) {
        cJSON *state = room_state(room, 0);
        if (state == NULL)
            ok = false;
        cJSON *object = room_object(ts, room, cJSON_GetArrayItem(rooms, room), state);
        room_publish(room, object);
        cJSON_Delete(object);
        cJSON_Delete(state);
    }
    cJSON_Delete(list);
    for (int room = rooms_count; room < rooms_said; room++) { // a room gone (or one left from before): its retained topic cleared
        char topic[160];
        snprintf(topic, sizeof(topic), "%s/room/%d", mqtt_topic, room);
        mqtt_send(topic, "", 0);
    }
    if (rooms_said != ROOMS_MAXIMUM && rooms_said != rooms_count)
        printf("rooms: %d (were %d)\n", rooms_count, rooms_said);
    rooms_said = rooms_count;
    return ok;
}

// -----------------------------------------------------------------------------------------------------------------------------------------
// -----------------------------------------------------------------------------------------------------------------------------------------

char *log_said = NULL; // the entries last published

// the controller's message log, when it changed (or at a refresh)
bool log_publish(const time_t ts, const bool everything) {
    cJSON *response = nabto_call("message_log.json?");
    if (response == NULL)
        return false;
    cJSON *entries = cJSON_CreateArray();
    const cJSON *entry;
    cJSON_ArrayForEach(entry, cJSON_GetObjectItemCaseSensitive(response, "log")) {
        cJSON *one = cJSON_CreateObject();
        cJSON_AddStringToObject(one, "time", json_string(entry, "dt"));
        cJSON_AddStringToObject(one, "text", json_string(entry, "msg"));
        cJSON_AddItemToArray(entries, one);
    }
    cJSON_Delete(response);
    char *text = cJSON_PrintUnformatted(entries);
    if (text != NULL && (everything || log_said == NULL || strcmp(text, log_said) != 0)) {
        cJSON *object = cJSON_CreateObject();
        cJSON_AddItemToObject(object, "entries", entries);
        cJSON_AddNumberToObject(object, "ts", (double)ts);
        publish(topic_log, object);
        cJSON_Delete(object);
        free(log_said);
        log_said = text;
    } else {
        cJSON_Delete(entries);
        free(text);
    }
    return true;
}

// the device: its id and versions
bool device_publish(const time_t ts) {
    cJSON *response = nabto_call("versions.json?");
    if (response == NULL)
        return false;
    cJSON *object = cJSON_CreateObject();
    cJSON_AddStringToObject(object, "device", nabto_device);
    cJSON_AddStringToObject(object, "firmware", json_string(response, "firmware"));
    cJSON_AddStringToObject(object, "nabto", json_string(response, "nabto"));
    cJSON_AddNumberToObject(object, "ts", (double)ts);
    publish(topic_device, object);
    cJSON_Delete(object);
    cJSON_Delete(response);
    return true;
}

// -----------------------------------------------------------------------------------------------------------------------------------------
// -----------------------------------------------------------------------------------------------------------------------------------------

static const request_op_t request_ops[] = {
    { "refresh", "", "read it all now, and publish it (System Status, the rooms, the log, the device)", false },
    { "system", "", "System Status now: the outputs, the heating circuit, the inputs", false },
    { "room", "room (0..)", "a room's state now: its temperature, mode, season, setpoint, vacation", false },
    { "log", "", "the controller's message log now", false },
    { "zones", "", "the zones read now from the menu (Settings > Zones): each output's rooms", false },
    { "setpoint", "room (0..), tset (5..30, in 0.5) or step (+/- steps of 0.5)", "a room's setpoint, in the mode it's in (the controller keeps it for that mode)", true },
    { "mode", "room (0.. or \"all\"), mode (regular, eco, turbo, off)", "a room's mode, or every room's (as the app's for all): its setpoints are the mode's; ends a vacation", true },
    { "vacation", "room (0.. or \"all\"), until (\"YYYY-MM-DD HH:MM\", local)", "a vacation (holiday) until then, when the room goes back to its mode; a mode set ends it sooner", true },
};

// the modes a room can be set to, as the controller names them (the app's comfort is "turbo")
static const char *const ROOM_MODES[] = { "regular", "eco", "turbo", "off" };

static bool request_room(const cJSON *request, int *room, char *error, const size_t error_size) {
    if (rooms_count == 0 && !rooms_publish(time(NULL))) {
        snprintf(error, error_size, "can't read the rooms: %s", nabto_error);
        return false;
    }
    return request_integer(request, "room", 0, rooms_count - 1, room, error, error_size);
}

// a request's rooms: one (room: 0..) or every one (room: "all"), as first..last
static bool request_rooms(const cJSON *request, int *first, int *last, char *error, const size_t error_size) {
    const cJSON *room = cJSON_GetObjectItemCaseSensitive(request, "room");
    if (cJSON_IsString(room) && strcmp(room->valuestring, "all") == 0) {
        if (rooms_count == 0 && !rooms_publish(time(NULL))) {
            snprintf(error, error_size, "can't read the rooms: %s", nabto_error);
            return false;
        }
        *first = 0, *last = rooms_count - 1;
        return true;
    }
    if (!request_room(request, first, error, error_size))
        return false;
    *last = *first;
    return true;
}

// the rooms set (a mode, or a vacation), each read back and checked; the rooms published afresh
static bool request_room_set(const cJSON *request, const char *mode, const char *vacation, cJSON *result, char *error, const size_t error_size) {
    int first, last;
    if (!request_rooms(request, &first, &last, error, error_size))
        return false;
    cJSON *rooms = cJSON_AddArrayToObject(result, "rooms");
    int failed = 0;
    for (int room = first; room <= last; room++) {
        cJSON *set = room_set(room, 0, mode, vacation), *now = NULL;
        bool ok = false;
        for (int read = 0; set != NULL && !ok && read < READBACK_TRIES; read++) { // a vacation ended shows a moment later
            if (read > 0)
                sleep(1);
            cJSON_Delete(now);
            now = room_state(room, 0);
            ok = now != NULL && strcmp(json_string(now, mode ? "mode" : "vacation"), mode ? mode : vacation) == 0;
        }
        cJSON *one = now ? room_object(time(NULL), room, NULL, now) : cJSON_CreateObject();
        if (now == NULL)
            cJSON_AddNumberToObject(one, "room", room);
        cJSON_AddBoolToObject(one, "ok", ok);
        if (!ok) {
            cJSON_AddStringToObject(one, "error", now ? "not taken (read back otherwise)" : nabto_error);
            failed++;
        }
        cJSON_AddItemToArray(rooms, one);
        printf("%s: room %d, %s%s\n", mode ? "mode" : "vacation", room, mode ? mode : vacation, ok ? "" : " - not taken");
        cJSON_Delete(set);
        cJSON_Delete(now);
    }
    rooms_publish(time(NULL));
    if (failed > 0) {
        snprintf(error, error_size, "%d of %d rooms not set", failed, last - first + 1);
        return false;
    }
    return true;
}

static bool request_mode(const cJSON *request, cJSON *result, char *error, const size_t error_size) {
    const cJSON *mode = cJSON_GetObjectItemCaseSensitive(request, "mode");
    for (size_t i = 0; cJSON_IsString(mode) && i < sizeof(ROOM_MODES) / sizeof(ROOM_MODES[0]); i++)
        if (strcmp(mode->valuestring, ROOM_MODES[i]) == 0)
            return request_room_set(request, ROOM_MODES[i], NULL, result, error, error_size);
    snprintf(error, error_size, "mode: regular, eco, turbo or off, please");
    return false;
}

// until: "YYYY-MM-DD HH:MM", local, in the future
static bool request_vacation(const cJSON *request, cJSON *result, char *error, const size_t error_size) {
    const cJSON *until = cJSON_GetObjectItemCaseSensitive(request, "until");
    struct tm when = { 0 };
    const char *end = cJSON_IsString(until) && strlen(until->valuestring) == 16 ? strptime(until->valuestring, "%Y-%m-%d %H:%M", &when) : NULL;
    if (end == NULL || *end != '\0') {
        snprintf(error, error_size, "until: \"YYYY-MM-DD HH:MM\" (local), please");
        return false;
    }
    when.tm_isdst = -1;
    if (mktime(&when) <= time(NULL)) {
        snprintf(error, error_size, "until: %s has passed", until->valuestring);
        return false;
    }
    return request_room_set(request, NULL, until->valuestring, result, error, error_size);
}

// to tset (or by step): one step at a time, as the app's + and -, then read back
static bool request_setpoint(const cJSON *request, cJSON *result, char *error, const size_t error_size) {
    int room;
    if (!request_room(request, &room, error, error_size))
        return false;
    cJSON *state = room_state(room, 0);
    if (state == NULL) {
        snprintf(error, error_size, "can't read room %d: %s", room, nabto_error);
        return false;
    }
    const double before = setpoint_of(state);
    cJSON_Delete(state);
    if (isnan(before)) {
        snprintf(error, error_size, "room %d has no setpoint to change", room);
        return false;
    }
    const cJSON *tset = cJSON_GetObjectItemCaseSensitive(request, "tset"), *step = cJSON_GetObjectItemCaseSensitive(request, "step");
    long steps;
    if (cJSON_IsNumber(tset)) {
        if (tset->valuedouble < SETPOINT_MINIMUM || tset->valuedouble > SETPOINT_MAXIMUM) {
            snprintf(error, error_size, "tset: %.1f..%.1f (not %g)", SETPOINT_MINIMUM, SETPOINT_MAXIMUM, tset->valuedouble);
            return false;
        }
        steps = lround((tset->valuedouble - before) / SETPOINT_STEP);
    } else if (cJSON_IsNumber(step)) {
        int value;
        if (!request_integer(request, "step", -SETPOINT_STEPS_MAXIMUM, SETPOINT_STEPS_MAXIMUM, &value, error, error_size))
            return false;
        steps = value;
        if (before + (double)steps * SETPOINT_STEP < SETPOINT_MINIMUM - 0.01 || before + (double)steps * SETPOINT_STEP > SETPOINT_MAXIMUM + 0.01) {
            snprintf(error, error_size, "step: %.1f %+ld steps is outside %.1f..%.1f", before, steps, SETPOINT_MINIMUM, SETPOINT_MAXIMUM);
            return false;
        }
    } else {
        snprintf(error, error_size, "tset (a setpoint) or step (+/- steps of %.1f), please", SETPOINT_STEP);
        return false;
    }
    if (labs(steps) > SETPOINT_STEPS_MAXIMUM) {
        snprintf(error, error_size, "%ld steps at once: at most %d", steps, SETPOINT_STEPS_MAXIMUM);
        return false;
    }
    printf("setpoint: room %d, %.1f %+ld steps\n", room, before, steps);
    for (long i = 0; i < labs(steps); i++) {
        cJSON *after = room_state(room, steps > 0 ? 1 : -1);
        if (after == NULL) {
            snprintf(error, error_size, "room %d: step %ld of %ld failed: %s", room, i + 1, labs(steps), nabto_error);
            return false;
        }
        cJSON_Delete(after);
    }
    cJSON *now = room_state(room, 0);
    if (now == NULL) {
        snprintf(error, error_size, "room %d: set, but can't read it back: %s", room, nabto_error);
        return false;
    }
    const double after = setpoint_of(now);
    cJSON *object = room_object(time(NULL), room, NULL, now);
    cJSON_Delete(now);
    cJSON_AddNumberToObject(result, "room", room);
    cJSON_AddNumberToObject(result, "before", before);
    cJSON_AddNumberToObject(result, "steps", (double)steps);
    cJSON_AddNumberToObject(result, "tset", after);
    cJSON_AddItemToObject(result, "state", cJSON_Duplicate(object, true));
    cJSON_Delete(object);
    rooms_publish(time(NULL)); // the room afresh, with its temperature (the list's)
    printf("setpoint: room %d, %.1f -> %.1f\n", room, before, after);
    return true;
}

static bool request_handle(const char *op, const cJSON *request, cJSON *result, char *error, const size_t error_size) {
    const time_t now = time(NULL);
    if (strcmp(op, "refresh") == 0) {
        bool ok = system_publish(now, true);
        ok = rooms_publish(now) && ok;
        ok = log_publish(now, true) && ok;
        ok = device_publish(now) && ok;
        if (!ok) {
            snprintf(error, error_size, "not all read: %s", nabto_error);
            return false;
        }
        cJSON_AddNumberToObject(result, "rooms", rooms_count);
        cJSON_AddNumberToObject(result, "outputs", outputs_said_count);
        return true;
    }
    if (strcmp(op, "system") == 0) {
        if (!system_publish(now, false)) {
            snprintf(error, error_size, "can't read System Status: %s", nabto_error);
            return false;
        }
        cJSON_AddItemToObject(result, "system", cJSON_Duplicate(system_last, true));
        return true;
    }
    if (strcmp(op, "room") == 0) {
        int room;
        if (!request_room(request, &room, error, error_size))
            return false;
        cJSON *state = room_state(room, 0);
        if (state == NULL) {
            snprintf(error, error_size, "can't read room %d: %s", room, nabto_error);
            return false;
        }
        cJSON_AddItemToObject(result, "state", room_object(now, room, NULL, state));
        cJSON_Delete(state);
        return true;
    }
    if (strcmp(op, "log") == 0) {
        if (!log_publish(now, false)) {
            snprintf(error, error_size, "can't read the log: %s", nabto_error);
            return false;
        }
        cJSON *entries = log_said ? cJSON_Parse(log_said) : NULL;
        if (entries != NULL)
            cJSON_AddItemToObject(result, "entries", entries);
        return true;
    }
    if (strcmp(op, "zones") == 0) {
        if (!zones_read()) {
            snprintf(error, error_size, "can't read the zones: %s", nabto_error);
            return false;
        }
        zones_publish(now);
        cJSON *object = zones_object(now);
        cJSON_AddItemToObject(result, "zones", cJSON_DetachItemFromObjectCaseSensitive(object, "zones"));
        cJSON_Delete(object);
        return true;
    }
    if (strcmp(op, "setpoint") == 0)
        return request_setpoint(request, result, error, error_size);
    if (strcmp(op, "mode") == 0)
        return request_mode(request, result, error, error_size);
    if (strcmp(op, "vacation") == 0)
        return request_vacation(request, result, error, error_size);
    snprintf(error, error_size, "no op '%s'", op);
    return false;
}

// ping's: the device, and how the calls are doing
static void request_ping_link(cJSON *result) {
    cJSON *link = cJSON_AddObjectToObject(result, "link");
    cJSON *nabto = cJSON_AddObjectToObject(link, "nabto");
    cJSON_AddStringToObject(nabto, "device", nabto_device);
    cJSON_AddNumberToObject(nabto, "interval", interval);
    cJSON_AddBoolToObject(nabto, "ok", nabto_last_ok != 0 && nabto_failing_since == 0);
    if (nabto_last_ok != 0)
        cJSON_AddNumberToObject(nabto, "last", (double)nabto_last_ok);
    if (nabto_failing_since != 0) {
        cJSON_AddNumberToObject(nabto, "failing_since", (double)nabto_failing_since);
        cJSON_AddStringToObject(nabto, "error", nabto_error);
    }
    cJSON_AddNumberToObject(nabto, "rooms", rooms_count);
}

void message_receive(const char *topic, const char *payload, const int length) {
    request_receive(topic, payload, length);
}

// -----------------------------------------------------------------------------------------------------------------------------------------
// -----------------------------------------------------------------------------------------------------------------------------------------

// on the clock: System Status each interval (at :00 and :30), the rooms each rooms-interval, the log each log-interval, everything
// said again each refresh; a line when the controller stops answering, and when it answers again
void execute(volatile bool *running) {
    printf("executing (device='%s', interval=%d, rooms-interval=%d, log-interval=%d, refresh=%d seconds, topic='%s')\n", nabto_device, interval, rooms_interval, log_interval, refresh, mqtt_topic);
    time_t rooms_next = 0, log_next = 0, refresh_next = 0, zones_next = 0;
    bool failing = false;
    while (*running) {
        const time_t now = time(NULL);
        const bool everything = now >= refresh_next;
        const bool ok = system_publish(now, everything);
        if (ok && (now >= zones_next || everything)) { // the zones, before the rooms (they say their zones)
            if (zones_read())
                zones_publish(now), zones_next = (now / refresh + 1) * refresh;
            else
                fprintf(stderr, "zones: can't be read (%s), will retry\n", nabto_error), zones_next = now + ZONES_RETRY;
        }
        if (ok && now >= rooms_next)
            rooms_publish(now), rooms_next = (now / rooms_interval + 1) * rooms_interval;
        if (ok && now >= log_next)
            log_publish(now, everything), log_next = (now / log_interval + 1) * log_interval;
        if (ok && everything)
            device_publish(now), refresh_next = (now / refresh + 1) * refresh;
        if (!ok && !failing)
            fprintf(stderr, "nabto: the controller can't be read (%s), will retry every %d seconds\n", nabto_error, interval), failing = true;
        else if (ok && failing)
            printf("nabto: the controller answers again\n"), failing = false;
        const time_t next = (time(NULL) / interval + 1) * interval;
        while (*running && time(NULL) < next) { // waiting: the requests answered meanwhile
            request_poll(request_handle, request_ping_link);
            mqtt_poll();
            usleep(REQUEST_POLL_MS * 1000);
        }
    }
}

// -----------------------------------------------------------------------------------------------------------------------------------------
// -----------------------------------------------------------------------------------------------------------------------------------------

volatile bool running = true;

void signal_handler(int sig __attribute__((unused))) {
    if (running) {
        printf("stopping\n");
        running = false;
    }
}

int main(int argc, const char **argv) {
    setbuf(stdout, NULL);
    printf("starting\n");
    signal(SIGINT, signal_handler);
    signal(SIGTERM, signal_handler);
    if (!config(argc, argv)) {
        fprintf(stderr, "failed to load config\n");
        return EXIT_FAILURE;
    }
    if (!nabto_begin()) {
        nabto_end();
        return EXIT_FAILURE;
    }
    if (*nabto_device == '\0' && !nabto_discover()) {
        fprintf(stderr, "nabto: no nabto-device set, and none found on the LAN\n");
        nabto_end();
        return EXIT_FAILURE;
    }
    if (!mqtt_begin(&mqtt_config) || !mqtt_message_callback_register(message_receive) || !request_begin(MQTT_CLIENT_DEFAULT, mqtt_topic, request_ops, (int)(sizeof(request_ops) / sizeof(request_ops[0])), requests, debug)) {
        fprintf(stderr, "failed to connect mqtt\n");
        mqtt_end();
        nabto_end();
        return EXIT_FAILURE;
    }
    execute(&running);
    mqtt_end();
    nabto_end();
    cJSON_Delete(system_last);
    free(log_said);
    printf("stopped\n");
    return EXIT_SUCCESS;
}

// -----------------------------------------------------------------------------------------------------------------------------------------
// -----------------------------------------------------------------------------------------------------------------------------------------
