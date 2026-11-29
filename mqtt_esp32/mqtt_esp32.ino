/*
 * =====================================================================
 *  PRUEBA DE MINIMOS - Ejercicio 2   (Informatica Industrial, GIERM-UMA)
 *  Autor: David Sanchez Jimenez
 *  ESP32-C3 + FreeRTOS + DHT11 + MQTT con token y umbrales remotos
 * =====================================================================
 *  1. Tarea "MQTT Service" (independiente): conecta WiFi y MQTT y
 *     mantiene la reconexion automatica.
 *  2. Suscrita a examen/config/<HOSTNAME> ANTES de pedir el token,
 *     publica {"nombre":"..."} en examen/token/<HOSTNAME>.
 *  3. Al recibir {"token":"...","temp":27,"hum":70} guarda el token y
 *     los umbrales y da un semaforo. Hasta entonces NO se publican datos.
 *  4. Tarea "Sensor": lee el DHT11 cada 5 s (vTaskDelayUntil) y
 *     comprueba (temperatura > umbral_temp) || (humedad > umbral_hum).
 *  5. Envio a examen/envio/<HOSTNAME>:
 *       - con alarma -> en cada lectura (cada 5 s, inmediato)
 *       - sin alarma -> cada 30 s
 *       - a los 30 s se envia tambien aunque la alarma siga activa
 *     (si coinciden ambas condiciones se envia un unico mensaje).
 *     Formato: {"token","sensor":{"temp","hum"},"nombre","MAC","IP","alarma"}
 *
 *  Placa: ESP32C3 Dev Module (USB CDC On Boot: Enabled)
 *  Librerias: PubSubClient, ArduinoJson 7, DHT sensor library for ESPx
 * =====================================================================
 */
#include <WiFi.h>
#include <PubSubClient.h>
#include <ArduinoJson.h>
#include "DHTesp.h"

// Macro de depuracion: [tarea - funcion():linea]
#define DEBUG_STRING "[" + String(pcTaskGetName(NULL)) + " - " + String(__FUNCTION__) + "():" + String(__LINE__) + "] "

// ------------------------- CONFIGURACION -----------------------------
#define DHT_PIN 4                                  // GPIO del DATA del DHT11
const char* NOMBRE = "David Sánchez Jiménez";      // nombre del estudiante

const char* ssid        = "infind";
const char* password    = "1518wifi";
const char* mqtt_server = "iot.ac.uma.es";
const int   mqtt_port   = 1883;
const char* mqtt_user   = "infind";
const char* mqtt_pass   = "zancudo";

#define PERIODO_LECTURA_MS    5000                 // lectura del sensor
#define PERIODO_ENVIO_MS     30000                 // envio periodico
#define REINTENTO_TOKEN_MS   10000                 // repetir peticion si no hay config

#define PRIO_MQTT   1                              // mantenimiento de la conexion
#define PRIO_SENSOR 2                              // sensor: mas prioridad que MQTT
// ---------------------------------------------------------------------

WiFiClient wClient;
PubSubClient mqtt_client(wClient);
DHTesp dht;

String HOSTNAME;
String topic_TOKEN;    // examen/token/<HOSTNAME>   (publicar)
String topic_CONFIG;   // examen/config/<HOSTNAME>  (suscribir)
String topic_ENVIO;    // examen/envio/<HOSTNAME>   (publicar)

// Configuracion recibida. Se escribe en el callback (dentro de loop(),
// con el mutex cogido) y se lee en publica_datos() tambien con el mutex.
String token = "";
float umbral_temp = 0;
float umbral_hum  = 0;
volatile bool configurado = false;

SemaphoreHandle_t semConfig;    // binario: se da al recibir la configuracion
SemaphoreHandle_t mutexMqtt;    // protege el cliente MQTT y la configuracion

inline void info_tarea_actual() {
  Serial.println(DEBUG_STRING + "Prioridad de " + String(pcTaskGetName(NULL)) +
                 ": " + String(uxTaskPriorityGet(NULL)));
}

// ---------------------------------------------------------------------
// Callback MQTT: se ejecuta dentro de mqtt_client.loop() en la tarea
// MQTT, que ya tiene el mutex. Aqui NO se coge el mutex.
// ---------------------------------------------------------------------
void procesa_mensaje(char* topic, byte* payload, unsigned int length) {
  String mensaje;
  for (unsigned int i = 0; i < length; i++) mensaje += (char)payload[i];
  Serial.println(DEBUG_STRING + "Recibido [" + String(topic) + "] " + mensaje);

  if (String(topic) != topic_CONFIG) return;

  JsonDocument json;
  DeserializationError error = deserializeJson(json, mensaje);
  if (error) {
    Serial.println(DEBUG_STRING + "Error deserializeJson(): " + String(error.c_str()));
    return;
  }
  if (json["token"].isNull() || json["temp"].isNull() || json["hum"].isNull()) {
    Serial.println(DEBUG_STRING + "Configuracion incompleta: se ignora");
    return;
  }

  token       = json["token"].as<String>();
  umbral_temp = json["temp"].as<float>();
  umbral_hum  = json["hum"].as<float>();
  Serial.println(DEBUG_STRING + "Token: " + token + "  umbral_temp: " + String(umbral_temp, 1) +
                 "  umbral_hum: " + String(umbral_hum, 1));

  if (!configurado) {
    configurado = true;
    xSemaphoreGive(semConfig);              // desbloquea la tarea del sensor
  }
}

// ---------------------------------------------------------------------
void conecta_wifi() {
  Serial.println(DEBUG_STRING + "Conectando a " + String(ssid));
  WiFi.mode(WIFI_STA);
  WiFi.begin(ssid, password);
  while (WiFi.status() != WL_CONNECTED) {
    vTaskDelay(pdMS_TO_TICKS(200));
    Serial.print(".");
  }
  Serial.println();
  Serial.println(DEBUG_STRING + "WiFi conectada. IP: " + WiFi.localIP().toString() +
                 "  MAC: " + WiFi.macAddress());
}

void prepara_topics() {
  HOSTNAME     = String(WiFi.getHostname());         // p. ej. esp32c3-AABBCC
  topic_TOKEN  = "examen/token/"  + HOSTNAME;
  topic_CONFIG = "examen/config/" + HOSTNAME;
  topic_ENVIO  = "examen/envio/"  + HOSTNAME;
  Serial.println(DEBUG_STRING + "Hostname: " + HOSTNAME);
  Serial.println(DEBUG_STRING + "Topics: " + topic_TOKEN + " | " + topic_CONFIG + " | " + topic_ENVIO);
}

// Se llama desde la tarea MQTT con el mutex cogido
void pide_token() {
  JsonDocument json;
  json["nombre"] = NOMBRE;
  String mensaje;
  serializeJson(json, mensaje);
  bool ok = mqtt_client.publish(topic_TOKEN.c_str(), mensaje.c_str());
  Serial.println(DEBUG_STRING + (ok ? "Peticion de token -> " : "ERROR al pedir token -> ") +
                 topic_TOKEN + " " + mensaje);
}

// Se llama desde la tarea MQTT con el mutex cogido
void conecta_mqtt() {
  while (!mqtt_client.connected()) {
    if (WiFi.status() != WL_CONNECTED) conecta_wifi();
    Serial.println(DEBUG_STRING + "Conectando al broker " + String(mqtt_server) + "...");
    if (mqtt_client.connect(HOSTNAME.c_str(), mqtt_user, mqtt_pass)) {
      Serial.println(DEBUG_STRING + "Conectado al broker MQTT");
      mqtt_client.subscribe(topic_CONFIG.c_str());   // suscrito ANTES de pedir el token
      if (!configurado) pide_token();
    } else {
      Serial.println(DEBUG_STRING + "ERROR rc=" + String(mqtt_client.state()) + ", reintento en 5 s");
      vTaskDelay(pdMS_TO_TICKS(5000));
    }
  }
}

// ---------------------------------------------------------------------
// TAREA 1: conexion WiFi/MQTT con reconexion automatica y loop()
// ---------------------------------------------------------------------
void taskMQTTService(void *pvParameters) {
  info_tarea_actual();
  conecta_wifi();
  prepara_topics();

  mqtt_client.setServer(mqtt_server, mqtt_port);
  mqtt_client.setBufferSize(512);
  mqtt_client.setCallback(procesa_mensaje);

  unsigned long ultima_peticion = millis();

  while (true) {
    xSemaphoreTake(mutexMqtt, portMAX_DELAY);
    if (WiFi.status() != WL_CONNECTED || !mqtt_client.connected()) {
      conecta_mqtt();                              // reconexion automatica
      ultima_peticion = millis();
    }
    if (!configurado && millis() - ultima_peticion >= REINTENTO_TOKEN_MS) {
      ultima_peticion = millis();
      pide_token();                                // aun sin respuesta: repetir
    }
    mqtt_client.loop();                            // aqui se ejecuta procesa_mensaje()
    xSemaphoreGive(mutexMqtt);
    vTaskDelay(pdMS_TO_TICKS(10));                 // ceder la CPU
  }
}

// Construye el JSON y lo publica, todo con el mutex cogido (el token no
// puede cambiar a mitad de mensaje ni se usa el cliente a la vez)
void publica_datos(float t, float h, bool alarma) {
  bool ok = false;
  String mensaje;
  if (xSemaphoreTake(mutexMqtt, pdMS_TO_TICKS(2000)) == pdTRUE) {
    JsonDocument json;
    json["token"]          = token;
    json["sensor"]["temp"] = serialized(String(t, 1));   // 19.4
    json["sensor"]["hum"]  = serialized(String(h, 1));   // 65.0
    json["nombre"]         = NOMBRE;
    json["MAC"]            = WiFi.macAddress();
    json["IP"]             = WiFi.localIP().toString();
    json["alarma"]         = alarma;                     // true / false
    serializeJson(json, mensaje);
    ok = mqtt_client.publish(topic_ENVIO.c_str(), mensaje.c_str());
    xSemaphoreGive(mutexMqtt);
  }
  Serial.println(DEBUG_STRING + (ok ? "Publicado " : "ERROR al publicar ") + topic_ENVIO + " -> " + mensaje);
}

// ---------------------------------------------------------------------
// TAREA 2: lectura cada 5 s, alarma inmediata y envio periodico de 30 s
// ---------------------------------------------------------------------
void taskSensor(void *pvParameters) {
  info_tarea_actual();
  Serial.println(DEBUG_STRING + "Esperando token y umbrales...");
  xSemaphoreTake(semConfig, portMAX_DELAY);       // no se publica nada hasta aqui
  Serial.println(DEBUG_STRING + "Configuracion recibida: empiezan las lecturas");

  const TickType_t periodo_lectura = pdMS_TO_TICKS(PERIODO_LECTURA_MS);
  const int lecturas_por_envio = PERIODO_ENVIO_MS / PERIODO_LECTURA_MS;   // 6
  int contador = 0;                               // 0 -> el primer envio periodico es inmediato
  TickType_t ultimo = xTaskGetTickCount();

  while (true) {
    bool toca_periodico = (contador == 0);
    contador = (contador + 1) % lecturas_por_envio;

    TempAndHumidity d = dht.getTempAndHumidity();
    if (dht.getStatus() != DHTesp::ERROR_NONE) {
      Serial.println(DEBUG_STRING + "Error DHT11: " + String(dht.getStatusString()));
    } else {
      bool alarma = (d.temperature > umbral_temp) || (d.humidity > umbral_hum);
      Serial.println(DEBUG_STRING + "T=" + String(d.temperature, 1) + " H=" + String(d.humidity, 1) +
                     (alarma ? "  ALARMA" : "  normal"));
      if (alarma || toca_periodico) {
        publica_datos(d.temperature, d.humidity, alarma);
      }
    }
    vTaskDelayUntil(&ultimo, periodo_lectura);    // periodo exacto de 5 s
  }
}

// ---------------------------------------------------------------------
void setup() {
  Serial.begin(115200);
  delay(500);
  Serial.println();
  dht.setup(DHT_PIN, DHTesp::DHT11);

  semConfig = xSemaphoreCreateBinary();
  mutexMqtt = xSemaphoreCreateMutex();
  info_tarea_actual();

  xTaskCreate(taskMQTTService, "MQTT Service", 6144, NULL, PRIO_MQTT,   NULL);
  xTaskCreate(taskSensor,      "Sensor",       6144, NULL, PRIO_SENSOR, NULL);

  Serial.println(DEBUG_STRING + "Setup terminado");
  vTaskDelete(NULL);                              // elimina loopTask: loop() no se ejecuta
}

void loop() {
  // vacio: todo lo hacen las tareas FreeRTOS
}
