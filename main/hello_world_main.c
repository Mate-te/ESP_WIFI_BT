#include <string.h>
#include <stdlib.h>
#include "freertos/FreeRTOS.h"
#include "freertos/task.h"
#include "freertos/semphr.h"
#include "esp_wifi.h"
#include "esp_event.h"
#include "esp_log.h"
#include "esp_bt.h"
#include "esp_bt_main.h"
#include "esp_spp_api.h"
#include "nvs_flash.h"
#include "esp_gap_bt_api.h"
#include "lwip/sockets.h"
 
#define AP_SSID     "ESP32_AP"
#define AP_PASS     "12345678"
#define AP_PORT     5000
#define BT_DEV_NAME "ESP32_SPP"
#define MAX_PONTOS  10000
#define SPP_CHUNK   500   // máximo seguro por chamada de esp_spp_write
 
static const char *TAG = "main";
 
static int16_t          *g_ref_x   = NULL;
static int16_t          *g_ref_y   = NULL;
static int16_t          *g_ref_pwm = NULL;
static uint32_t          g_n       = 0;
static SemaphoreHandle_t g_dados_mutex;
static SemaphoreHandle_t g_spp_write_sem;  // confirma cada chunk enviado
 
static uint32_t g_spp_handle   = 0;
static bool     g_spp_conectado = false;
 
// ============================================================================
// BLUETOOTH SPP
// ============================================================================
 
static void spp_callback(esp_spp_cb_event_t event, esp_spp_cb_param_t *param)
{
    switch (event) {
 
    case ESP_SPP_INIT_EVT:
        if (param->init.status == ESP_SPP_SUCCESS) {
            esp_spp_start_srv(ESP_SPP_SEC_NONE, ESP_SPP_ROLE_SLAVE, 0, BT_DEV_NAME);
            ESP_LOGI(TAG, "BT SPP pronto. Dispositivo: %s", BT_DEV_NAME);
        }
        break;
 
    case ESP_SPP_SRV_OPEN_EVT:
        g_spp_handle    = param->srv_open.handle;
        g_spp_conectado = true;
        ESP_LOGI(TAG, "BT conectado!");
        break;
 
    case ESP_SPP_CLOSE_EVT:
        g_spp_conectado = false;
        ESP_LOGI(TAG, "BT desconectado.");
        break;
 
    case ESP_SPP_WRITE_EVT:
        // Sinaliza que o chunk anterior foi confirmado pelo stack BT
        xSemaphoreGiveFromISR(g_spp_write_sem, NULL);
        break;
 
    case ESP_SPP_DATA_IND_EVT:
        break;
 
    default:
        break;
    }
}
 
// Envia buffer em chunks de SPP_CHUNK bytes,
// aguardando confirmação de cada chunk antes de enviar o próximo.
static bool spp_enviar_buffer(const uint8_t *buf, uint32_t total)
{
    uint32_t enviado = 0;
    while (enviado < total) {
        uint32_t chunk = total - enviado;
        if (chunk > SPP_CHUNK) chunk = SPP_CHUNK;
 
        esp_err_t ret = esp_spp_write(g_spp_handle, chunk,
                                      (uint8_t *)(buf + enviado));
        if (ret != ESP_OK) {
            ESP_LOGE(TAG, "spp_write falhou em offset %lu: %s",
                     (unsigned long)enviado, esp_err_to_name(ret));
            return false;
        }
 
        // Aguarda WRITE_EVT (timeout 3s por chunk)
        if (xSemaphoreTake(g_spp_write_sem, pdMS_TO_TICKS(3000)) != pdTRUE) {
            ESP_LOGE(TAG, "Timeout WRITE_EVT em offset %lu/%lu",
                     (unsigned long)enviado, (unsigned long)total);
            return false;
        }
 
        enviado += chunk;
    }
    return true;
}
 
static void bt_enviar_dados(void)
{
    if (!g_spp_conectado) {
        ESP_LOGW(TAG, "BT não conectado.");
        return;
    }
 
    xSemaphoreTake(g_dados_mutex, portMAX_DELAY);
 
    if (g_n == 0 || !g_ref_x) {
        ESP_LOGW(TAG, "Nenhum dado disponível.");
        xSemaphoreGive(g_dados_mutex);
        return;
    }
 
    ESP_LOGI(TAG, "Enviando %lu pontos via BT (%lu bytes total)...",
             (unsigned long)g_n,
             (unsigned long)(4 + g_n * 6));
 
    // Protocolo: [uint32 N][int16 x*N][int16 y*N][int16 pwm*N]
    bool ok = true;
    ok = ok && spp_enviar_buffer((uint8_t *)&g_n,      sizeof(uint32_t));
    ok = ok && spp_enviar_buffer((uint8_t *)g_ref_x,   g_n * sizeof(int16_t));
    ok = ok && spp_enviar_buffer((uint8_t *)g_ref_y,   g_n * sizeof(int16_t));
    ok = ok && spp_enviar_buffer((uint8_t *)g_ref_pwm, g_n * sizeof(int16_t));
 
    if (ok)
        ESP_LOGI(TAG, "Envio BT concluído.");
    else
        ESP_LOGE(TAG, "Envio BT falhou.");
 
    xSemaphoreGive(g_dados_mutex);
}
 
void bt_init(void)
{
    esp_err_t ret;
 
    esp_bt_controller_config_t bt_cfg = BT_CONTROLLER_INIT_CONFIG_DEFAULT();
    ret = esp_bt_controller_init(&bt_cfg);
    if (ret) { ESP_LOGE(TAG, "controller_init: %s", esp_err_to_name(ret)); return; }
 
    ret = esp_bt_controller_enable(ESP_BT_MODE_BTDM);
    if (ret) { ESP_LOGE(TAG, "controller_enable: %s", esp_err_to_name(ret)); return; }
 
    ret = esp_bluedroid_init();
    if (ret) { ESP_LOGE(TAG, "bluedroid_init: %s", esp_err_to_name(ret)); return; }
 
    ret = esp_bluedroid_enable();
    if (ret) { ESP_LOGE(TAG, "bluedroid_enable: %s", esp_err_to_name(ret)); return; }
 
    esp_spp_cfg_t spp_cfg = {
        .mode              = ESP_SPP_MODE_CB,
        .enable_l2cap_ertm = false,
        .tx_buffer_size    = 0,
    };
    ret = esp_spp_register_callback(spp_callback);
    if (ret) { ESP_LOGE(TAG, "spp_register_callback: %s", esp_err_to_name(ret)); return; }
 
    ret = esp_spp_enhanced_init(&spp_cfg);
    if (ret) { ESP_LOGE(TAG, "spp_enhanced_init: %s", esp_err_to_name(ret)); return; }
 
    esp_bt_gap_set_scan_mode(ESP_BT_CONNECTABLE, ESP_BT_GENERAL_DISCOVERABLE);
    ESP_LOGI(TAG, "BT init concluído!");
}
 
// ============================================================================
// WI-FI AP
// ============================================================================
 
void wifi_init_ap(void)
{
    esp_netif_init();
    esp_event_loop_create_default();
    esp_netif_create_default_wifi_ap();
 
    wifi_init_config_t cfg = WIFI_INIT_CONFIG_DEFAULT();
    esp_wifi_init(&cfg);
 
    wifi_config_t ap_config = {
        .ap = {
            .ssid           = AP_SSID,
            .password       = AP_PASS,
            .ssid_len       = strlen(AP_SSID),
            .max_connection = 2,
            .authmode       = WIFI_AUTH_WPA2_PSK,
        },
    };
    esp_wifi_set_mode(WIFI_MODE_AP);
    esp_wifi_set_config(WIFI_IF_AP, &ap_config);
    esp_wifi_start();
    ESP_LOGI(TAG, "AP pronto. SSID:%s  IP:192.168.4.1  Porta:%d", AP_SSID, AP_PORT);
}
 
// ============================================================================
// TCP SERVER
// ============================================================================
 
static int recv_all(int sock, uint8_t *buf, int n)
{
    int total = 0;
    while (total < n) {
        int r = recv(sock, buf + total, n - total, 0);
        if (r <= 0) return -1;
        total += r;
    }
    return total;
}
 
void tcp_server_task(void *pvParam)
{
    struct sockaddr_in srv = {
        .sin_family      = AF_INET,
        .sin_port        = htons(AP_PORT),
        .sin_addr.s_addr = htonl(INADDR_ANY),
    };
 
    int listen_sock = socket(AF_INET, SOCK_STREAM, 0);
    int opt = 1;
    setsockopt(listen_sock, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));
    bind(listen_sock, (struct sockaddr *)&srv, sizeof(srv));
    listen(listen_sock, 1);
 
    while (1) {
        ESP_LOGI(TAG, "[WiFi] Aguardando Python...");
        int client = accept(listen_sock, NULL, NULL);
        if (client < 0) continue;
 
        struct timeval timeout = { .tv_sec = 15, .tv_usec = 0 };
        setsockopt(client, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout));
 
        uint32_t n = 0;
        if (recv_all(client, (uint8_t *)&n, 4) < 0 || n == 0 || n > MAX_PONTOS) {
            ESP_LOGE(TAG, "[WiFi] N inválido: %lu", (unsigned long)n);
            close(client); continue;
        }
        ESP_LOGI(TAG, "[WiFi] Recebendo %lu pontos...", (unsigned long)n);
 
        int16_t *rx   = malloc(n * sizeof(int16_t));
        int16_t *ry   = malloc(n * sizeof(int16_t));
        int16_t *rpwm = malloc(n * sizeof(int16_t));
 
        if (!rx || !ry || !rpwm) {
            ESP_LOGE(TAG, "[WiFi] Sem memória.");
            free(rx); free(ry); free(rpwm);
            close(client); continue;
        }
 
        int ok = 1;
        ok &= recv_all(client, (uint8_t *)rx,   n * 2) > 0;
        ok &= recv_all(client, (uint8_t *)ry,   n * 2) > 0;
        ok &= recv_all(client, (uint8_t *)rpwm, n * 2) > 0;
 
        if (ok) {
            ESP_LOGI(TAG, "[WiFi] OK! x[0]=%d y[0]=%d pwm[0]=%d",
                     rx[0], ry[0], rpwm[0]);
            send(client, &n, 4, 0);
 
            xSemaphoreTake(g_dados_mutex, portMAX_DELAY);
            free(g_ref_x); free(g_ref_y); free(g_ref_pwm);
            g_ref_x = rx; g_ref_y = ry; g_ref_pwm = rpwm; g_n = n;
            xSemaphoreGive(g_dados_mutex);
 
            uint32_t preview = (n < 3) ? n : 3;
            for (uint32_t i = 0; i < preview; i++)
                ESP_LOGI(TAG, "  [%lu] x=%d y=%d pwm=%d",
                         (unsigned long)i, rx[i], ry[i], rpwm[i]);
            if (n > 6)
                ESP_LOGI(TAG, "  ... (%lu omitidos) ...", (unsigned long)(n - 6));
            for (uint32_t i = (n > 3 ? n - 3 : preview); i < n; i++)
                ESP_LOGI(TAG, "  [%lu] x=%d y=%d pwm=%d",
                         (unsigned long)i, rx[i], ry[i], rpwm[i]);
 
            bt_enviar_dados();
        } else {
            ESP_LOGE(TAG, "[WiFi] Erro recebendo arrays.");
            free(rx); free(ry); free(rpwm);
        }
 
        close(client);
    }
}
 
// ============================================================================
// ENTRY POINT
// ============================================================================
 
void app_main(void)
{
    nvs_flash_init();
    g_dados_mutex   = xSemaphoreCreateMutex();
    g_spp_write_sem = xSemaphoreCreateBinary();  // semáforo de fluxo BT
    bt_init();
    wifi_init_ap();
    xTaskCreate(tcp_server_task, "tcp_server", 16384, NULL, 5, NULL);
}