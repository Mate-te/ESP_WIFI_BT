#include <string.h>
#include <stdlib.h>
#include "freertos/FreeRTOS.h"
#include "freertos/task.h"
#include "freertos/semphr.h"
#include "freertos/queue.h"
#include "esp_wifi.h"
#include "esp_event.h"
#include "esp_log.h"
#include "esp_bt.h"
#include "esp_bt_main.h"
#include "esp_bt_device.h"
#include "esp_spp_api.h"
#include "esp_gap_bt_api.h"
#include "nvs_flash.h"
#include "lwip/sockets.h"

// ── Configurações ─────────────────────────────────────────────────────────────
#define AP_SSID       "ESP32_AP"
#define AP_PASS       "12345678"
#define AP_PORT_BIN   5000    // porta para enviar trajetória (Python → ESP → STM)
#define AP_PORT_CSV   5001    // porta para receber CSV (STM → ESP → Python)
#define STM_BT_NAME   "HornetBT"   // nome do dispositivo HC-05/STM
#define MAX_PONTOS    10000
#define SPP_CHUNK     500

static const char *TAG = "main";

// ── Conexão BT única — sempre MASTER, sempre com o STM ────────────────────────
// Não existe mais papel "slave": o app Python nunca fala BT diretamente,
// ele só fala Wi-Fi com o ESP32. O ESP32 é quem mantém a única conexão BT
// com o STM aberta o tempo todo, usada tanto para receber CSV quanto
// para reenviar a trajetória de volta.
static uint32_t g_handle_stm    = 0;
static bool     g_stm_conectado = false;

// ── Buffers de trajetória (recebidos via Wi-Fi, enviados via BT ao STM) ───────
static int16_t          *g_ref_x   = NULL;
static int16_t          *g_ref_y   = NULL;
static int16_t          *g_ref_pwm = NULL;
static uint32_t          g_n       = 0;
static SemaphoreHandle_t g_dados_mutex;
static SemaphoreHandle_t g_spp_write_sem;

// ── Fila de linhas CSV recebidas do STM (BT → tcp_csv_task) ───────────────────
#define CSV_LINE_MAX   512
#define CSV_QUEUE_LEN  64
typedef struct { char line[CSV_LINE_MAX]; } csv_line_t;
static QueueHandle_t g_csv_queue = NULL;

// ── Buffer de montagem de linhas CSV (recebidas do STM) ───────────────────────
static char g_line_buf[CSV_LINE_MAX];
static int  g_line_pos = 0;

// ============================================================================
// CSV — monta linhas e enfileira para envio ao Python
// ============================================================================

static void csv_enqueue_line(const char *line)
{
    ESP_LOGI(TAG, "[CSV] %s", line);
    csv_line_t msg;
    strncpy(msg.line, line, CSV_LINE_MAX - 1);
    msg.line[CSV_LINE_MAX - 1] = '\0';
    xQueueSend(g_csv_queue, &msg, 0);  // não bloqueia se a fila estiver cheia
}

static void csv_handle_incoming(const uint8_t *data, uint16_t len)
{
    for (int i = 0; i < len; i++) {
        char c = (char)data[i];
        if (c == '\r') continue;
        if (c == '\n') {
            g_line_buf[g_line_pos] = '\0';
            if (g_line_pos > 0)
                csv_enqueue_line(g_line_buf);
            g_line_pos = 0;
            continue;
        }
        if (g_line_pos < CSV_LINE_MAX - 1)
            g_line_buf[g_line_pos++] = c;
    }
}

// ============================================================================
// BLUETOOTH SPP — uma única conexão MASTER com o STM
// ============================================================================

static void spp_callback(esp_spp_cb_event_t event, esp_spp_cb_param_t *param)
{
    switch (event) {

    // ── Inicialização: inicia a busca pelo STM ────────────────────────────
    case ESP_SPP_INIT_EVT:
        if (param->init.status == ESP_SPP_SUCCESS) {
            ESP_LOGI(TAG, "[BT] SPP pronto. Buscando %s...", STM_BT_NAME);
            esp_bt_gap_start_discovery(ESP_BT_INQ_MODE_GENERAL_INQUIRY, 10, 0);
        }
        break;

    // ── ESP32 conectou no STM (papel MASTER) ──────────────────────────────
    case ESP_SPP_OPEN_EVT:
        g_handle_stm    = param->open.handle;
        g_stm_conectado = true;
        g_line_pos      = 0;
        ESP_LOGI(TAG, "[BT] Conectado ao STM! Conexão permanecerá aberta.");
        break;

    // ── STM desconectou — tenta reconectar automaticamente ────────────────
    case ESP_SPP_CLOSE_EVT:
        g_stm_conectado = false;
        g_line_pos      = 0;
        ESP_LOGW(TAG, "[BT] STM desconectou. Rebuscando...");
        esp_bt_gap_start_discovery(ESP_BT_INQ_MODE_GENERAL_INQUIRY, 10, 0);
        break;

    // ── Dados recebidos do STM (CSV) ───────────────────────────────────────
    case ESP_SPP_DATA_IND_EVT:
        if (param->data_ind.handle == g_handle_stm)
            csv_handle_incoming(param->data_ind.data, param->data_ind.len);
        break;

    // ── Confirmação de escrita (ESP → STM) ─────────────────────────────────
    case ESP_SPP_WRITE_EVT:
        xSemaphoreGiveFromISR(g_spp_write_sem, NULL);
        break;

    default:
        break;
    }
}

// ── GAP callback — encontra o STM pelo nome e conecta ─────────────────────────
static void gap_callback(esp_bt_gap_cb_event_t event, esp_bt_gap_cb_param_t *param)
{
    if (event == ESP_BT_GAP_DISC_RES_EVT) {
        // Já conectado? Ignora novos resultados de busca.
        if (g_stm_conectado) return;

        for (int i = 0; i < param->disc_res.num_prop; i++) {
            esp_bt_gap_dev_prop_t *p = &param->disc_res.prop[i];
            if (p->type != ESP_BT_GAP_DEV_PROP_EIR) continue;

            uint8_t *name = NULL;
            uint8_t  nlen = 0;
            name = esp_bt_gap_resolve_eir_data(p->val,
                       ESP_BT_EIR_TYPE_CMPL_LOCAL_NAME, &nlen);
            if (!name)
                name = esp_bt_gap_resolve_eir_data(p->val,
                           ESP_BT_EIR_TYPE_SHORT_LOCAL_NAME, &nlen);
            if (!name) continue;

            if (strncmp((char *)name, STM_BT_NAME, nlen) == 0) {
                ESP_LOGI(TAG, "[GAP] %s encontrado! Conectando...", STM_BT_NAME);
                esp_spp_connect(ESP_SPP_SEC_AUTHENTICATE,
                                ESP_SPP_ROLE_MASTER, 1,
                                param->disc_res.bda);
                esp_bt_gap_cancel_discovery();
                return;
            }
        }
    } else if (event == ESP_BT_GAP_DISC_STATE_CHANGED_EVT) {
        // Busca terminou sem achar o STM (e ele ainda não está conectado)?
        // Rebusca automaticamente depois de um intervalo.
        if (param->disc_st_chg.state == ESP_BT_GAP_DISCOVERY_STOPPED && !g_stm_conectado) {
            ESP_LOGW(TAG, "[GAP] %s não encontrado. Tentando novamente em 5s...", STM_BT_NAME);
            vTaskDelay(pdMS_TO_TICKS(5000));
            if (!g_stm_conectado)
                esp_bt_gap_start_discovery(ESP_BT_INQ_MODE_GENERAL_INQUIRY, 10, 0);
        }
    } else if (event == ESP_BT_GAP_AUTH_CMPL_EVT) {
        if (param->auth_cmpl.stat == ESP_BT_STATUS_SUCCESS)
            ESP_LOGI(TAG, "[GAP] Autenticado: %s", param->auth_cmpl.device_name);
        else
            ESP_LOGE(TAG, "[GAP] Falha auth: %d", param->auth_cmpl.stat);
    } else if (event == ESP_BT_GAP_PIN_REQ_EVT) {
        ESP_LOGI(TAG, "[GAP] PIN solicitado — enviando 1323");
        esp_bt_pin_code_t pin = {'1', '3', '2', '3'};
        esp_bt_gap_pin_reply(param->pin_req.bda, true, 4, pin);
    }
}

// ============================================================================
// ENVIO BINÁRIO ao STM via BT (trajetória → STM)
// ============================================================================

static bool spp_enviar_buffer(const uint8_t *buf, uint32_t total)
{
    uint32_t enviado = 0;
    while (enviado < total) {
        uint32_t chunk = total - enviado;
        if (chunk > SPP_CHUNK) chunk = SPP_CHUNK;

        esp_err_t ret = esp_spp_write(g_handle_stm, chunk,
                                      (uint8_t *)(buf + enviado));
        if (ret != ESP_OK) {
            ESP_LOGE(TAG, "spp_write falhou offset %lu: %s",
                     (unsigned long)enviado, esp_err_to_name(ret));
            return false;
        }
        if (xSemaphoreTake(g_spp_write_sem, pdMS_TO_TICKS(3000)) != pdTRUE) {
            ESP_LOGE(TAG, "Timeout WRITE_EVT offset %lu/%lu",
                     (unsigned long)enviado, (unsigned long)total);
            return false;
        }
        enviado += chunk;
    }
    return true;
}

static void bt_enviar_dados(void)
{
     if (!g_stm_conectado) {
        ESP_LOGW(TAG, "[BT] STM não conectado — não é possível enviar.");
        return;
    }
    xSemaphoreTake(g_dados_mutex, portMAX_DELAY);
    if (g_n == 0 || !g_ref_x) {
        ESP_LOGW(TAG, "Nenhum dado disponível.");
        xSemaphoreGive(g_dados_mutex);
        return;
    }
    ESP_LOGI(TAG, "Enviando %lu pontos ao STM...", (unsigned long)g_n);

    /* Log detalhado do que será enviado ao STM */
    ESP_LOGI(TAG, "[BT_SEND] total_points=%lu", (unsigned long)g_n);
    for (uint32_t i = 0; i < g_n; i++) {
        ESP_LOGI(TAG, "[BT_SEND] [%lu] x=%d y=%d pwm=%d",
                 (unsigned long)i, (int)g_ref_x[i], (int)g_ref_y[i], (int)g_ref_pwm[i]);
    }

    uint16_t n16 = (uint16_t)g_n;   // STM espera 16 bits

    bool ok = true;
    ok = ok && spp_enviar_buffer((uint8_t *)&n16,      sizeof(uint16_t));  
    ok = ok && spp_enviar_buffer((uint8_t *)g_ref_x,   g_n * sizeof(int16_t));
    ok = ok && spp_enviar_buffer((uint8_t *)g_ref_y,   g_n * sizeof(int16_t));
    ok = ok && spp_enviar_buffer((uint8_t *)g_ref_pwm, g_n * sizeof(int16_t));

    if (ok)
        ESP_LOGI(TAG, "Envio ao STM concluído.");
    else
        ESP_LOGE(TAG, "Envio ao STM falhou.");
    xSemaphoreGive(g_dados_mutex);
}

// ============================================================================
// BLUETOOTH — inicialização
// ============================================================================

void bt_init(void)
{
    esp_err_t ret;

    esp_bt_controller_config_t bt_cfg = BT_CONTROLLER_INIT_CONFIG_DEFAULT();
    ret = esp_bt_controller_init(&bt_cfg);
    if (ret) { ESP_LOGE(TAG, "controller_init: %s", esp_err_to_name(ret)); return; }

    ret = esp_bt_controller_enable(ESP_BT_MODE_BTDM);
    if (ret) { ESP_LOGE(TAG, "controller_enable: %s", esp_err_to_name(ret)); return; }

    esp_bluedroid_config_t bluedroid_cfg = BT_BLUEDROID_INIT_CONFIG_DEFAULT();
    ret = esp_bluedroid_init_with_cfg(&bluedroid_cfg);
    if (ret) { ESP_LOGE(TAG, "bluedroid_init: %s", esp_err_to_name(ret)); return; }

    ret = esp_bluedroid_enable();
    if (ret) { ESP_LOGE(TAG, "bluedroid_enable: %s", esp_err_to_name(ret)); return; }

    ESP_ERROR_CHECK(esp_bt_gap_register_callback(gap_callback));
    ESP_ERROR_CHECK(esp_spp_register_callback(spp_callback));

    esp_spp_cfg_t spp_cfg = {
        .mode              = ESP_SPP_MODE_CB,
        .enable_l2cap_ertm = true,
        .tx_buffer_size    = 0,
    };
    ret = esp_spp_enhanced_init(&spp_cfg);
    if (ret) { ESP_LOGE(TAG, "spp_enhanced_init: %s", esp_err_to_name(ret)); return; }

    // Não precisa ser descobrível/conectável — o ESP32 não recebe
    // conexões BT externas nesta versão, só conecta ativamente no STM.
    ESP_LOGI(TAG, "[BT] init concluído!");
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
            .max_connection = 4,
            .authmode       = WIFI_AUTH_WPA2_PSK,
        },
    };
    esp_wifi_set_mode(WIFI_MODE_AP);
    esp_wifi_set_config(WIFI_IF_AP, &ap_config);
    esp_wifi_start();
    ESP_LOGI(TAG, "[WiFi] AP pronto. SSID:%s  IP:192.168.4.1", AP_SSID);
    ESP_LOGI(TAG, "[WiFi] Porta envio (trajetória):%d  Porta recebimento (CSV):%d",
             AP_PORT_BIN, AP_PORT_CSV);
}

// ============================================================================
// TCP SERVER — porta 5000 — Python envia trajetória → ESP repassa ao STM por BT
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

void tcp_bin_task(void *pvParam)
{
    struct sockaddr_in srv = {
        .sin_family      = AF_INET,
        .sin_port        = htons(AP_PORT_BIN),
        .sin_addr.s_addr = htonl(INADDR_ANY),
    };
    int listen_sock = socket(AF_INET, SOCK_STREAM, 0);
    int opt = 1;
    setsockopt(listen_sock, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));
    bind(listen_sock, (struct sockaddr *)&srv, sizeof(srv));
    listen(listen_sock, 1);

    while (1) {
        ESP_LOGI(TAG, "[BIN] Aguardando trajetória do Python...");
        int client = accept(listen_sock, NULL, NULL);
        if (client < 0) continue;

        struct timeval timeout = { .tv_sec = 15, .tv_usec = 0 };
        setsockopt(client, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout));

        uint32_t n = 0;
        if (recv_all(client, (uint8_t *)&n, 4) < 0 || n == 0 || n > MAX_PONTOS) {
            ESP_LOGE(TAG, "[BIN] N inválido: %lu", (unsigned long)n);
            close(client); continue;
        }
        ESP_LOGI(TAG, "[BIN] Recebendo %lu pontos do Python...", (unsigned long)n);

        int16_t *rx   = malloc(n * sizeof(int16_t));
        int16_t *ry   = malloc(n * sizeof(int16_t));
        int16_t *rpwm = malloc(n * sizeof(int16_t));

        if (!rx || !ry || !rpwm) {
            ESP_LOGE(TAG, "[BIN] Sem memória.");
            free(rx); free(ry); free(rpwm);
            close(client); continue;
        }

        int ok = 1;
        ok &= recv_all(client, (uint8_t *)rx,   n * 2) > 0;
        ok &= recv_all(client, (uint8_t *)ry,   n * 2) > 0;
        ok &= recv_all(client, (uint8_t *)rpwm, n * 2) > 0;

        if (ok) {
            ESP_LOGI(TAG, "[BIN] OK! x[0]=%d y[0]=%d pwm[0]=%d",
                     rx[0], ry[0], rpwm[0]);
            send(client, &n, 4, 0);  // confirma recebimento ao Python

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

            // Repassa ao STM pela conexão BT já aberta
            bt_enviar_dados();
        } else {
            ESP_LOGE(TAG, "[BIN] Erro recebendo arrays.");
            free(rx); free(ry); free(rpwm);
        }
        close(client);
    }
}

// ============================================================================
// TCP SERVER — porta 5001 — encaminha CSV do STM ao Python
// Cada linha CSV recebida do STM via BT é repassada ao Python via TCP.
// Protocolo: texto puro, uma linha por vez terminada em '\n'.
// ============================================================================

void tcp_csv_task(void *pvParam)
{
    struct sockaddr_in srv = {
        .sin_family      = AF_INET,
        .sin_port        = htons(AP_PORT_CSV),
        .sin_addr.s_addr = htonl(INADDR_ANY),
    };
    int listen_sock = socket(AF_INET, SOCK_STREAM, 0);
    int opt = 1;
    setsockopt(listen_sock, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));
    bind(listen_sock, (struct sockaddr *)&srv, sizeof(srv));
    listen(listen_sock, 1);

    while (1) {
        ESP_LOGI(TAG, "[CSV] Aguardando Python na porta %d...", AP_PORT_CSV);
        int client = accept(listen_sock, NULL, NULL);
        if (client < 0) continue;
        ESP_LOGI(TAG, "[CSV] Python conectado. Encaminhando linhas do STM...");

        csv_line_t msg;
        bool erro = false;

        while (!erro) {
            if (xQueueReceive(g_csv_queue, &msg, pdMS_TO_TICKS(30000)) != pdTRUE) {
                ESP_LOGW(TAG, "[CSV] Timeout aguardando linha do STM.");
                break;
            }

            int len = strlen(msg.line);
            msg.line[len]     = '\n';
            msg.line[len + 1] = '\0';
            if (send(client, msg.line, len + 1, 0) < 0) {
                ESP_LOGE(TAG, "[CSV] Erro enviando linha ao Python.");
                erro = true;
            }

            if (strncmp(msg.line, "BT_END:", 7) == 0) {
                ESP_LOGI(TAG, "[CSV] Transmissão encerrada.");
                break;
            }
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
    g_spp_write_sem = xSemaphoreCreateBinary();
    g_csv_queue     = xQueueCreate(CSV_QUEUE_LEN, sizeof(csv_line_t));

    bt_init();        
    wifi_init_ap();

    xTaskCreate(tcp_bin_task, "tcp_bin", 16384, NULL, 5, NULL);

    xTaskCreate(tcp_csv_task, "tcp_csv", 4096,  NULL, 4, NULL);
}