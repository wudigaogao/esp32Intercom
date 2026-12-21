/*
  esp32Intercom —— ESP32 局域网半双工对讲机
  当前版本：v1.50   （2026-12-21）改善通话偶发断断续续：
        接收队列（rxStream）真正当抖动缓冲用——一段语音先攒 3 帧（60ms）再出声，
        欠载先重复上一帧掩盖、下批数据到了重新预充再连续播，积压超 10 帧丢最旧帧封顶延迟；
        接收缓冲容量 8 帧→12 帧。另给串口加 1KB 发送缓冲，避免每 5/10 秒的串口日志
        把 netTask 卡住十几毫秒造成周期性掉字。
        v1.49 修复静态 ARP 地址字节序写反（ipToU32 手工大端 vs lwIP 要的 (uint32_t)IPAddress），
        之前静态 ARP 全写在反转后的假 IP 上，重启后只能靠广播 ARP 碰运气；不再定时撤回静态 ARP。
        v1.48 本机 ID 不再随机重生（NVS 没有时按 MAC 派生）；回声按来源 IP 判断。
        （改版本号时此处与下方 FW_VERSION 一起改；这里只保留最近 3 条记录）

  硬件：
    KEY1 = IO13，KEY2 = IO14（INPUT_PULLUP，按下为低）
    LED  = IO2（低电平点亮）
    MAX98357 功放：BCLK=27，LRC=32，DIN=33
    ICS-43434 麦克风：SCK=4，WS=22，SD=34
    SD 卡（本工程不使用）：MOSI=23，MISO=19，SCK=18，CS=5

  说明：
    1. 录音、播放使用两个独立 I2S 控制器（NUM_0 收 / NUM_1 发），互不阻塞，
       以后加 AEC 做全双工不需要推翻现有音频通路。
    2. 音频格式 16kHz / 16bit / 单声道，每包 20ms（320 采样，640 字节）。
       一对多：向已知对端逐个单播（该路由器会周期拦截广播，广播不能用于语音）；
       包内带频道号和发送方 ID，接收端按频道过滤、按来源 IP + ID 丢弃自己的回声、按序号去重。
       半双工由“信道忙”仲裁：300ms 内收到别人的音频就不发声，别人一开口本机自动让线。
    3. 配网页面沿用 esp32Relay16Gao 的配网控制台：WiFi 扫描、已存密码星号占位、
       空密码保留原值、保存并重启。本板未引出 IO0，改为长按 KEY1 五秒进配网。
    4. 按键：短按 KEY1 发送 6 秒（到点自动停，不用一直按）；长按 KEY1 五秒进配网；
       长按 KEY1 十秒恢复出厂设置并重启（WiFi、频道、本机编号、对端表全部清除）；
       按住 KEY2 说话，松开立即停止；同时按住 KEY1+KEY2 启动蓝牙配对。
    5. 蓝牙配对：两块板分别按 KEY1+KEY2，60 秒内通过 BLE 交换 ID/IP/MAC，
       然后写死静态 ARP，之后直接单播，不再依赖广播发现。配对结果存 Flash，
       配一次即可；配对期间 LED 以 100ms 间隔快闪，60 秒到点自动停止广播
       （蓝牙保持初始化，下次再按双键立刻可用，不用重新初始化）。
       按键不便操作时，也可在网页「对端配置（备用）」里手动填写对端 IP + MAC。

  编译：
    Arduino IDE -> 开发板 "ESP32 Dev Module"。
    Partition Scheme 选择 "Huge APP (3MB No OTA/1MB SPIFFS)"，避免 BLE 库导致固件超出默认分区。
    推荐 ESP32 Arduino 核心 3.x（本机为 3.3.12，使用 driver/i2s_std 新驱动）；
    代码内已保留 2.0.x 的旧版 driver/i2s 兼容分支。
*/

#include <Arduino.h>
#include <WiFi.h>
#include <WiFiUdp.h>
#include <WebServer.h>
#include <DNSServer.h>
#include <Preferences.h>
#include <freertos/FreeRTOS.h>
#include <freertos/task.h>
#include <freertos/stream_buffer.h>
#include "esp_arduino_version.h"
#include "esp_mac.h"          // esp_read_mac：不初始化 WiFi 也能读 eFuse 里的 MAC，用来派生稳定 ID
#include "ping/ping_sock.h"
#include "lwip/etharp.h"      // etharp_find_addr：直接查本机 ARP 表，判断对端 MAC 是否已解析
#include "lwip/netif.h"
#include "lwip/tcpip.h"       // LOCK_TCPIP_CORE / UNLOCK_TCPIP_CORE：调 lwIP 核心函数必须先拿锁
#include <BLEDevice.h>        // 蓝牙配对：双键同按后 BLE 广播 + 扫描，互换 IP/MAC
#include <BLEAdvertisedDevice.h>
#include <BLEAdvertising.h>
#include <BLEScan.h>

#define FW_VERSION "v1.50"

#if ESP_ARDUINO_VERSION_MAJOR >= 3
#include "driver/i2s_std.h"
#else
#include "driver/i2s.h"
#endif

/* ========================= 对端表结构（必须放在函数之前） ========================= */
// Arduino 会自动生成函数原型并插在文件靠前的位置，结构体若定义在后面会报“未声明”。
#define MAX_PEERS     8
#define PEER_HOLD_MS  30000    // 30 秒内收到过对端包，才继续向它单播（同时保留在表里）

struct PeerEntry {
  IPAddress ip;
  uint16_t  id;
  uint32_t  lastSeenMs;
  bool      used;
  bool      manual;      // 网页手动添加的对端：永不过期，重启后仍保留
  bool      paired;      // 蓝牙配对记下的对端：永不过期，重启后仍保留
  uint8_t   mac[6];      // 对端 WiFi MAC，用来写死静态 ARP；全 0 = 未知
};

/* ========================= 引脚 ========================= */
#define PIN_KEY1      13
#define PIN_KEY2      14
#define PIN_LED        2
// 本板指示灯为低电平点亮（低电平=亮，高电平=灭）
#define LED_ON         LOW
#define LED_OFF        HIGH

// KEY1：短按发送时长、长按进配网/清除数据的判定时长（本板未引出 IO0）
#define KEY1_TALK_MS         6000
#define KEY1_CONFIG_HOLD_MS  5000
#define KEY1_CLEAR_HOLD_MS  10000

#define PIN_MIC_SCK    4
#define PIN_MIC_WS    22
#define PIN_MIC_SD    34

#define PIN_SPK_BCLK  27
#define PIN_SPK_LRC   32
#define PIN_SPK_DIN   33

/* ========================= 音频参数 ========================= */
#define AUDIO_RATE          16000
#define AUDIO_FRAME_MS      20
#define AUDIO_FRAME_SAMPLES (AUDIO_RATE / 1000 * AUDIO_FRAME_MS)   // 320
#define AUDIO_FRAME_BYTES   (AUDIO_FRAME_SAMPLES * 2)              // 640
#define MIC_READ_BYTES      (AUDIO_FRAME_SAMPLES * 2 * 4)          // 2560，双声道 32bit
#define AUDIO_PORT          5005
#define AUDIO_MAGIC         0x4349   // 'I' 'C'
#define AUDIO_VERSION       2        // v2.2 起：包内带频道号 + 发送方 ID（一对多）
#define AUDIO_QUEUE_FRAMES  8        // 麦克风→网络发送队列：8 帧 = 160ms
#define AUDIO_PLAY_GAIN     1        // 播放增益倍数：音量已在麦克风端 >>11 放大，这里保持 1
// v1.50 接收端抖动缓冲（原来的 8 帧队列其实一直没当缓冲用：一收到就立刻播，缓冲常年是空的）：
#define AUDIO_RX_FRAMES     12       // 网络→喇叭缓冲容量：12 帧 = 240ms（不超过 SPK_MAX_FRAMES+余量）
#define SPK_PREFILL_FRAMES  3        // 每段语音开始播放前先攒 3 帧（60ms）再出声，吸收 WiFi 重传抖动
#define SPK_PREFILL_MAX_MS  45       // 攒不够时最多等 45ms 也开始播（防止只来单帧时一直不出声）
#define SPK_MAX_FRAMES      10       // 缓冲最多留 10 帧（200ms），再多就丢最旧帧，延迟不会越积越大
#define SPK_REPEAT_MS       100      // 短暂丢包时重复上一帧的上限（原 80ms）

// peerSnapshot 前向声明：arpRefresh 定义在它之前，需要提前声明
static uint8_t peerSnapshot(PeerEntry *out, bool onlyFresh);
void savePeers();   // pairTick() 在它定义之前就要用

// 轻量 Ping 网关（只发不收），触发 ARP 请求刷新路由器 ARP 表
// WiFi 刚连上后主动 ping 网关 + 对端表里的每个 IP，强制 lwIP 立即发 ARP 请求、填 ARP 表。
// 否则 lwIP 只会被动等心跳触发 ARP 解析，而 ARP 重传节奏是 3→6→12→每分钟一次——
// 多台设备同时断电重启时，双方 ARP 表全空，心跳会丢几十秒到几分钟才碰巧"撞"上。
void arpRefresh() {
  // 堆太低时 ping 任务创建会失败并触发 abort，直接跳过预热；心跳会兜底慢慢解析 ARP。
  if (ESP.getFreeHeap() < 36000) return;
  uint32_t gw = (uint32_t)WiFi.gatewayIP();
  if (gw && gw != 0xFFFFFFFF) {
    esp_ping_config_t cfg = ESP_PING_DEFAULT_CONFIG();
    cfg.count = 1; cfg.interval_ms = 10; cfg.timeout_ms = 200;
    cfg.target_addr.type = IPADDR_TYPE_V4;
    cfg.target_addr.u_addr.ip4.addr = gw;
    esp_ping_callbacks_t cb = {};
    esp_ping_handle_t h = nullptr;
    if (esp_ping_new_session(&cfg, &cb, &h) == ESP_OK) {
      esp_ping_start(h); delay(250); esp_ping_stop(h); esp_ping_delete_session(h);
    }
  }
  // 对端表里的每个 IP 都 ping 一次，触发 lwIP 对它们发 ARP。对端可能还没开机，
  // ping 大概率超时没关系——关键是 ARP 请求已经发出去了，对端一开机就能回、双方立即通。
  IPAddress me = WiFi.localIP();
  uint8_t pinged = 0;
  // 用 peerSnapshot 拿一份对端表快照，避免 arpRefresh 在文件里比 peers[] 定义早而未声明
  PeerEntry snap[MAX_PEERS];
  uint8_t n = peerSnapshot(snap, false);
  for (uint8_t i = 0; i < n; i++) {
    // 注意字节序：lwIP 的 ip4_addr_t.addr 存的是"网络字节序落在内存里的原值"，
    // 在 ESP32（小端）上等于 (uint32_t)IPAddress，不是 ipToU32() 手工拼的大端数。
    // 用错会把 192.168.1.50 变成 50.1.168.192 去 ping/写 ARP，等于完全没生效（v1.49 修复）。
    uint32_t tip = (uint32_t)snap[i].ip;
    if (tip == 0 || tip == (uint32_t)me) continue;
    esp_ping_config_t pc = ESP_PING_DEFAULT_CONFIG();
    pc.count = 1; pc.interval_ms = 10; pc.timeout_ms = 150;
    pc.target_addr.type = IPADDR_TYPE_V4;
    pc.target_addr.u_addr.ip4.addr = tip;
    esp_ping_callbacks_t ccb = {};
    esp_ping_handle_t ph = nullptr;
    if (esp_ping_new_session(&pc, &ccb, &ph) == ESP_OK) {
      esp_ping_start(ph); delay(200); esp_ping_stop(ph); esp_ping_delete_session(ph);
      pinged++;
    }
  }
  if (pinged) Serial.printf("ARP 预热：已 ping %u 个对端 IP（强制 lwIP 发 ARP）\n", (unsigned)pinged);
}

// 查本机 ARP 表：true = 对端 IP 的 MAC 已解析成功（表项处于 STABLE）。
// 这是判断"单播能不能真送到对端"最可靠的依据：udp.endPacket() 在 ARP 还没解析时
// 同样返回成功（包只是进了 lwIP 的 pending 队列），所以看发送成功率根本发现不了问题。
bool arpResolved(const IPAddress &ip)
{
  struct netif *nif = netif_default;
  if (!nif) return false;
  ip4_addr_t target;
  target.addr = (uint32_t)ip;
  struct eth_addr *eth = nullptr;
  const ip4_addr_t *found = nullptr;
  // etharp_* 是 lwIP 核心函数，从非 tcpip 线程调用必须先拿核心锁，
  // 否则开了线程安全检查的配置会直接断言崩溃（表现为开机卡在启动页反复重启）。
  LOCK_TCPIP_CORE();
  bool ok = etharp_find_addr(nif, &target, &eth, &found) >= 0;
  UNLOCK_TCPIP_CORE();
  return ok;
}

// 发一个免费 ARP（Gratuitous ARP）：广播「本机 IP → 本机 MAC」。
// 作用：强制路由器刷新「本机 MAC 在哪个端口」的桥表项。路由器长时间运行后桥表会错乱，
// 表现就是网关能 ping 通、客户端之间却怎么都不通，只有重启路由器才恢复——
// 而这个帧是客户端侧唯一能主动纠正它的手段。
// 每块板都必须发：黑洞如果出在「对端 MAC」的表项上，只有对端自己发才能纠正。
void sendGratuitousArp()
{
  struct netif *nif = netif_default;
  if (!nif) return;
  if ((uint32_t)WiFi.localIP() == 0) return;   // 没拿到 IP 时不发
  LOCK_TCPIP_CORE();
  etharp_gratuitous(nif);
  UNLOCK_TCPIP_CORE();
}

// 一对多：所有板都往广播地址发同一帧，包内带频道号，收端按频道过滤；
// srcId 用来丢弃自己发出去又被回环收到的包（否则会听到自己的回声）
struct __attribute__((packed)) AudioPacket {
  uint16_t magic;
  uint8_t  version;
  uint8_t  channel;
  uint16_t srcId;
  uint16_t seq;
  int16_t  pcm[AUDIO_FRAME_SAMPLES];
};
static_assert(sizeof(AudioPacket) == 8 + AUDIO_FRAME_BYTES, "AudioPacket size mismatch");

// 心跳包：每 2 秒广播一次，让各板知道同频道还有谁在线（也用于链路自检）
#define HELLO_MAGIC 0x4849   // 'H' 'I'
struct __attribute__((packed)) HelloPacket {
  uint16_t magic;
  uint8_t  version;
  uint8_t  channel;
  uint16_t srcId;
};

/* ========================= 全局状态 ========================= */
Preferences prefs;
WebServer webServer(80);
DNSServer dnsServer;
WiFiUDP udp;

// 显式前向声明：本文件后面有几段很长的网页 HTML 原始字符串，
// Arduino 的自动函数原型生成会在那里提前中断，导致后面定义的函数找不到声明。
void ledBlinkSlow();

String cfgSSID;
String cfgPWD;
uint8_t cfgWifiRetry = 3;
uint8_t  channel = 1;      // 对讲频道 1~99，同频道互通
uint16_t myId = 0;         // 本机唯一 ID（存 Flash；Flash 里没有时由 WiFi MAC 派生，永远不变）

uint32_t lastStaIp = 0;    // 最近一次连上路由器拿到的 IP（配网/断网时页面仍可显示）

bool isAPMode = false;
String apSSID;

// 诊断：手动添加的对端一共发出过多少个单播心跳（没有回过任何包时才需要关注）
uint32_t manualHelloSent = 0;

bool triggerSTA = false;
uint32_t staDelayTimer = 0;

// WiFi 运行期重连
bool wifiConnecting = false;
uint8_t wifiFailCount = 0;
uint32_t wifiReconnTimer = 0;
uint32_t wifiConnectStart = 0;
const uint32_t WIFI_CONNECT_TIMEOUT = 8000;
const uint32_t WIFI_RECONN_INTERVAL = 5000;

// WL_CONNECTED 只表示驱动已拿到 IP；再用网关 Ping 确认链路确实可收发。
// 注意：探测结果只影响指示灯，绝不因探测失败断开 WiFi——否则会打断对讲。
bool wifiLinkVerified = false;
volatile bool pingFinished = false;
uint8_t wifiProbeFailCount = 0;
uint32_t wifiProbeTimer = 0;
const uint32_t WIFI_PROBE_INTERVAL = 2000;   // 尚未确认链路时的探测间隔

// 配网扫描缓存
const uint8_t MAX_SCAN = 20;
bool scanRunning = false;
bool scanReady = false;
uint8_t scanCount = 0;
String scanSsids[MAX_SCAN];
int32_t scanRssis[MAX_SCAN];
uint8_t scanEncs[MAX_SCAN];

// 音频运行状态
StreamBufferHandle_t txStream = nullptr;   // 麦克风 -> 网络
StreamBufferHandle_t rxStream = nullptr;   // 网络 -> 喇叭
volatile bool pttActive = false;
volatile uint32_t g_k1TalkUntil = 0;       // KEY1 短按的发送窗口截止时刻（0=不在窗口内）
volatile bool netReady = false;
volatile uint32_t lastRxMs = 0;
volatile uint32_t rxPktCount = 0;
volatile uint32_t txPktCount = 0;
volatile uint32_t txFailCount = 0;         // endPacket/beginPacket 失败次数
volatile uint32_t udpRebuildCount = 0;     // UDP 通道自愈重建次数
volatile uint32_t rxGapCount = 0;          // 接收端按序号统计的网络丢帧数
volatile uint32_t txDropCount = 0;         // 发送缓冲空间不足而丢弃的完整帧数
volatile uint32_t rxDropCount = 0;         // 接收缓冲空间不足而丢弃的完整帧数
volatile uint16_t lastSpeakerId = 0;       // 最近说话的那块板
volatile uint32_t g_peerSeenMs = 0;        // 最近一次收到其他板包（音频或心跳）的时间
volatile uint32_t lastPeerAudioMs = 0;     // 最近一次收到其他板音频的时间（信道占用判断）

// #region debug-point A:diagnostic-state
volatile uint32_t dbgRxValidCount = 0;
volatile uint32_t dbgRxPttDropCount = 0;
volatile uint32_t dbgRxSeqDropCount = 0;
volatile uint32_t dbgSpkReadCount = 0;
volatile uint32_t dbgSpkPlayCount = 0;
volatile uint32_t dbgSpkRepeatCount = 0;
volatile uint32_t dbgSpkWriteFailCount = 0;
volatile uint32_t dbgSpkWriteMaxMs = 0;
volatile uint32_t dbgNetLoopMaxMs = 0;
volatile uint32_t dbgArpLastMs = 0;
volatile uint32_t dbgArpMaxMs = 0;
volatile uint16_t dbgLastSrc = 0;
volatile uint16_t dbgRxSeq = 0;
volatile uint16_t dbgLastSeq = 0;
volatile int16_t dbgLastSeqDelta = 0;
// #endregion

/* ========================= 对端表（v4.0） ========================= */
// 该路由器会周期性拦截广播帧，但单播始终可达。
// 因此从收到的心跳/语音里学习对端 IP，之后语音改为逐个单播；对端表存 Flash，重启后直接用。
static PeerEntry peers[MAX_PEERS];
static portMUX_TYPE peerMux = portMUX_INITIALIZER_UNLOCKED;
volatile bool peersDirty = false;

static uint32_t ipToU32(const IPAddress &ip)
{
  return ((uint32_t)ip[0] << 24) | ((uint32_t)ip[1] << 16) | ((uint32_t)ip[2] << 8) | (uint32_t)ip[3];
}

static IPAddress u32ToIp(uint32_t v)
{
  return IPAddress((uint8_t)(v >> 24), (uint8_t)(v >> 16), (uint8_t)(v >> 8), (uint8_t)v);
}

// 判断一个包是不是本机自己发出来的回声：必须「来源 IP 就是本机 IP」才算。
// 不能只看 ID（v1.48）：两台板的编号万一撞车（旧版本随机值重复、廉价模组 MAC 重复），
// 只看 ID 会把对方所有包当成自己的回声丢掉——表里明明有 IP 和 MAC，却永远互不认。
static bool isSelfEcho(const IPAddress &srcIp, uint16_t srcId)
{
  return srcId == myId && ipToU32(srcIp) != 0 && ipToU32(srcIp) == ipToU32(WiFi.localIP());
}

// 记录/刷新一个对端。只在 netTask 里调用，网页读取时用同一把锁。
static bool peerTouch(const IPAddress &ip, uint16_t id)
{
  if (id == 0 || isSelfEcho(ip, id) || ipToU32(ip) == 0) return false;
  bool isNew = false;
  portENTER_CRITICAL(&peerMux);
  int slot = -1, freeSlot = -1, oldest = 0;
  // 以 ID 为主键：ID 不变说明是同一台板子，IP 变了就更新这条，避免留下旧的 "--" 幽灵条目
  for (int i = 0; i < MAX_PEERS; i++) {
    if (peers[i].used && peers[i].id == id) { slot = i; break; }
    if (!peers[i].used && freeSlot < 0) freeSlot = i;
    if (peers[i].used && peers[i].lastSeenMs < peers[oldest].lastSeenMs) oldest = i;
  }
  if (slot < 0) {
    for (int i = 0; i < MAX_PEERS; i++) {
      if (peers[i].used && peers[i].ip == ip) { slot = i; break; }
    }
  }
  if (slot < 0) {
    isNew = true;
    slot = (freeSlot >= 0) ? freeSlot : oldest;   // 表满时替换最久没见到的
  }
  // 新条目复用旧表位时，必须同时清空旧 MAC 和配对标志
  if (isNew) {
    memset(peers[slot].mac, 0, sizeof(peers[slot].mac));
    peers[slot].paired = false;
  }
  uint16_t prevId = isNew ? 0 : peers[slot].id;
  peers[slot].ip = ip;
  peers[slot].id = id;
  peers[slot].lastSeenMs = millis();
  peers[slot].used = true;
  portEXIT_CRITICAL(&peerMux);
  if (isNew) {
    peersDirty = true;
    Serial.printf("发现对端 %04X，IP=%s\n", (unsigned)id, ip.toString().c_str());
  } else if (prevId && prevId != id) {
    // 对方重启后编号变了：同一 IP 直接按 IP 认回来，不影响通讯，只在串口留个证据
    Serial.printf("对端编号变化：%s 由 %04X 变成 %04X（按 IP 认回，通讯不受影响）\n",
                  ip.toString().c_str(), (unsigned)prevId, (unsigned)id);
  }
  return isNew;
}

// 拷贝对端快照；onlyFresh=true 时只返回最近 30 秒有包的对端（用来发语音）。
// 手动/蓝牙配对的对端不受 30 秒限制：已经明确指定 IP/MAC，一直向它发单播。
static uint8_t peerSnapshot(PeerEntry *out, bool onlyFresh)
{
  uint8_t n = 0;
  uint32_t now = millis();
  portENTER_CRITICAL(&peerMux);
  for (int i = 0; i < MAX_PEERS && n < MAX_PEERS; i++) {
    if (!peers[i].used) continue;
    if (onlyFresh && !peers[i].manual && !peers[i].paired &&
        (now - peers[i].lastSeenMs) > PEER_HOLD_MS) continue;
    out[n++] = peers[i];
  }
  portEXIT_CRITICAL(&peerMux);
  return n;
}

// 最近 30 秒内有包的对端数量
static uint8_t peerFreshCount()
{
  uint8_t n = 0;
  uint32_t now = millis();
  portENTER_CRITICAL(&peerMux);
  for (int i = 0; i < MAX_PEERS; i++) {
    if (peers[i].used && peers[i].lastSeenMs && (now - peers[i].lastSeenMs) <= PEER_HOLD_MS) n++;
  }
  portEXIT_CRITICAL(&peerMux);
  return n;
}

// 清掉 5 分钟没有任何包的条目，避免旧 IP 的幽灵条目长期占着表位
// 手动添加和蓝牙配对的对端不清：哪怕暂时不在线也要一直保留
// 注意：lastSeenMs==0 表示本次上电还没收到过它的包（刚从 Flash 载入），绝不能当成"5 分钟没包"清掉，
// 否则多台设备同时断电重启、ARP 表全空时会误删全部条目并把空表写回 Flash，导致永久失联。
static void peerExpire()
{
  static const uint32_t PEER_EXPIRE_MS = 5UL * 60UL * 1000UL;         // 见过后离线 5 分钟清
  static const uint32_t NEVER_SEEN_EXPIRE_MS = 30UL * 60UL * 1000UL;  // 本次上电 30 分钟仍无回复才清
  bool changed = false;
  uint32_t now = millis();
  portENTER_CRITICAL(&peerMux);
  for (int i = 0; i < MAX_PEERS; i++) {
    if (!peers[i].used || peers[i].manual || peers[i].paired) continue;
    bool stale = peers[i].lastSeenMs ? ((now - peers[i].lastSeenMs) > PEER_EXPIRE_MS)
                                     : (now > NEVER_SEEN_EXPIRE_MS);
    if (stale) {
      peers[i].used = false;
      peers[i].id = 0;
      peers[i].lastSeenMs = 0;
      changed = true;
    }
  }
  portEXIT_CRITICAL(&peerMux);
  if (changed) peersDirty = true;
}

/* ========================= 蓝牙配对（KEY1+KEY2） =========================
   双键同按进入 60 秒配对窗口：本机同时进行 BLE 广播和扫描，厂商数据中带
   本机 ID/IP/MAC。扫到同频道、同协议的对讲机后，互相记下并写死静态 ARP，
   以后直接单播，不再依赖路由器转发二层广播。配对期间 LED 快闪作为提示。 */
#define PAIR_MAGIC      0x4950      // 'I' 'P'
#define PAIR_PROTO      1           // 配对协议版本：所有板必须一致
#define PAIR_WINDOW_MS  60000UL     // 每次按双键的配对窗口（毫秒）

struct __attribute__((packed)) PairPayload {
  uint16_t magic;
  uint8_t  version;
  uint8_t  channel;
  uint16_t id;
  uint32_t ip;
  uint8_t  mac[6];
};
static_assert(sizeof(PairPayload) == 16, "PairPayload size mismatch");

static volatile bool     pairingActive = false;   // 配对窗口是否打开（LED 据此快闪）
static volatile uint32_t pairEndMs     = 0;       // 配对窗口结束时刻
static volatile uint8_t  pairFound     = 0;       // 本次配对新记下的对端个数
static volatile uint16_t pairAdvSeen   = 0;       // 本次配对收到的广播条数（诊断用）
static bool  bleReady    = false;                 // BLE 协议栈是否已初始化
static bool  pairAdvOn   = false;                 // 当前是否正在广播
static bool  pairTaskUp  = false;                 // 扫描任务是否已创建（建好后常驻，不再退出）

// 写死一条静态 ARP：ip → mac。必须在 lwIP 核心锁里改 ARP 表。
static void arpAddStatic(const IPAddress &ip, const uint8_t *mac)
{
  struct netif *nif = netif_default;
  // v1.49：这里原来用 ipToU32()（手工大端）填 ip4_addr_t.addr，在 ESP32 小端上地址被反转
  // （192.168.1.50 写成 50.1.168.192），静态 ARP 永远匹配不到真正的对端 IP，
  // 上电后单播全靠广播 ARP 碰运气 → 表现就是几分钟到几十分钟才认出对端。
  // lwIP 要的是 (uint32_t)IPAddress（与 arpResolved 里一致）。
  uint32_t v = (uint32_t)ip;
  if (!nif || !mac || v == 0 || v == 0xFFFFFFFFUL) return;
#if ETHARP_SUPPORT_STATIC_ENTRIES
  ip4_addr_t target;
  target.addr = v;
  struct eth_addr ea;
  memcpy(ea.addr, mac, 6);
  LOCK_TCPIP_CORE();
  err_t e = etharp_add_static_entry(&target, &ea);
  UNLOCK_TCPIP_CORE();
  if (e != ERR_OK) {
    Serial.printf("静态 ARP 写入失败(%d)：%s\n", (int)e, ip.toString().c_str());
  }
#else
  Serial.println("本核心未开启 ETHARP_SUPPORT_STATIC_ENTRIES，静态 ARP 不可用");
#endif
}

static void arpDelStatic(const IPAddress &ip);   // 定义在下面，先声明

// 把对端表里所有已知 MAC 重新写成静态 ARP，开机/重连后不用再配对。
// v1.49：不再按"静默超时"撤回静态项。这台路由器不转发客户端之间的 ARP 广播，
// 静态项是上电后能直接单播的唯一依据；撤掉后只能等广播碰巧通过，表现就是
// "对端明明在线、IP 也没变，却要等几分钟甚至几十分钟才认出来"。
static void applyPairedArp()
{
  PeerEntry snap[MAX_PEERS];
  uint8_t n = peerSnapshot(snap, false);
  for (uint8_t i = 0; i < n; i++) {
    if (!(snap[i].mac[0] | snap[i].mac[1] | snap[i].mac[2] |
          snap[i].mac[3] | snap[i].mac[4] | snap[i].mac[5])) continue;
    arpAddStatic(snap[i].ip, snap[i].mac);
  }
}

// 配对一个对端：写入对端表 + 写死静态 ARP。由 BLE 扫描回调（BT 任务）调用。
static void peerAddPaired(uint16_t id, const IPAddress &ip, const uint8_t *mac)
{
  if (id == 0 || isSelfEcho(ip, id) || ipToU32(ip) == 0) return;
  bool isNew = false, macNew = false;
  portENTER_CRITICAL(&peerMux);
  int slot = -1, freeSlot = -1, oldest = 0;
  for (int i = 0; i < MAX_PEERS; i++) {
    if (peers[i].used && peers[i].id == id) { slot = i; break; }
    if (!peers[i].used && freeSlot < 0) freeSlot = i;
    if (peers[i].used && peers[i].lastSeenMs < peers[oldest].lastSeenMs) oldest = i;
  }
  if (slot < 0) {
    for (int i = 0; i < MAX_PEERS; i++) {
      if (peers[i].used && peers[i].ip == ip) { slot = i; break; }
    }
  }
  if (slot < 0) {
    isNew = true;
    slot = (freeSlot >= 0) ? freeSlot : oldest;
  }
  if (memcmp(peers[slot].mac, mac, 6) != 0) {
    memcpy(peers[slot].mac, mac, 6);
    macNew = true;
  }
  peers[slot].ip = ip;
  peers[slot].id = id;
  peers[slot].used = true;
  peers[slot].paired = true;
  portEXIT_CRITICAL(&peerMux);

  arpAddStatic(ip, mac);
  if (isNew || macNew) {
    peersDirty = true;
    if (pairFound < 255) pairFound++;
    Serial.printf("蓝牙配对：记住对端 %04X IP=%s MAC=%02X:%02X:%02X:%02X:%02X:%02X\n",
                  (unsigned)id, ip.toString().c_str(),
                  mac[0], mac[1], mac[2], mac[3], mac[4], mac[5]);
  }
}

// 解析 BLE 厂商数据：不同协议栈可能带或不带 2 字节公司 ID，前 4 字节内容错查找 magic。
static void pairHandleAdv(const uint8_t *d, size_t n)
{
  if (!pairingActive || n < sizeof(PairPayload)) return;
  pairAdvSeen++;
  int off = -1;
  for (size_t i = 0; i + sizeof(PairPayload) <= n && i < 4; i++) {
    if (d[i] == (uint8_t)(PAIR_MAGIC & 0xFF) && d[i + 1] == (uint8_t)(PAIR_MAGIC >> 8)) {
      off = (int)i;
      break;
    }
  }
  if (off < 0) return;
  PairPayload pkt;
  memcpy(&pkt, d + off, sizeof(pkt));
  static uint8_t hitLogged = 0;
  if (hitLogged < 3) {
    hitLogged++;
    IPAddress pip = u32ToIp(pkt.ip);
    Serial.printf("配对扫描：命中#%u 偏移%d 长度%u ID=%04X 频道%u 版本%u IP=%s\n",
                  (unsigned)hitLogged, off, (unsigned)n, (unsigned)pkt.id, (unsigned)pkt.channel,
                  (unsigned)pkt.version, pip.toString().c_str());
  }
  if (pkt.magic != PAIR_MAGIC || pkt.version != PAIR_PROTO) return;
  if (pkt.channel != channel) {
    Serial.printf("配对扫描：扫到对讲机 %04X，但频道 %u ≠ 本机 %u，已忽略\n",
                  (unsigned)pkt.id, (unsigned)pkt.channel, (unsigned)channel);
    return;
  }
  // 自己广播回来的：按 MAC 认，不能只看编号（两台板编号撞车时也得能配上）
  uint8_t mymac[6] = {0};
  WiFi.macAddress(mymac);
  if (pkt.id == myId && memcmp(pkt.mac, mymac, 6) == 0) return;
  peerAddPaired(pkt.id, u32ToIp(pkt.ip), pkt.mac);
}

class PairScanCallback : public BLEAdvertisedDeviceCallbacks {
public:
  void onResult(BLEAdvertisedDevice dev) override {
    String m = dev.getManufacturerData();
    if (m.length() >= (int)sizeof(PairPayload)) {
      pairHandleAdv((const uint8_t *)m.c_str(), m.length());
    }
  }
};

// 扫描任务：创建后常驻，只在配对窗口内做「扫 2 秒 → 清结果」，窗口外空转等待。
// 关键改动（v1.44）：窗口结束后不再 BLEDevice::deinit()。原版 ESP32 没有 PSRAM，
// 反复 init/deinit 蓝牙很容易第二次就初始化失败，现象就是「第一次能配对，之后按双键毫无反应」。
static void pairBleTask(void *arg)
{
  for (;;) {
    if (!pairingActive) {
      vTaskDelay(pdMS_TO_TICKS(100));
      continue;
    }
    BLEScan *scan = BLEDevice::getScan();
    scan->start(2, false);   // 阻塞扫 2 秒（回调在扫描过程中就记下对端了）
    scan->clearResults();
    static uint32_t lastProgress = 0;
    if (millis() - lastProgress >= 10000) {
      lastProgress = millis();
      Serial.printf("配对进度：已收广播 %u 条，记下 %u 个对端\n",
                    (unsigned)pairAdvSeen, (unsigned)pairFound);
    }
  }
}

// 打开配对窗口：BLE 广播本机 ID/IP/MAC，同时扫描其他对讲机。
static void startPairing()
{
  if (isAPMode || WiFi.status() != WL_CONNECTED) {
    Serial.println("KEY1+KEY2：还没连上 WiFi，先长按 KEY1 5 秒配网，联网后再配对");
    return;
  }
  if (pairingActive) {
    pairEndMs = millis() + PAIR_WINDOW_MS;
    Serial.println("蓝牙配对：已续期 60 秒");
    return;
  }
  pairFound = 0;
  pairAdvSeen = 0;

  // 蓝牙只初始化一次，成功后常驻不释放（见 pairBleTask 顶部说明）。
  // 这样第二次、第三次按双键都是直接开广播，不会再卡在"上一次还在关蓝牙"或初始化失败上。
  if (!bleReady) {
    uint32_t heapBefore = ESP.getFreeHeap();
    bool ok = BLEDevice::init("IP-Intercom");
    if (!ok) {
      Serial.printf("蓝牙初始化失败（空闲堆 %u 字节），200ms 后重试\n", (unsigned)heapBefore);
      delay(200);
      ok = BLEDevice::init("IP-Intercom");
    }
    if (!ok) {
      Serial.printf("蓝牙初始化仍失败（空闲堆 %u 字节），本次配对取消\n", (unsigned)ESP.getFreeHeap());
      return;
    }
    bleReady = true;
    Serial.printf("蓝牙已初始化并常驻（空闲堆 %u 字节）\n", (unsigned)ESP.getFreeHeap());
  }

  pairEndMs = millis() + PAIR_WINDOW_MS;
  pairingActive = true;

  PairPayload pp;
  pp.magic = PAIR_MAGIC;
  pp.version = PAIR_PROTO;
  pp.channel = channel;
  pp.id = myId;
  pp.ip = ipToU32(WiFi.localIP());
  WiFi.macAddress(pp.mac);

  BLEAdvertisementData advData;
  advData.setFlags(0x06);
  advData.setManufacturerData(String((const char *)&pp, sizeof(pp)));
  BLEAdvertising *pAdv = BLEDevice::getAdvertising();
  pAdv->setAdvertisementData(advData);
  pAdv->setMinInterval(160);
  pAdv->setMaxInterval(160);
  if (!pAdv->start()) Serial.println("蓝牙广播启动失败（配对可能收不到对端）");
  else                 Serial.println("蓝牙广播已启动（100ms 间隔，等对端扫描）");
  pairAdvOn = true;

  BLEScan *scan = BLEDevice::getScan();
  static PairScanCallback cb;
  scan->setAdvertisedDeviceCallbacks(&cb, true, true);
  scan->setActiveScan(false);
  scan->setInterval(100);
  scan->setWindow(80);
  if (!pairTaskUp) {
    pairTaskUp = true;
    if (xTaskCreatePinnedToCore(pairBleTask, "pair", 4096, nullptr, 2, nullptr, 0) != pdPASS) {
      // 任务建不起来（内存不足）：停广播、关窗口，下次按双键再建一次；
      // 蓝牙本身保留着，不用再走一遍容易失败的 init。
      pairTaskUp = false;
      if (pairAdvOn) {
        BLEAdvertising *p = BLEDevice::getAdvertising();
        if (p) p->stop();
        pairAdvOn = false;
      }
      pairingActive = false;
      Serial.printf("配对扫描任务创建失败（空闲堆 %u 字节），本次配对取消\n",
                    (unsigned)ESP.getFreeHeap());
      return;
    }
  }

  Serial.printf("蓝牙配对：开始 %u 秒（CH%u ID=%04X IP=%s MAC=%s）→ 另一块板也按 KEY1+KEY2\n",
                (unsigned)(PAIR_WINDOW_MS / 1000), (unsigned)channel, (unsigned)myId,
                WiFi.localIP().toString().c_str(), WiFi.macAddress().c_str());
}

static void stopPairing(const char *why)
{
  if (!pairingActive) return;
  // 先停广播再清窗口标志：扫描任务看到标志变 false 就停止扫描并空转，蓝牙保持初始化。
  if (pairAdvOn) {
    BLEAdvertising *pAdv = BLEDevice::getAdvertising();
    if (pAdv) pAdv->stop();
    pairAdvOn = false;
  }
  pairingActive = false;
  Serial.printf("蓝牙配对结束（%s）：记下 %u 个对端，本次共收到广播 %u 条\n",
                why, (unsigned)pairFound, (unsigned)pairAdvSeen);
}

static void pairTick()
{
  if (!pairingActive) return;
  if ((int32_t)(millis() - pairEndMs) < 0) return;
  stopPairing("60 秒到点");
  applyPairedArp();
  savePeers();
  peersDirty = false;
}

void loadPeers()
{
  Preferences p;
  p.begin("peers", true);
  uint8_t n = p.getUChar("n", 0);
  if (n > MAX_PEERS) n = MAX_PEERS;
  uint8_t cnt = 0;
  for (uint8_t i = 0; i < n; i++) {
    char k[10];
    sprintf(k, "ip%u", (unsigned)i);
    uint32_t ip = p.getUInt(k, 0);
    sprintf(k, "id%u", (unsigned)i);
    uint16_t id = p.getUShort(k, 0);
    sprintf(k, "m%u", (unsigned)i);
    bool man = p.getBool(k, false);
    sprintf(k, "k%u", (unsigned)i);
    uint64_t macv = p.getULong64(k, 0);
    sprintf(k, "p%u", (unsigned)i);
    bool pr = p.getBool(k, false);
    if (ip != 0) {
      peers[cnt].ip = u32ToIp(ip);
      peers[cnt].id = id;
      peers[cnt].lastSeenMs = 0;
      peers[cnt].used = true;
      peers[cnt].manual = man;
      peers[cnt].paired = pr;
      for (int b = 0; b < 6; b++) peers[cnt].mac[b] = (uint8_t)(macv >> (8 * b));
      cnt++;
    }
  }
  p.end();
  if (cnt) Serial.printf("已载入对端 %u 个\n", (unsigned)cnt);
}

void savePeers()
{
  uint32_t ips[MAX_PEERS];
  uint16_t ids[MAX_PEERS];
  bool mans[MAX_PEERS];
  bool prs[MAX_PEERS];
  uint64_t macs[MAX_PEERS];
  uint8_t n = 0;
  portENTER_CRITICAL(&peerMux);
  for (int i = 0; i < MAX_PEERS; i++) {
    if (!peers[i].used) continue;
    ips[n] = ipToU32(peers[i].ip);
    ids[n] = peers[i].id;
    mans[n] = peers[i].manual;
    prs[n] = peers[i].paired;
    uint64_t mv = 0;
    for (int b = 0; b < 6; b++) mv |= ((uint64_t)peers[i].mac[b]) << (8 * b);
    macs[n] = mv;
    n++;
  }
  portEXIT_CRITICAL(&peerMux);
  Preferences p;
  p.begin("peers", false);
  p.putUChar("n", n);
  for (uint8_t i = 0; i < n; i++) {
    char k[10];
    sprintf(k, "ip%u", (unsigned)i); p.putUInt(k, ips[i]);
    sprintf(k, "id%u", (unsigned)i); p.putUShort(k, ids[i]);
    sprintf(k, "m%u",  (unsigned)i); p.putBool(k, mans[i]);
    sprintf(k, "p%u",  (unsigned)i); p.putBool(k, prs[i]);
    sprintf(k, "k%u",  (unsigned)i); p.putULong64(k, macs[i]);
  }
  p.end();
}

// 手动对端写入 NVS 后重启仍保留；填写 MAC 后写死静态 ARP，效果等同蓝牙配对。
static const uint8_t MAX_MANUAL_PEERS = 4;

static int hexVal(char c)
{
  if (c >= '0' && c <= '9') return c - '0';
  if (c >= 'a' && c <= 'f') return c - 'a' + 10;
  if (c >= 'A' && c <= 'F') return c - 'A' + 10;
  return -1;
}

// 支持 AA:BB:CC:DD:EE:FF、AA-BB-CC-DD-EE-FF、AABBCCDDEEFF；留空为全 0。
static bool parseMacStr(const String &s, uint8_t mac[6])
{
  memset(mac, 0, 6);
  String t;
  for (unsigned int i = 0; i < s.length(); i++) {
    char c = s[i];
    if (c == ':' || c == '-' || c == ' ' || c == '.') continue;
    t += c;
  }
  if (t.length() == 0) return true;
  if (t.length() != 12) return false;
  for (int i = 0; i < 6; i++) {
    int hi = hexVal(t[i * 2]), lo = hexVal(t[i * 2 + 1]);
    if (hi < 0 || lo < 0) return false;
    mac[i] = (uint8_t)((hi << 4) | lo);
  }
  return true;
}

static String macToString(const uint8_t *mac)
{
  char b[20];
  snprintf(b, sizeof(b), "%02X:%02X:%02X:%02X:%02X:%02X",
           mac[0], mac[1], mac[2], mac[3], mac[4], mac[5]);
  return String(b);
}

static void arpDelStatic(const IPAddress &ip)
{
  // v1.49：同 arpAddStatic，必须用 (uint32_t)ip（lwIP 字节序），不能用 ipToU32()
  uint32_t v = (uint32_t)ip;
  if (!netif_default || v == 0) return;
#if ETHARP_SUPPORT_STATIC_ENTRIES
  ip4_addr_t target;
  target.addr = v;
  LOCK_TCPIP_CORE();
  etharp_remove_static_entry(&target);
  UNLOCK_TCPIP_CORE();
#endif
}

// 校验用户填的对端 IP：格式、不能是本机、不能是 .0/.255、同网段（已联网时）
static bool peerIpOk(const String &ipStr, IPAddress &ip, String &err)
{
  if (!ip.fromString(ipStr)) { err = "IP 格式不对，例如 192.168.1.23"; return false; }
  IPAddress me = (WiFi.status() == WL_CONNECTED) ? WiFi.localIP() : WiFi.softAPIP();
  if (ip == me) { err = "不能填写本机 IP"; return false; }
  if (ip[0] == 0 || ip[0] == 255 || ip[3] == 0 || ip[3] == 255) {
    err = "这不是一个可用的设备 IP";
    return false;
  }
  if (WiFi.status() == WL_CONNECTED &&
      (ip[0] != me[0] || ip[1] != me[1] || ip[2] != me[2])) {
    err = "必须和本机在同一网段（前三段要和 " + me.toString() + " 相同）";
    return false;
  }
  return true;
}

static bool addManualPeer(const String &ipStr, const String &macStr, String &err)
{
  IPAddress ip;
  if (!peerIpOk(ipStr, ip, err)) return false;
  uint8_t mac[6];
  if (!parseMacStr(macStr, mac)) {
    err = "MAC 格式不对，例如 A0:B1:C2:D3:E4:F5（不知道就留空）";
    return false;
  }
  bool hasMac = (mac[0] | mac[1] | mac[2] | mac[3] | mac[4] | mac[5]) != 0;

  int result = 0;   // 1=已自动发现、转为手动  2=已存在  3=新增  -1=数量到上限
  portENTER_CRITICAL(&peerMux);
  int slot = -1, freeSlot = -1, oldest = -1;
  uint8_t manualCount = 0;
  for (int i = 0; i < MAX_PEERS; i++) {
    if (peers[i].used && peers[i].ip == ip) { slot = i; break; }
    if (!peers[i].used && freeSlot < 0) freeSlot = i;
    if (peers[i].used && peers[i].manual) manualCount++;
    if (peers[i].used && !peers[i].manual &&
        (oldest < 0 || peers[i].lastSeenMs < peers[oldest].lastSeenMs)) oldest = i;
  }
  if (slot >= 0) {
    result = peers[slot].manual ? 2 : 1;
    peers[slot].manual = true;
    memcpy(peers[slot].mac, mac, 6);
  } else if (manualCount >= MAX_MANUAL_PEERS) {
    result = -1;
  } else {
    int s = (freeSlot >= 0) ? freeSlot : oldest;
    if (s < 0) {
      result = -1;
    } else {
      peers[s].ip = ip;
      peers[s].id = 0;
      peers[s].lastSeenMs = 0;
      peers[s].used = true;
      peers[s].manual = true;
      peers[s].paired = false;
      memcpy(peers[s].mac, mac, 6);
      result = 3;
    }
  }
  portEXIT_CRITICAL(&peerMux);

  if (result == -1) { err = "手动对端最多 4 个"; return false; }
  if (hasMac) arpAddStatic(ip, mac);
  peersDirty = true;
  savePeers();
  Serial.printf("手动添加对端 IP=%s MAC=%s\n", ip.toString().c_str(),
                hasMac ? macToString(mac).c_str() : "未填（仍靠 ARP 广播）");
  return true;
}

static bool setPeerIp(const String &oldStr, const String &newStr, const String &macStr, String &err)
{
  IPAddress newIp;
  if (!peerIpOk(newStr, newIp, err)) return false;

  IPAddress oldIp;
  bool hasOld = oldStr.length() > 0 && oldIp.fromString(oldStr);
  if (hasOld && oldIp != newIp) {
    portENTER_CRITICAL(&peerMux);
    for (int i = 0; i < MAX_PEERS; i++) {
      if (peers[i].used && peers[i].ip == oldIp) {
        peers[i].used = false;
        peers[i].id = 0;
        peers[i].lastSeenMs = 0;
        peers[i].manual = false;
        peers[i].paired = false;
        memset(peers[i].mac, 0, 6);
        break;
      }
    }
    portEXIT_CRITICAL(&peerMux);
    arpDelStatic(oldIp);
    peersDirty = true;
  }
  return addManualPeer(newStr, macStr, err);
}

static void clearAllPeers()
{
  portENTER_CRITICAL(&peerMux);
  for (int i = 0; i < MAX_PEERS; i++) {
    peers[i].used = false;
    peers[i].id = 0;
    peers[i].lastSeenMs = 0;
    peers[i].manual = false;
    peers[i].paired = false;
    memset(peers[i].mac, 0, 6);
  }
  portEXIT_CRITICAL(&peerMux);
  peersDirty = true;
  savePeers();
}

static bool removeManualPeer(const String &ipStr)
{
  IPAddress ip;
  if (!ip.fromString(ipStr)) return false;
  bool ok = false;
  portENTER_CRITICAL(&peerMux);
  for (int i = 0; i < MAX_PEERS; i++) {
    if (peers[i].used && peers[i].manual && peers[i].ip == ip) {
      peers[i].used = false;
      peers[i].id = 0;
      peers[i].lastSeenMs = 0;
      peers[i].manual = false;
      peers[i].paired = false;
      memset(peers[i].mac, 0, 6);
      ok = true;
      break;
    }
  }
  portEXIT_CRITICAL(&peerMux);
  if (ok) {
    arpDelStatic(ip);
    peersDirty = true;
    savePeers();
    Serial.printf("删除手动对端 IP=%s\n", ip.toString().c_str());
  }
  return ok;
}

bool micOk = false;
bool spkOk = false;

#if ESP_ARDUINO_VERSION_MAJOR >= 3
static i2s_chan_handle_t micChan = nullptr;
static i2s_chan_handle_t spkChan = nullptr;
#endif

/* ========================= I2S 初始化与读写 ========================= */

bool initMic()
{
#if ESP_ARDUINO_VERSION_MAJOR >= 3
  // DMA 用小块：4×160 帧 ≈ 40ms，避免默认 6×240（≈90ms）带来的明显延时
  i2s_chan_config_t chanCfg = I2S_CHANNEL_DEFAULT_CONFIG(I2S_NUM_0, I2S_ROLE_MASTER);
  chanCfg.dma_desc_num  = 4;
  chanCfg.dma_frame_num = 160;
  if (i2s_new_channel(&chanCfg, nullptr, &micChan) != ESP_OK) return false;

  i2s_std_config_t stdCfg = {
    .clk_cfg  = I2S_STD_CLK_DEFAULT_CONFIG(AUDIO_RATE),
    .slot_cfg = I2S_STD_PHILIPS_SLOT_DEFAULT_CONFIG(I2S_DATA_BIT_WIDTH_32BIT, I2S_SLOT_MODE_STEREO),
    .gpio_cfg = {
      .mclk = I2S_GPIO_UNUSED,
      .bclk = (gpio_num_t)PIN_MIC_SCK,
      .ws   = (gpio_num_t)PIN_MIC_WS,
      .dout = I2S_GPIO_UNUSED,
      .din  = (gpio_num_t)PIN_MIC_SD,
    },
  };
  if (i2s_channel_init_std_mode(micChan, &stdCfg) != ESP_OK) return false;
  return i2s_channel_enable(micChan) == ESP_OK;
#else
  i2s_config_t cfg;
  memset(&cfg, 0, sizeof(cfg));
  cfg.mode = (i2s_mode_t)(I2S_MODE_MASTER | I2S_MODE_RX);
  cfg.sample_rate = AUDIO_RATE;
  cfg.bits_per_sample = I2S_BITS_PER_SAMPLE_32BIT;
  cfg.channel_format = I2S_CHANNEL_FMT_RIGHT_LEFT;
  cfg.communication_format = (i2s_comm_format_t)(I2S_COMM_FORMAT_I2S | I2S_COMM_FORMAT_I2S_MSB);
  cfg.intr_alloc_flags = ESP_INTR_FLAG_LEVEL1;
  cfg.dma_buf_count = 4;
  cfg.dma_buf_len = 160;
  cfg.use_apll = false;
  if (i2s_driver_install(I2S_NUM_0, &cfg, 0, NULL) != ESP_OK) return false;

  i2s_pin_config_t pins;
  memset(&pins, 0, sizeof(pins));
  pins.bck_io_num = PIN_MIC_SCK;
  pins.ws_io_num = PIN_MIC_WS;
  pins.data_out_num = I2S_PIN_NO_CHANGE;
  pins.data_in_num = PIN_MIC_SD;
  return i2s_set_pin(I2S_NUM_0, &pins) == ESP_OK;
#endif
}

bool initSpk()
{
#if ESP_ARDUINO_VERSION_MAJOR >= 3
  // 播放 DMA 3×160 帧 ≈ 30ms
  i2s_chan_config_t chanCfg = I2S_CHANNEL_DEFAULT_CONFIG(I2S_NUM_1, I2S_ROLE_MASTER);
  chanCfg.dma_desc_num  = 3;
  chanCfg.dma_frame_num = 160;
  chanCfg.auto_clear    = true;    // 没数据时自动补零，防止欠载爆音
  if (i2s_new_channel(&chanCfg, &spkChan, nullptr) != ESP_OK) return false;

  i2s_std_config_t stdCfg = {
    .clk_cfg  = I2S_STD_CLK_DEFAULT_CONFIG(AUDIO_RATE),
    .slot_cfg = I2S_STD_PHILIPS_SLOT_DEFAULT_CONFIG(I2S_DATA_BIT_WIDTH_16BIT, I2S_SLOT_MODE_STEREO),
    .gpio_cfg = {
      .mclk = I2S_GPIO_UNUSED,
      .bclk = (gpio_num_t)PIN_SPK_BCLK,
      .ws   = (gpio_num_t)PIN_SPK_LRC,
      .dout = (gpio_num_t)PIN_SPK_DIN,
      .din  = I2S_GPIO_UNUSED,
    },
  };
  if (i2s_channel_init_std_mode(spkChan, &stdCfg) != ESP_OK) return false;
  return i2s_channel_enable(spkChan) == ESP_OK;
#else
  i2s_config_t cfg;
  memset(&cfg, 0, sizeof(cfg));
  cfg.mode = (i2s_mode_t)(I2S_MODE_MASTER | I2S_MODE_TX);
  cfg.sample_rate = AUDIO_RATE;
  cfg.bits_per_sample = I2S_BITS_PER_SAMPLE_16BIT;
  cfg.channel_format = I2S_CHANNEL_FMT_RIGHT_LEFT;
  cfg.communication_format = (i2s_comm_format_t)(I2S_COMM_FORMAT_I2S | I2S_COMM_FORMAT_I2S_MSB);
  cfg.intr_alloc_flags = ESP_INTR_FLAG_LEVEL1;
  cfg.dma_buf_count = 3;
  cfg.dma_buf_len = 160;
  cfg.use_apll = false;
  cfg.tx_desc_auto_clear = true;
  if (i2s_driver_install(I2S_NUM_1, &cfg, 0, NULL) != ESP_OK) return false;

  i2s_pin_config_t pins;
  memset(&pins, 0, sizeof(pins));
  pins.bck_io_num = PIN_SPK_BCLK;
  pins.ws_io_num = PIN_SPK_LRC;
  pins.data_out_num = PIN_SPK_DIN;
  pins.data_in_num = I2S_PIN_NO_CHANGE;
  return i2s_set_pin(I2S_NUM_1, &pins) == ESP_OK;
#endif
}

size_t micRead(void *buf, size_t len)
{
#if ESP_ARDUINO_VERSION_MAJOR >= 3
  size_t n = 0;
  if (i2s_channel_read(micChan, buf, len, &n, 100) != ESP_OK) return 0;
  return n;
#else
  size_t n = 0;
  i2s_read(I2S_NUM_0, buf, len, &n, portMAX_DELAY);
  return n;
#endif
}

size_t spkWrite(const void *buf, size_t len)
{
#if ESP_ARDUINO_VERSION_MAJOR >= 3
  size_t n = 0;
  if (i2s_channel_write(spkChan, buf, len, &n, 100) != ESP_OK) return 0;
  return n;
#else
  size_t n = 0;
  i2s_write(I2S_NUM_1, buf, len, &n, portMAX_DELAY);
  return n;
#endif
}

/* ========================= 音频任务 ========================= */

// 麦克风：始终读取，按住按键时才把 16bit 单声道帧放入发送队列。
void micTask(void *arg)
{
  static uint32_t raw[AUDIO_FRAME_SAMPLES * 2];
  static int16_t mono[AUDIO_FRAME_SAMPLES];
  static size_t rawFill = 0;                    // I2S 已累积的字节数
  static int32_t hpPrevIn = 0, hpPrevOut = 0;   // 高通滤波状态

  for (;;) {
    if (!micOk) {
      vTaskDelay(pdMS_TO_TICKS(200));
      continue;
    }
    // I2S 可能只返回一部分数据：必须累积到完整一帧再处理。
    // 丢弃半帧会让后续所有采样永久错位，听感就是持续的杂音/沙哑。
    size_t n = micRead((uint8_t *)raw + rawFill, sizeof(raw) - rawFill);
    rawFill += n;
    if (rawFill < sizeof(raw)) {
      if (n == 0) vTaskDelay(pdMS_TO_TICKS(2));
      continue;
    }
    rawFill = 0;

    // 不同 I2S 驱动对左右声道在 DMA 中的先后顺序可能不同：默认取第 0 个（测试程序观察到为右声道），
    // 当另一声道能量明显更强时自动切换，避免因驱动版本差异取到静音声道。
    static int micSlot = 0;
    uint32_t e0 = 0, e1 = 0;
    for (int i = 0; i < AUDIO_FRAME_SAMPLES; i++) {
      e0 += (uint32_t)abs((int32_t)(raw[i * 2] >> 16));
      e1 += (uint32_t)abs((int32_t)(raw[i * 2 + 1] >> 16));
    }
    if (micSlot == 0 && e1 > 3000 && e1 > e0 * 3) micSlot = 1;
    else if (micSlot == 1 && e0 > 3000 && e0 > e1 * 3) micSlot = 0;

    // 32bit 采样右移取有效位并削顶。右移位数越小增益越大：
    //   >>11 ≈ +30dB（测试程序的响度，但容易啸叫/回声）
    //   >>12 ≈ +24dB（当前值，音量适中、回声小）
    //   >>13 ≈ +18dB（更小，环境吵时可再降）
    for (int i = 0; i < AUDIO_FRAME_SAMPLES; i++) {
      int32_t s = (int32_t)raw[i * 2 + micSlot] >> 12;
      // 一阶高通（约 100Hz）：滤掉直流偏置和低频嗡嗡声，这是底噪/杂音的主要来源之一。
      // 系数 246/256≈0.961，16kHz 下截止频率约 100Hz，人声主体不受影响。
      int32_t y = s - hpPrevIn + ((hpPrevOut * 246) >> 8);
      hpPrevIn = s;
      hpPrevOut = y;
      if (y > 32767) y = 32767;
      else if (y < -32768) y = -32768;
      mono[i] = (int16_t)y;
    }

    if (pttActive && netReady) {
      // StreamBuffer 空间不足时可能只写入一部分字节；必须先确认能容纳完整帧，
      // 否则残留半帧会让后续所有音频错位，表现为运行一段时间后声音逐渐失真。
      if (xStreamBufferSpacesAvailable(txStream) >= AUDIO_FRAME_BYTES) {
        if (xStreamBufferSend(txStream, mono, AUDIO_FRAME_BYTES, 0) != AUDIO_FRAME_BYTES) txDropCount++;
      } else {
        txDropCount++;   // 队列满：丢完整新帧，保证低延迟且不破坏帧边界
      }
    }
  }
}

// 喇叭：从接收队列取 20ms 音频，转成立体声送 MAX98357；无数据或自己正在说话时送静音。
// v1.50 把接收队列真正当抖动缓冲用（不加音频副本，只是调整收发节奏）：
//   ① 一段语音开始前先攒 SPK_PREFILL_FRAMES 帧（60ms）再出声，给 WiFi 重传/丢包留余量；
//   ② 欠载时先重复上一帧掩盖，等下一批数据攒够再连续播，避免"响一下停一下"；
//   ③ 积压超过 SPK_MAX_FRAMES 帧就丢最旧的帧，保证延迟不会越拖越大。
void speakerTask(void *arg)
{
  static int16_t stereo[AUDIO_FRAME_SAMPLES * 2];
  static int16_t lastFrame[AUDIO_FRAME_SAMPLES];
  static uint8_t frameBuf[AUDIO_FRAME_BYTES] __attribute__((aligned(4)));
  static bool haveLast = false;
  static bool streaming = false;       // 正在连续播放一段语音
  static bool prefilling = false;      // 已收到首批帧，正在攒预充量
  static uint32_t prefillStartMs = 0;

  for (;;) {
    if (!spkOk) {
      vTaskDelay(pdMS_TO_TICKS(200));
      continue;
    }

    const int16_t *src = nullptr;
    uint32_t now = millis();

    if (pttActive) {
      // 自己正在说话：丢弃接收帧，不播放（半双工）
      streaming = false;
      prefilling = false;
      while (xStreamBufferBytesAvailable(rxStream) >= AUDIO_FRAME_BYTES) {
        if (xStreamBufferReceive(rxStream, frameBuf, AUDIO_FRAME_BYTES, 0) != AUDIO_FRAME_BYTES) break;
      }
    } else {
      size_t availBytes = xStreamBufferBytesAvailable(rxStream);
      // 积压过多时先丢最旧的整帧，给延迟封顶
      while (availBytes > (size_t)SPK_MAX_FRAMES * AUDIO_FRAME_BYTES) {
        if (xStreamBufferReceive(rxStream, frameBuf, AUDIO_FRAME_BYTES, 0) != AUDIO_FRAME_BYTES) break;
        availBytes = xStreamBufferBytesAvailable(rxStream);
      }

      if (!streaming) {
        if (availBytes >= AUDIO_FRAME_BYTES) {
          if (!prefilling) {
            prefilling = true;
            prefillStartMs = now;
          }
          if (availBytes >= (size_t)SPK_PREFILL_FRAMES * AUDIO_FRAME_BYTES ||
              (now - prefillStartMs) >= SPK_PREFILL_MAX_MS) {
            prefilling = false;
            streaming = true;
          }
        } else {
          prefilling = false;
        }
      }

      if (streaming) {
        if (availBytes >= AUDIO_FRAME_BYTES &&
            xStreamBufferReceive(rxStream, frameBuf, AUDIO_FRAME_BYTES, 0) == AUDIO_FRAME_BYTES) {
          memcpy(lastFrame, frameBuf, AUDIO_FRAME_BYTES);
          haveLast = true;
          src = lastFrame;
          // #region debug-point C:speaker-read
          dbgSpkReadCount++;
          // #endregion
          // #region debug-point C:speaker-play
          dbgSpkPlayCount++;
          // #endregion
        } else {
          streaming = false;   // 欠载：结束本段连续播放，下批数据到了重新预充再播
        }
      }

      if (!src && haveLast && (now - lastRxMs) < SPK_REPEAT_MS) {
        // 短暂丢包/正在预充：重复上一帧做掩盖，避免立刻掉成静音产生"信号不好"的咔哒声
        src = lastFrame;
        // #region debug-point C:speaker-repeat
        dbgSpkRepeatCount++;
        // #endregion
      } else if (!src && (now - lastRxMs) >= 300) {
        haveLast = false;   // 传输已结束，不再重复
      }
    }

    if (src) {
      for (int i = 0; i < AUDIO_FRAME_SAMPLES; i++) {
        // 播放增益 + 削顶保护（倍数见 AUDIO_PLAY_GAIN）
        int32_t v = (int32_t)src[i] * AUDIO_PLAY_GAIN;
        if (v > 32767) v = 32767;
        else if (v < -32768) v = -32768;
        stereo[i * 2]     = (int16_t)v;
        stereo[i * 2 + 1] = (int16_t)v;
      }
    } else {
      memset(stereo, 0, sizeof(stereo));
    }

    // #region debug-point C:speaker-write-timing
    uint32_t dbgWriteStart = millis();
    size_t dbgWritten = spkWrite(stereo, sizeof(stereo));
    uint32_t dbgWriteMs = millis() - dbgWriteStart;
    if (dbgWriteMs > dbgSpkWriteMaxMs) dbgSpkWriteMaxMs = dbgWriteMs;
    if (dbgWritten != sizeof(stereo)) dbgSpkWriteFailCount++;
    if (dbgWritten == 0) {
      vTaskDelay(pdMS_TO_TICKS(10));
    }
    // #endregion
  }
}

// 只在网络任务里重建 socket；不断开 WiFi，也不改音频队列。
void rebuildUdpChannel(const char *reason)
{
  udpRebuildCount++;
  Serial.printf("%s，重建 UDP（%u），IP=%s\n", reason, (unsigned)udpRebuildCount,
                WiFi.localIP().toString().c_str());
  udp.stop();
  vTaskDelay(pdMS_TO_TICKS(50));
  if (udp.begin(AUDIO_PORT)) {
    Serial.println("UDP 通道已重建");
  } else {
    Serial.println("UDP 通道重建失败，将按原条件继续重试");
  }
}

// 网络：单任务独占一个 UDP socket，收包与发包不会互相踩内存。
void netTask(void *arg)
{
  static AudioPacket rxPkt;
  static AudioPacket txPkt;
  uint32_t seq = 0;
  uint8_t txFailStreak = 0;
  uint32_t lastHealMs = 0;
  uint32_t rxAnyCount = 0;   // 收到的 UDP 包总数（任何类型），用于诊断"到底有没有包到达"
  uint16_t hbOk[MAX_PEERS]   = {0};   // 每个对端心跳发送成功次数（10 秒统计一次）
  uint16_t hbFail[MAX_PEERS] = {0};   // 每个对端心跳发送失败次数

  for (;;) {
    // #region debug-point E:net-loop-start
    uint32_t dbgNetLoopStart = millis();
    // #endregion
    if (!netReady) {
      vTaskDelay(pdMS_TO_TICKS(50));
      continue;
    }

    // 不在实时网络任务里周期性 Ping：原实现每次阻塞约 200ms，会造成收包停顿和接收队列溢出。
    // 广播音频不依赖接收方 ARP 项；仅在 WiFi 刚连接时做一次网关探测即可。

    // 自愈同时覆盖“收不到”和“发不出”：只重建 UDP，绝不断开 WiFi。
    // ESP32 在断线重连等情况下会出现“能发不能收”的 socket 卡死，重建后即可恢复。
    // 表里一个对端都没有（单板运行/刚上电）时没有可修复的对象，既不重建 UDP 也不计发送失败。
    PeerEntry known[MAX_PEERS];
    uint8_t knownCount = peerSnapshot(known, false);
    uint32_t peerRef = g_peerSeenMs;   // 0 表示开机后从未收到过
    bool rxTimeout = knownCount > 0 && (millis() - peerRef > 30000);
    if (rxTimeout) {
      // 只有"包已经发得出去（ARP 解析成功）却收不到"才可能是 UDP socket 卡死，重建才有意义。
      // ARP 都解析不出来 = 二层就不通，重建 socket 纯属空转，还会每 30 秒打断一次收包。
      bool anyArpOk = false;
      for (uint8_t i = 0; i < knownCount; i++) {
        if (arpResolved(known[i].ip)) { anyArpOk = true; break; }
      }
      if (!anyArpOk) rxTimeout = false;
    }
    if ((rxTimeout || txFailStreak >= 3) && millis() - lastHealMs > 30000) {
      lastHealMs = millis();
      rebuildUdpChannel(rxTimeout ? "30 秒未收到其他板任何包" : "UDP 连续 3 次发送失败");
      txFailStreak = 0;
      continue;
    }

    // 心跳：只单播给已知对端（维持在线）。日常通讯完全不依赖广播；
    // 对端发现只走 KEY1+KEY2 蓝牙配对或网页手动添加。

    static uint32_t lastHello = 0;
    if (millis() - lastHello >= 2000) {
      lastHello = millis();
      HelloPacket hello = { HELLO_MAGIC, AUDIO_VERSION, channel, myId };
      bool sent = false;
      for (uint8_t i = 0; i < knownCount; i++) {
        bool okOne = false;
        if (udp.beginPacket(known[i].ip, AUDIO_PORT)) {
          udp.write((uint8_t *)&hello, sizeof(hello));
          okOne = (udp.endPacket() != 0);
        }
        if (okOne) {
          sent = true;
          if (hbOk[i] < 65535) hbOk[i]++;
          if (known[i].id == 0) manualHelloSent++;   // 手动添加、还没收到过回复的对端
        } else if (hbFail[i] < 65535) {
          hbFail[i]++;
        }
      }
      if (knownCount == 0) {
        // 没有对端可发属于正常状态（单独一块板），不算发送失败，也就不会触发扫描
        txFailStreak = 0;
      } else if (sent) {
        txFailStreak = 0;
      } else {
        txFailCount++;
        if (txFailStreak < 255) txFailStreak++;
        // 发送连续失败由前面的 rebuildUdpChannel() 自愈（重建 UDP socket），不再触发广播
      }
    }

    // 对端发现只走 KEY1+KEY2 蓝牙配对或网页手动添加，不再发送广播报到。
    // 静态 ARP 已在配对时写入，并在联网后与每 10 秒网络摘要中重新应用。

    // 每 10 秒：清理 5 分钟没有任何包的幽灵对端，并打印网络摘要，便于定位"收不到"的原因
    static uint32_t lastNetSummary = 0;
    if (millis() - lastNetSummary > 10000) {
      lastNetSummary = millis();
      peerExpire();
      applyPairedArp();   // 定期重写静态 ARP，覆盖重连和对端换 IP 后的变化
      Serial.printf("网络摘要：在线 %u/表内 %u，最近收包 %ld ms 前，累计收包 %u\n",
                    (unsigned)peerFreshCount(), (unsigned)knownCount,
                    g_peerSeenMs ? (long)(millis() - g_peerSeenMs) : -1L,
                    (unsigned)rxAnyCount);
      // 自检：网关的 ARP 必然已解析（否则前面那次 ping 根本发不出去）。
      // 这里若显示"未解析"，说明是 arpResolved() 本身失效，而不是对端不可达。
      if (knownCount > 0) {
        Serial.printf("  ARP 自检：网关 %s %s\n",
                      WiFi.gatewayIP().toString().c_str(),
                      arpResolved(WiFi.gatewayIP()) ? "已解析（查表正常）" : "未解析（arpResolved 失效）");
      }
      // 手动添加的对端一直带不出编号，就点名报一下：证明心跳发出去了，是对方没回
      for (uint8_t i = 0; i < knownCount; i++) {
        if (known[i].id == 0) {
          Serial.printf("手动对端 %s 仍无回复：已发单播心跳 %u 个 → 请确认该 IP 就是另一块对讲机、双方频道相同(%u)、固件版本一致\n",
                        known[i].ip.toString().c_str(), (unsigned)manualHelloSent, (unsigned)channel);
        }
      }
      // 明确列出这 10 秒心跳到底发给了谁、成功几次、失败几次
      Serial.print("单播心跳目标：");
      for (uint8_t i = 0; i < knownCount; i++) {
        Serial.printf("#%u %s@%s 成功%u/失败%u ARP=%s；", (unsigned)(i + 1),
                      known[i].id ? "对端" : "手动", known[i].ip.toString().c_str(),
                      (unsigned)hbOk[i], (unsigned)hbFail[i],
                      arpResolved(known[i].ip) ? "已解析" : "未解析");
        hbOk[i] = 0;
        hbFail[i] = 0;
      }
      // 已配对（带 MAC）的对端一直没回应时，把最可能的三个原因直接点出来，省得盲猜
      static uint32_t lastSilentHint = 0;
      if (knownCount > 0 && millis() - lastSilentHint > 60000) {
        for (uint8_t i = 0; i < knownCount; i++) {
          bool hasMac = (known[i].mac[0] | known[i].mac[1] | known[i].mac[2] |
                         known[i].mac[3] | known[i].mac[4] | known[i].mac[5]) != 0;
          if (!hasMac) continue;
          bool silent = known[i].lastSeenMs ? ((millis() - known[i].lastSeenMs) > 60000)
                                            : (millis() > 120000UL);
          if (!silent) continue;
          lastSilentHint = millis();
          Serial.printf("对端 %04X(%s) 已静默 %lu 秒：①双方频道是否相同（本机 CH%u）"
                        "②对端是否换了 IP（DHCP 换 IP 必须重新配对）③若对端换过网卡/重刷过，请删掉该对端后重新双键配对\n",
                        (unsigned)known[i].id, known[i].ip.toString().c_str(),
                        known[i].lastSeenMs ? (unsigned long)((millis() - known[i].lastSeenMs) / 1000) : 99999ul,
                        (unsigned)channel);
          break;
        }
      }
      Serial.println(knownCount ? "" : "无（表里没有对端）");
    }

    // 收：按包长区分心跳包（6 字节）和音频包（648 字节）；按频道过滤，并丢弃自己发的包
    int avail = udp.parsePacket();
    if (avail > 0) {
      rxAnyCount++;
      // 诊断：只要有包到达就打印来源和长度（限速 2 次/秒）
      static uint32_t lastRxLog = 0;
      if (millis() - lastRxLog > 2000) {
        lastRxLog = millis();
        Serial.printf("收到数据包 %d 字节，来自 %s\n", avail, udp.remoteIP().toString().c_str());
      }
      if (avail >= (int)sizeof(AudioPacket)) {
        int n = udp.read((char *)&rxPkt, sizeof(rxPkt));
        if (n >= (int)sizeof(AudioPacket) && rxPkt.magic == AUDIO_MAGIC &&
            rxPkt.version != AUDIO_VERSION) {
          // 新旧版本包格式不同，必须所有板都升级后才能互通
          static uint32_t lastVerWarn = 0;
          if (millis() - lastVerWarn > 5000) {
            lastVerWarn = millis();
            Serial.printf("收到旧版本音频包(v%u)，请把所有板都升级到 %s\n",
                          (unsigned)rxPkt.version, FW_VERSION);
          }
        } else if (n >= (int)sizeof(AudioPacket) &&
            rxPkt.magic == AUDIO_MAGIC &&
            rxPkt.version == AUDIO_VERSION &&
            rxPkt.channel == channel &&
            !isSelfEcho(udp.remoteIP(), rxPkt.srcId)) {
          g_peerSeenMs = millis();
          lastPeerAudioMs = millis();
          lastSpeakerId = rxPkt.srcId;
          peerTouch(udp.remoteIP(), rxPkt.srcId);
          // #region debug-point A:valid-audio-arrival
          dbgRxValidCount++;
          dbgLastSrc = rxPkt.srcId;
          dbgRxSeq = rxPkt.seq;
          // #endregion

          // 半双工让线：别人已经在说话，本板 KEY1 的 6 秒窗口立即取消，切回收听
          if (!isAPMode) g_k1TalkUntil = 0;

          if (!pttActive) {
            // 序号只用于去除连续重复/乱序包。新来源的首帧必须直接接收；
            // 若发送端重启或接收状态失效，连续 500ms 没能接受序号后重新同步，避免永久拒收。
            static uint16_t lastSrc = 0;
            static uint16_t lastSeq = 0;
            static uint32_t lastSeqRxMs = 0;
            static bool haveSeq = false;
            uint32_t rxNowMs = millis();
            bool sourceChanged = !haveSeq || rxPkt.srcId != lastSrc;
            int16_t d = haveSeq ? (int16_t)(rxPkt.seq - lastSeq) : 0;
            bool needResync = sourceChanged || (haveSeq && rxNowMs - lastSeqRxMs > 500);
            // #region debug-point D:sequence-filter
            dbgLastSeq = lastSeq;
            dbgLastSeqDelta = d;
            // #endregion
            if (needResync || d > 0) {
              if (!needResync && d > 1) rxGapCount += (uint32_t)(d - 1);
              if (needResync && haveSeq && d <= 0) {
                Serial.printf("接收序号重新同步：%04X，旧=%u 新=%u\n",
                              (unsigned)rxPkt.srcId, (unsigned)lastSeq, (unsigned)rxPkt.seq);
              }
              lastSrc = rxPkt.srcId;
              lastSeq = rxPkt.seq;
              lastSeqRxMs = rxNowMs;
              haveSeq = true;
              // 只写完整音频帧；空间不足时整帧丢弃，绝不能留下半帧破坏后续帧边界。
              if (xStreamBufferSpacesAvailable(rxStream) < AUDIO_FRAME_BYTES) {
                rxDropCount++;
              } else if (xStreamBufferSend(rxStream, rxPkt.pcm, AUDIO_FRAME_BYTES, 0) == AUDIO_FRAME_BYTES) {
                rxPktCount++;
                if (millis() - lastRxMs > 500) {
                  Serial.printf("收到 %04X 号机音频\n", (unsigned)rxPkt.srcId);
                }
                lastRxMs = millis();
              } else {
                rxDropCount++;
              }
            } else {
              // #region debug-point D:sequence-reject
              dbgRxSeqDropCount++;
              // #endregion
            }
          } else {
            // #region debug-point A:ptt-receive-drop
            dbgRxPttDropCount++;
            // #endregion
          }
        }
      } else if (avail >= 4) {
        HelloPacket hello;
        int hn = udp.read((char *)&hello, sizeof(hello));
        if (hn >= 4 && hello.magic == HELLO_MAGIC) {
          if (hello.version != AUDIO_VERSION) {
            static uint32_t lastVerWarn = 0;
            if (millis() - lastVerWarn > 5000) {
              lastVerWarn = millis();
              Serial.printf("收到旧版本心跳(v%u)，请把所有板都升级到 %s\n",
                            (unsigned)hello.version, FW_VERSION);
            }
          } else if (hn >= (int)sizeof(HelloPacket) &&
                     hello.channel == channel &&
                     !isSelfEcho(udp.remoteIP(), hello.srcId)) {
            g_peerSeenMs = millis();
            // 新对端：立刻回一条心跳，让对方马上知道本机，不用等 2 秒周期
            if (peerTouch(udp.remoteIP(), hello.srcId)) {
              IPAddress rip = udp.remoteIP();
              if (udp.beginPacket(rip, AUDIO_PORT)) {
                HelloPacket reply = { HELLO_MAGIC, AUDIO_VERSION, channel, myId };
                udp.write((uint8_t *)&reply, sizeof(reply));
                udp.endPacket();
              }
            }
          }
        }
      } else {
        udp.flush();   // 未知包，丢弃
      }
      // NetworkUDP 只有读空当前包才会释放 rx_buffer；异常长度包也必须读尽，
      // 否则后续 parsePacket() 会一直返回 0，表现为心跳仍发得出但再也收不到。
      while (udp.available() > 0) udp.read();
    }

    // 发：一对多，逐个单播给已知对端。广播被路由器周期性拦截，不能用于语音。
    // 只有对端表为空（刚上电还没学到任何板）时才退回广播，作为首次发现的兜底。
    if (xStreamBufferBytesAvailable(txStream) >= AUDIO_FRAME_BYTES) {
      if (xStreamBufferReceive(txStream, txPkt.pcm, AUDIO_FRAME_BYTES, 0) == AUDIO_FRAME_BYTES) {
        txPkt.magic   = AUDIO_MAGIC;
        txPkt.version = AUDIO_VERSION;
        txPkt.channel = channel;
        txPkt.srcId   = myId;
        txPkt.seq     = (uint16_t)(++seq);
        PeerEntry al[MAX_PEERS];
        uint8_t an = peerSnapshot(al, true);
        if (an == 0) {
          // 还没有在线对端：直接丢弃这一帧。不发广播（避免触发路由器的广播抑制），
          // 也不记为发送失败，否则会误触发 UDP 重建。
        } else {
          bool sent = false;
          for (uint8_t i = 0; i < an; i++) {
            if (udp.beginPacket(al[i].ip, AUDIO_PORT)) {
              udp.write((uint8_t *)&txPkt, sizeof(txPkt));
              if (udp.endPacket() != 0) sent = true;
            }
          }
          if (sent) {
            txPktCount++;       // 只统计真正发送成功的音频帧
            txFailStreak = 0;
          } else {
            txFailCount++;
            if (txFailStreak < 255) txFailStreak++;
          }
        }
      }
    } else {
      vTaskDelay(pdMS_TO_TICKS(2));
    }
    // #region debug-point E:net-loop-end
    uint32_t dbgNetLoopMs = millis() - dbgNetLoopStart;
    if (dbgNetLoopMs > dbgNetLoopMaxMs) dbgNetLoopMaxMs = dbgNetLoopMs;
    // #endregion
  }
}

/* ========================= 配网页面 ========================= */

const char *htmlConfig = R"HTML(
<!DOCTYPE html>
<html lang="zh-CN">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<meta http-equiv="Cache-Control" content="no-cache, no-store, must-revalidate">
<title>局域网对讲机配网控制台</title>
<style>
:root{--c-bg:#F4F6FA;--c-panel:#FFFFFF;--c-line:#E3E7EE;--c-line-strong:#CDD4E0;--c-text-1:#18202F;--c-text-2:#5B6577;--c-text-3:#929CAD;--c-primary-900:#B30008;--c-primary-800:#96000A;--c-primary-600:#E01B1B;--c-primary-tint-05:#FDF2F2;--c-primary-border:#F6D5D5;--c-success:#0F766E;--c-error:#BE123C;--c-fill-soft:#F5F7FA;--c-fill-soft-2:#EAEDF3;--g1-bar:linear-gradient(90deg,#B30008 0%,#E01B1B 100%);--r-card:14px;--r-btn:7px;--r-ctl:8px;--ease:cubic-bezier(.2,.8,.2,1)}
*{box-sizing:border-box;margin:0;padding:0;font-family:"Microsoft YaHei","PingFang SC",system-ui,sans-serif}
body{background:radial-gradient(900px 420px at 12% -8%,rgba(225,29,72,.10),transparent 60%),radial-gradient(760px 380px at 92% 4%,rgba(15,118,110,.10),transparent 62%),var(--c-bg);background-attachment:fixed;min-height:100vh;padding:18px 14px 40px;color:var(--c-text-2)}
.card{max-width:460px;margin:0 auto;background:var(--c-panel);border:1px solid var(--c-line);border-radius:var(--r-card);box-shadow:0 2px 6px rgba(20,28,44,.04);overflow:hidden}
.card-bar{height:4px;background:var(--g1-bar);opacity:.92}
.card-bd{padding:22px 22px 24px}
h2{font-size:20px;font-weight:700;color:var(--c-text-1);text-align:center;letter-spacing:.2px;margin-bottom:4px}
.sub{text-align:center;font-size:12px;color:var(--c-text-3);margin-bottom:18px;line-height:1.7}
.field{margin-bottom:14px}
.field-lb{display:block;margin-bottom:6px;color:var(--c-text-2);font-size:13px;font-weight:600}
.field-lb .tip{color:var(--c-text-3);font-weight:400;font-size:11px;margin-left:6px}
input,select{width:100%;height:38px;padding:0 12px;border:1px solid var(--c-line);border-radius:var(--r-ctl);background:#fff;font-size:14px;color:var(--c-text-1);transition:border-color .2s var(--ease),box-shadow .2s var(--ease)}
input::placeholder{color:var(--c-text-3)}
input:hover,select:hover{border-color:var(--c-line-strong)}
input:focus,select:focus{outline:none;border-color:var(--c-primary-900);box-shadow:0 0 0 3px rgba(224,27,27,.14)}
.btn{display:inline-flex;align-items:center;justify-content:center;gap:8px;height:40px;width:100%;padding:0 16px;border:1px solid transparent;border-radius:var(--r-btn);font-family:inherit;font-size:14px;font-weight:600;color:#fff;background:var(--c-primary-900);cursor:pointer;transition:background .2s var(--ease),box-shadow .2s var(--ease),transform .2s var(--ease)}
.btn:hover{background:var(--c-primary-600);box-shadow:0 4px 12px rgba(179,0,8,.28);transform:translateY(-1px)}
.btn:active{background:var(--c-primary-800);transform:translateY(0)}
.btn:disabled{background:var(--c-fill-soft-2);color:var(--c-text-3);border-color:var(--c-line);box-shadow:none;cursor:not-allowed;transform:none}
.btn--danger{background:var(--c-error)}
.btn--danger:hover{box-shadow:0 4px 12px rgba(190,18,60,.26)}
.btn--blue{background:#4C8DF6}
.btn--blue:hover:enabled{background:#3D7DE0;box-shadow:0 4px 12px rgba(76,141,246,.28)}
.btn--blue:active:enabled{background:#3A72CE;transform:translateY(0)}
.btn--sky{background:#38BDF8}
.btn--sky:hover:enabled{background:#0EA5E9;box-shadow:0 4px 12px rgba(56,189,248,.32)}
.btn--sky:active:enabled{background:#0284C7;transform:translateY(0)}
.foot{text-align:center;margin-top:18px;color:var(--c-text-3);font-size:12px}
.scan-box{margin-bottom:14px;border:1px dashed var(--c-line-strong);border-radius:10px;padding:10px;background:var(--c-fill-soft)}
.scan-list{max-height:170px;overflow-y:auto;margin-top:8px;display:flex;flex-direction:column;gap:4px}
.scan-item{display:flex;align-items:center;gap:8px;padding:7px 10px;background:#fff;border:1px solid var(--c-line);border-radius:8px;cursor:pointer;font-size:13px;transition:background .16s,border-color .16s}
.scan-item:hover{background:var(--c-primary-tint-05);border-color:var(--c-primary-border)}
.scan-item .ssid{flex:1;color:var(--c-text-1);font-weight:600;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}
.scan-item .rssi{font-size:11px;color:var(--c-text-3);font-variant-numeric:tabular-nums}
.scan-item .lock{font-size:11px;color:var(--c-text-3)}
.scan-empty{text-align:center;font-size:12px;color:var(--c-text-3);padding:10px 0}
.btn--sm{height:32px;font-size:13px}
.hint{margin:0 0 16px;padding:10px 12px;border-radius:10px;background:var(--c-primary-tint-05);border:1px solid var(--c-primary-border);color:var(--c-text-2);font-size:12px;line-height:1.75}
.hint b{color:var(--c-primary-900)}
</style>
</head>
<body>
<div class="card">
  <div class="card-bar"></div>
  <div class="card-bd">
    <h2>局域网IP对讲机配网</h2>
    <div class="sub">短按 <b>KEY1</b>：连续发送 6 秒，到点自动停，再按一次重新计时；长按 <b>KEY1</b> 五秒：进入配网；长按 <b>KEY1</b> 十秒：恢复出厂设置并重启（WiFi、频道、本机编号、对端表全部清除）。<br>按住 <b>KEY2</b>：说话，松开立即停止；同时按住 <b>KEY1+KEY2</b>：蓝牙配对。<br>LED状态：慢闪=配网/未联网，常亮=联网成功/待机，快闪=正在发送/正在接收/蓝牙配对。</div>
    <div class="scan-box">
      <button class="btn btn--sm" id="scanBtn" onclick="doScan()">扫描附近 WiFi</button>
      <div class="scan-list" id="scanList"><div class="scan-empty">点击上方按钮扫描，点击列表项可自动填入</div></div>
    </div>
    <div class="field">
      <label class="field-lb">对讲频道<span class="tip">对讲频道1-9可选，同一个频道下最多6个板子可以互通</span></label>
      <select id="chInput">
        <option value="1">频道 1</option>
        <option value="2">频道 2</option>
        <option value="3">频道 3</option>
        <option value="4">频道 4</option>
        <option value="5">频道 5</option>
        <option value="6">频道 6</option>
        <option value="7">频道 7</option>
        <option value="8">频道 8</option>
        <option value="9">频道 9</option>
      </select>
    </div>
    <div class="field">
      <label class="field-lb">本机编号<span class="tip">首次开机随机生成并保存，用来区分是哪块板在说话</span></label>
      <input type="text" id="idText" readonly>
    </div>
    <div class="field">
      <label class="field-lb">WiFi 名称</label>
      <input type="text" id="ssidInput" placeholder="请输入或从上方扫描选择">
    </div>
    <div class="field">
      <label class="field-lb">WiFi 密码</label>
      <input type="text" id="pwdInput" placeholder="请输入 WiFi 密码">
    </div>
    <div class="field">
      <label class="field-lb">连接失败重试次数<span class="tip">0 = 永不放弃，一直重连（推荐）；1~20 = 失败 N 次后开放热点兜底</span></label>
      <input type="number" id="retryInput" min="0" max="20" value="0">
    </div>
    <button class="btn btn--blue" id="saveBtn" disabled>保存并重启</button>
    <button class="btn btn--danger" id="exitBtn" style="margin-top:10px">退出配网模式</button>
    <button class="btn btn--sky" id="peerBtn" style="margin-top:10px">对端配置（备用）</button>
    <div class="foot">Mtools.taobao.com</div>
  </div>
</div>
<script>
const saveBtn=document.getElementById('saveBtn');
const MASK='********';
let hasPwd=false;
function maskSaved(id){const el=document.getElementById(id);el.value=MASK;el.dataset.masked='1';}
function bindMasked(id){
  const el=document.getElementById(id);
  el.addEventListener('focus',function(){if(el.dataset.masked==='1'){el.value='';el.dataset.masked='';}});
  el.addEventListener('input',function(){if(el.dataset.masked==='1')el.dataset.masked='';});
}
bindMasked('pwdInput');
function fieldVal(id){const el=document.getElementById(id);return el.dataset.masked==='1'?'':el.value;}
function checkInput(){
  const ssid=document.getElementById('ssidInput').value.trim();
  const pwd=fieldVal('pwdInput').trim();
  // 已存密码显示星号时允许直接保存，后端收到空值会保留原密码
  saveBtn.disabled=!(ssid&&(pwd||hasPwd));
}
['ssidInput','pwdInput'].forEach(id=>document.getElementById(id).addEventListener('input',checkInput));
async function loadCfg(){
  try{
    const res=await fetch('/getconfig');
    const cfg=await res.json();
    document.getElementById('chInput').value=(cfg.channel!==undefined)?cfg.channel:1;
    document.getElementById('idText').value=cfg.id||'';
    document.getElementById('ssidInput').value=cfg.ssid||'';
    document.getElementById('retryInput').value=(cfg.wifiRetry!==undefined)?cfg.wifiRetry:0;
    hasPwd=!!cfg.hasPwd;
    if(hasPwd)maskSaved('pwdInput');
  }catch(e){}
  checkInput();
}
function doScan(){
  const btn=document.getElementById('scanBtn');
  const list=document.getElementById('scanList');
  btn.disabled=true;btn.textContent='扫描中…';
  list.innerHTML='<div class="scan-empty">正在扫描，请稍候…</div>';
  fetch('/scan').then(r=>r.json()).then(s=>{
    if(!s.ok){btn.disabled=false;btn.textContent='扫描附近 WiFi';list.innerHTML='<div class="scan-empty">'+(s.msg||'扫描不可用')+'</div>';return;}
    let tries=0;
    const timer=setInterval(()=>{
      tries++;
      fetch('/scanresult').then(r=>r.json()).then(d=>{
        if(d.ready){
          clearInterval(timer);btn.disabled=false;btn.textContent='重新扫描';
          if(d.count===0){list.innerHTML='<div class="scan-empty">未扫描到 WiFi，请手动输入</div>';return;}
          list.innerHTML='';
          for(let i=0;i<d.list.length;i++){
            const it=d.list[i];
            const div=document.createElement('div');
            div.className='scan-item';
            div.innerHTML='<span class="ssid"></span><span class="rssi">'+it.rssi+'dBm</span><span class="lock">'+(it.enc?'加密':'')+'</span>';
            div.querySelector('.ssid').textContent=it.ssid||'(隐藏网络)';
            div.onclick=()=>{document.getElementById('ssidInput').value=it.ssid;checkInput();};
            list.appendChild(div);
          }
        }else if(tries>=30){
          clearInterval(timer);btn.disabled=false;btn.textContent='重新扫描';
          list.innerHTML='<div class="scan-empty">扫描超时，请重试</div>';
        }
      }).catch(()=>{clearInterval(timer);btn.disabled=false;btn.textContent='重新扫描';});
    },600);
  }).catch(()=>{btn.disabled=false;btn.textContent='扫描附近 WiFi';list.innerHTML='<div class="scan-empty">扫描请求失败</div>';});
}
saveBtn.onclick=()=>{
  const xhr=new XMLHttpRequest();
  const params='channel='+encodeURIComponent(document.getElementById('chInput').value)+
    '&ssid='+encodeURIComponent(document.getElementById('ssidInput').value)+
    '&pwd='+encodeURIComponent(fieldVal('pwdInput'))+
    '&wifiRetry='+encodeURIComponent(document.getElementById('retryInput').value);
  xhr.open('POST','/save',true);
  xhr.setRequestHeader('Content-Type','application/x-www-form-urlencoded');
  xhr.onload=function(){
    try{
      const ret=JSON.parse(xhr.responseText);
      if(ret.ok){alert('已保存，设备重启');}
      else{alert(ret.msg||'保存失败');}
    }catch(e){alert('保存失败');}
  };
  xhr.send(params);
};
document.getElementById('exitBtn').onclick=()=>{
  fetch('/exitap').then(()=>{alert('退出配网，尝试连接已保存 WiFi');});
};
document.getElementById('peerBtn').onclick=()=>{location.href='/peers';};
loadCfg();
</script>
</body>
</html>
)HTML";

/* ========================= 对端配置页（蓝牙配对与手动备用方案） ========================= */
const char *htmlPeers = R"HTML(
<!DOCTYPE html>
<html lang="zh-CN">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<meta http-equiv="Cache-Control" content="no-cache, no-store, must-revalidate">
<title>对端配置 - 局域网IP对讲机</title>
<style>
:root{--c-bg:#F4F6FA;--c-panel:#FFFFFF;--c-line:#E3E7EE;--c-text-1:#18202F;--c-text-2:#5B6577;--c-text-3:#929CAD;--c-red:#B30008;--c-ok:#0F766E;--c-err:#BE123C;--r:14px}
*{box-sizing:border-box;margin:0;padding:0;font-family:"Microsoft YaHei","PingFang SC",system-ui,sans-serif}
body{background:var(--c-bg);min-height:100vh;padding:18px 14px 40px;color:var(--c-text-2)}
.card{max-width:460px;margin:0 auto;background:var(--c-panel);border:1px solid var(--c-line);border-radius:var(--r);overflow:hidden;box-shadow:0 2px 6px rgba(20,28,44,.04)}
.bar{height:4px;background:linear-gradient(90deg,#B30008,#E01B1B)}
.bd{padding:20px}
h2{font-size:19px;color:var(--c-text-1);text-align:center;margin-bottom:14px}
.row{display:flex;justify-content:space-between;align-items:center;font-size:13px;padding:9px 12px;border:1px solid var(--c-line);border-radius:8px;margin-bottom:8px;background:#fff}
.row b{color:var(--c-text-1);font-variant-numeric:tabular-nums}
.off{color:var(--c-text-3)}
.hint{padding:11px 12px;border-radius:10px;background:#FDF2F2;border:1px solid #F6D5D5;font-size:12px;line-height:1.85;color:var(--c-text-2);margin-bottom:14px}
.hint b{color:var(--c-red)}
.hint b.blue{color:#4C8DF6}
.manual-add{color:#4C8DF6;font-weight:700;text-align:center}
.sec{font-size:13px;font-weight:700;color:var(--c-text-1);margin:16px 0 8px}
.btn{display:flex;align-items:center;justify-content:center;height:40px;width:100%;border:1px solid transparent;border-radius:7px;font-size:14px;font-weight:600;color:#fff;background:#4C8DF6;cursor:pointer;margin-top:10px}
.add{background:#fff;border:1px solid var(--c-line);border-radius:6px;color:#4C8DF6;font-size:12px;font-weight:600;padding:5px 12px;cursor:pointer}
.add:hover{border-color:#4C8DF6}
.peer-row{justify-content:flex-start}
.peer-detail{margin-left:34px;line-height:1.55}
.peer-row .add{margin-left:auto}
.empty{font-size:12px;color:var(--c-text-3);padding:6px 2px}
.foot{text-align:center;margin-top:16px;color:var(--c-text-3);font-size:12px}
</style>
</head>
<body>
<div class="card"><div class="bar"></div><div class="bd">
<h2>对端配置（备用）</h2>
<div class="hint">
<b>蓝牙配对方法</b>：60秒内分别按下两块板子的 <b class="blue">KEY1 + KEY2</b> 组合键，LED 快闪表示正在配对，配好的设备自动出现在下面，配一次永久记住。
<div class="manual-add">配对时各板子距离太远才需要手动添加</div>
<b>MAC 必须填</b>：填了才会把 IP 和 MAC 绑定写死，和按双键蓝牙配对的效果完全一样；留空等于没配。<br>
<b>两台板都要填对端</b>（A 里填 B，B 里也要填 A），只填一边只能单向通。<br>
<b>建议在路由器里把它绑定为固定 IP</b>，否则对端重启换 IP 后会失联，得重新配对。
</div>
<div class="row"><span>本机 IP</span><b id="myIp">-</b></div>
<div class="row"><span>本机 MAC</span><b id="myMac">-</b></div>
<div class="row"><span>本机编号 / 频道</span><b id="myId">-</b></div>
<div class="sec">同频道的其他设备</div>
<div id="slotList"><div class="empty">读取中…</div></div>
<button class="btn" onclick="location.href='/'">返回配网页面</button>
<div class="foot">Mtools.taobao.com</div>
</div></div>
<script>
const esc = s => String(s).replace(/[&<>"']/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
const nameOf = x => (x.id && x.id !== '0000') ? x.id : '编号未知';
const loadPeersPage = async () => {
  try{
    const d = await (await fetch('/peerdata')).json();
    document.getElementById('myIp').textContent = d.ip || '-';
    document.getElementById('myMac').textContent = d.mymac || '-';
    document.getElementById('myId').textContent = (d.id || '-') + ' / CH' + (d.ch || 1);
    const ps = (d.peers || []).slice(0, 5);
    let html = '';
    for (let i = 0; i < 5; i++) {
      const n = (i + 1) + '#';
      if (i < ps.length) {
        const x = ps[i];
        const mt = '<br><span class="off">MAC · ' + (x.mac ? esc(x.mac) : '未填') + '</span>';
        html += '<div class="row peer-row"><b>' + n + '</b><span class="peer-detail">' + esc(nameOf(x)) + ' · ' + esc(x.ip) + mt + '</span>' +
                '<button class="add" data-ip="' + esc(x.ip) + '" data-mac="' + esc(x.mac || '') + '">修改</button></div>';
      } else {
        html += '<div class="row"><span><b>' + n + '</b> <span class="off">未添加</span></span>' +
                '<button class="add">添加</button></div>';
      }
    }
    document.getElementById('slotList').innerHTML = html;
    document.querySelectorAll('.add').forEach(b => {
      const ip = b.getAttribute('data-ip');
      const mac = b.getAttribute('data-mac') || '';
      b.onclick = ip ? (() => doEdit(ip, mac)) : (() => doAdd());
    });
  }catch(e){}
};
const doAdd = async () => {
  let ip = prompt('第 1 步：输入对端对讲机的 IP\n（在对端那块板的本页面上看「本机 IP」，也可以去路由器设备列表里查）');
  if (!ip) return;
  ip = ip.trim();
  if (!ip) return;
  let mac = prompt('第 2 步：输入对端对讲机的 MAC（必须填）\n　　　格式 A0:B1:C2:D3:E4:F5', '');
  if (mac === null) return;
  mac = mac.trim();
  const r = await (await fetch('/peeradd?ip=' + encodeURIComponent(ip) + '&mac=' + encodeURIComponent(mac),
                              {method:'POST'})).json();
  if (!r.ok) { alert(r.msg || '添加失败'); return; }
  loadPeersPage();
};
const doEdit = async (oldIp, oldMac) => {
  let ip = prompt('修改对端 IP（原来的 ' + oldIp + '）', oldIp);
  if (ip === null) return;
  ip = ip.trim();
  if (!ip) return;
  let mac = prompt('修改对端 MAC（原来的 ' + (oldMac || '未填') + '）\n格式 A0:B1:C2:D3:E4:F5，不能留空（留空等于没配）\n在对端板的本页面上看「本机 MAC」那一行', oldMac || '');
  if (mac === null) return;
  mac = mac.trim();
  if (ip === oldIp && mac === oldMac) return;
  const r = await (await fetch('/peerset?old=' + encodeURIComponent(oldIp) + '&new=' + encodeURIComponent(ip) +
                              '&mac=' + encodeURIComponent(mac), {method:'POST'})).json();
  if (!r.ok) { alert(r.msg || '修改失败'); return; }
  loadPeersPage();
};
loadPeersPage();
setInterval(loadPeersPage, 3000);
</script>
</body>
</html>
)HTML";

/* ========================= 配网存储 ========================= */

// 由 WiFi MAC 派生的稳定 ID（FNV-1a 折叠成 16 位）。
// esp_read_mac 直接读 eFuse，不需要先初始化 WiFi，开机早期（loadConfig）就能调用。
static uint16_t idFromMac()
{
  uint8_t mac[6] = {0};
  if (esp_read_mac(mac, ESP_MAC_WIFI_STA) != ESP_OK) {
    uint64_t e = ESP.getEfuseMac();
    for (int i = 0; i < 6; i++) mac[i] = (uint8_t)(e >> (8 * (5 - i)));
  }
  uint32_t h = 2166136261UL;
  for (int i = 0; i < 6; i++) { h ^= mac[i]; h *= 16777619UL; }
  uint16_t v = (uint16_t)(h ^ (h >> 16));
  return v ? v : 1;
}

void loadConfig()
{
  channel = prefs.getUChar("ch", 1);
  if (channel < 1 || channel > 9) channel = 1;
  cfgSSID = prefs.getString("ssid", "");
  cfgPWD  = prefs.getString("pwd", "");
  cfgWifiRetry = prefs.getUChar("retry", 0);
  if (cfgWifiRetry > 20) cfgWifiRetry = 20;
  // v2.8：旧版本默认是 3，重试用尽会永久停在配网模式（断电/重启路由器后失联）。
  // 升级后一次性改为 0 = 永不放弃重连；之后再改就按用户保存的值走。
  if (!prefs.getBool("retryMigrated", false)) {
    cfgWifiRetry = 0;
    prefs.putUChar("retry", cfgWifiRetry);
    prefs.putBool("retryMigrated", true);
  }
  // 本机 ID：优先用 Flash 里存的值；Flash 里没有（首次开机、NVS 损坏/被清）时按 WiFi MAC 派生。
  // 原来这里用 esp_random()，有两个坑：①它在 WiFi/蓝牙初始化之前调用，早期随机源很弱，
  // 同批板子有拿到相同值的风险；②NVS 一丢编号就换成新的，对端表里按编号记的条目全部对不上。
  // MAC 是烧在 eFuse 里的、永远不变，所以断电、掉配置、NVS 损坏后本机 ID 依然一样。
  myId = prefs.getUShort("myid", 0);
  if (myId == 0) {
    myId = idFromMac();
    prefs.putUShort("myid", myId);
    Serial.printf("生成新本机ID %04X（由 MAC 派生，之后不会再变）\n", (unsigned)myId);
  }
  Serial.printf("配置：频道=%u 本机ID=%04X ssid=%s retry=%u\n",
                channel, (unsigned)myId, cfgSSID.c_str(), cfgWifiRetry);
  lastStaIp = prefs.getUInt("lastip", 0);
  loadPeers();   // 上次学到的对端 IP，重启后直接单播
}

void saveConfig()
{
  prefs.putUChar("ch", channel);
  prefs.putString("ssid", cfgSSID);
  prefs.putString("pwd", cfgPWD);
  prefs.putUChar("retry", cfgWifiRetry);
}

/* ========================= Web 处理 ========================= */

void sendNoCache(const String &type, const String &body)
{
  webServer.sendHeader("Cache-Control", "no-cache, no-store, must-revalidate");
  webServer.sendHeader("Pragma", "no-cache");
  webServer.sendHeader("Expires", "0");
  webServer.send(200, type, body);
}

// 直接从 Flash 发送大页面（配网页/对端页），不复制到堆上。
// 原版 ESP32 没有 PSRAM，蓝牙常驻后堆紧张：webServer.send 会先把整个页面（~11KB）
// 复制成 String，连续内存分配失败时响应体为空 → 浏览器白屏。send_P 只读 Flash，不占堆。
void sendNoCache_P(const char *type, const char *body)
{
  webServer.sendHeader("Cache-Control", "no-cache, no-store, must-revalidate");
  webServer.sendHeader("Pragma", "no-cache");
  webServer.sendHeader("Expires", "0");
  webServer.send_P(200, type, body);
}

String jsonEscape(const String &s)
{
  String out;
  out.reserve(s.length() + 8);
  for (size_t i = 0; i < s.length(); i++) {
    char c = s[i];
    if (c == '"' || c == '\\') { out += '\\'; out += c; }
    else if (c == '\n') out += "\\n";
    else if (c == '\r') out += "\\r";
    else if (c == '\t') out += "\\t";
    else out += c;
  }
  return out;
}

void handleRoot()
{
  Serial.printf("提供配网页：空闲堆 %u 字节\n", (unsigned)ESP.getFreeHeap());
  sendNoCache_P("text/html", htmlConfig);
}

void handleGetConfig()
{
  String out = "{\"channel\":" + String(channel);
  out += ",\"id\":\"" + String(myId, HEX) + "\"";
  out += ",\"ssid\":\"" + jsonEscape(cfgSSID) + "\"";
  out += ",\"wifiRetry\":" + String(cfgWifiRetry);
  out += ",\"hasPwd\":";
  out += (cfgPWD.length() > 0) ? "true" : "false";
  out += "}";
  sendNoCache("application/json", out);
}

void handleSave()
{
  String chStr = webServer.arg("channel");
  String ssid = webServer.arg("ssid");
  String pwd = webServer.arg("pwd");
  String retryStr = webServer.arg("wifiRetry");

  int ch = chStr.toInt();
  if (ch < 1 || ch > 9) {
    webServer.send(200, "application/json", "{\"ok\":false,\"msg\":\"频道号只能是 1~9\"}");
    return;
  }
  ssid.trim();
  if (ssid.length() == 0) {
    webServer.send(200, "application/json", "{\"ok\":false,\"msg\":\"WiFi 名称不能为空\"}");
    return;
  }
  if (pwd == "********") pwd = "";   // 前端星号占位，不覆盖真实密码

  int retry = retryStr.toInt();
  if (retry < 0) retry = 0;
  if (retry > 20) retry = 20;

  channel = (uint8_t)ch;
  cfgSSID = ssid;
  if (pwd.length() > 0) cfgPWD = pwd;   // 空值保留原密码
  cfgWifiRetry = (uint8_t)retry;
  saveConfig();

  Serial.println("配网已保存，重启");
  webServer.send(200, "application/json", "{\"ok\":true}");
  delay(600);
  ESP.restart();
}

void handleExitAP()
{
  webServer.send(200, "text/plain", "ok");
  triggerSTA = true;
  staDelayTimer = millis();
}

void handleScan()
{
  if (!isAPMode) {
    webServer.send(200, "application/json", "{\"ok\":false,\"msg\":\"STA模式无需扫描\"}");
    return;
  }
  scanReady = false;
  scanCount = 0;
  scanRunning = false;
  WiFi.scanDelete();
  int16_t ret = WiFi.scanNetworks(true, true);   // 异步扫描，不阻塞
  scanRunning = (ret == WIFI_SCAN_RUNNING);
  webServer.send(200, "application/json", scanRunning ? "{\"ok\":true}" : "{\"ok\":false}");
}

void handleScanResult()
{
  String out = "{\"ready\":";
  out += scanReady ? "true" : "false";
  out += ",\"count\":" + String(scanCount);
  out += ",\"list\":[";
  for (uint8_t i = 0; i < scanCount; i++) {
    if (i > 0) out += ",";
    out += "{\"ssid\":\"" + jsonEscape(scanSsids[i]) + "\"";
    out += ",\"rssi\":" + String(scanRssis[i]);
    out += ",\"enc\":";
    out += (scanEncs[i] != WIFI_AUTH_OPEN) ? "true" : "false";
    out += "}";
  }
  out += "]}";
  sendNoCache("application/json", out);
}

/* ---------------- 对端配置页 ---------------- */

void handlePeersPage()
{
  sendNoCache_P("text/html", htmlPeers);
}

void handlePeerData()
{
  PeerEntry snap[MAX_PEERS];
  uint8_t n = peerSnapshot(snap, false);
  char idbuf[8];
  snprintf(idbuf, sizeof(idbuf), "%04X", (unsigned)myId);

  // 本机 IP：配网模式/未联网时显示上次联网拿到的 IP，从没配过网就提示等待联网
  String myIpText;
  if (WiFi.status() == WL_CONNECTED && ipToU32(WiFi.localIP()) != 0) {
    myIpText = WiFi.localIP().toString();
  } else if (lastStaIp != 0) {
    myIpText = u32ToIp(lastStaIp).toString();
  } else {
    myIpText = "等待联网获取IP";
  }

  String peersJson = "";
  uint8_t cnt = 0;
  for (uint8_t i = 0; i < n && cnt < 5; i++) {
    char pid[8];
    snprintf(pid, sizeof(pid), "%04X", (unsigned)snap[i].id);
    bool hasMac = (snap[i].mac[0] | snap[i].mac[1] | snap[i].mac[2] |
                   snap[i].mac[3] | snap[i].mac[4] | snap[i].mac[5]) != 0;
    if (cnt++) peersJson += ",";
    peersJson += "{\"ip\":\"" + snap[i].ip.toString() + "\",\"id\":\"" + pid + "\"";
    peersJson += ",\"mac\":\"" + (hasMac ? macToString(snap[i].mac) : String("")) + "\"}";
  }

  String out = "{\"ok\":true,\"ip\":\"" + myIpText + "\"";
  out += ",\"id\":\"" + String(idbuf) + "\"";
  out += ",\"ch\":" + String(channel);
  uint8_t mymac[6] = {0};
  WiFi.macAddress(mymac);
  out += ",\"mymac\":\"" + macToString(mymac) + "\"";
  out += ",\"peers\":[" + peersJson + "]}";
  sendNoCache("application/json", out);
}

void handlePeerAdd()
{
  String ip = webServer.arg("ip");
  String mac = webServer.arg("mac");
  ip.trim();
  mac.trim();
  String err;
  bool ok = addManualPeer(ip, mac, err);
  if (ok) {
    webServer.send(200, "application/json", "{\"ok\":true}");
  } else {
    webServer.send(200, "application/json",
                   "{\"ok\":false,\"msg\":\"" + jsonEscape(err) + "\"}");
  }
}

void handlePeerDel()
{
  String ip = webServer.arg("ip");
  ip.trim();
  removeManualPeer(ip);
  webServer.send(200, "application/json", "{\"ok\":true}");
}

void handlePeerSet()
{
  String oldIp = webServer.arg("old");
  String newIp = webServer.arg("new");
  String mac = webServer.arg("mac");
  oldIp.trim();
  newIp.trim();
  mac.trim();
  String err;
  bool ok = setPeerIp(oldIp, newIp, mac, err);
  if (ok) {
    webServer.send(200, "application/json", "{\"ok\":true}");
  } else {
    webServer.send(200, "application/json",
                   "{\"ok\":false,\"msg\":\"" + jsonEscape(err) + "\"}");
  }
}

void handleNotFound()
{
  if (isAPMode) {
    webServer.sendHeader("Location", String("http://") + WiFi.softAPIP().toString(), true);
    webServer.sendHeader("Connection", "close");
    webServer.sendHeader("Cache-Control", "no-cache");
    webServer.send(302, "text/plain", "");
    webServer.client().stop();
  } else {
    webServer.send(404, "text/plain", "Not Found");
  }
}

void registerWebRoutes()
{
  webServer.on("/", handleRoot);
  webServer.on("/getconfig", handleGetConfig);
  webServer.on("/exitap", handleExitAP);
  webServer.on("/save", HTTP_POST, handleSave);
  webServer.on("/scan", handleScan);
  webServer.on("/scanresult", handleScanResult);
  webServer.on("/peers", handlePeersPage);
  webServer.on("/peerdata", handlePeerData);
  webServer.on("/peeradd", HTTP_POST, handlePeerAdd);
  webServer.on("/peerset", HTTP_POST, handlePeerSet);
  webServer.on("/peerdel", HTTP_POST, handlePeerDel);
  webServer.onNotFound(handleNotFound);
}

void stopNetworkServices()
{
  webServer.stop();
  dnsServer.stop();
}

/* ========================= WiFi 连接与模式切换 ========================= */

void flashLedQuick()
{
  for (int i = 0; i < 8; i++) {
    digitalWrite(PIN_LED, LED_ON); delay(80);
    digitalWrite(PIN_LED, LED_OFF); delay(80);
  }
}

void processScan()
{
  if (!scanRunning) return;
  int16_t done = WiFi.scanComplete();
  if (done == WIFI_SCAN_RUNNING) return;
  if (done > 0) {
    scanCount = (uint8_t)(done > MAX_SCAN ? MAX_SCAN : done);
    for (uint8_t i = 0; i < scanCount; i++) {
      scanSsids[i] = WiFi.SSID(i);
      scanRssis[i] = WiFi.RSSI(i);
      scanEncs[i]  = WiFi.encryptionType(i);
    }
    scanReady = true;
    Serial.printf("扫描完成，共 %u 个\n", scanCount);
  } else {
    scanCount = 0;
    scanReady = true;
    Serial.println("扫描完成，无结果");
  }
  scanRunning = false;
  WiFi.scanDelete();
}

void startAudioNet()
{
  netReady = false;
  delay(80);            // 等网络任务离开 socket
  udp.stop();
  if (udp.begin(AUDIO_PORT)) {
    netReady = true;
    Serial.printf("UDP 就绪，频道 %u，本机 ID %04X\n", channel, myId);
  } else {
    Serial.println("UDP 打开失败");
  }
}

void onPingEnd(esp_ping_handle_t hdl, void *args)
{
  (void)hdl;
  (void)args;
  pingFinished = true;
}

// 单次 Ping 默认网关，验证不只是拿到 IP，而是真的能经过当前 AP 收发数据
bool probeGateway()
{
  if (WiFi.status() != WL_CONNECTED) return false;
  // 堆太低时 esp_ping 内部建任务会失败，进而触发 FreeRTOS malloc 失败钩子 → abort() 重启。
  // 这里宁可跳过探测、按“已连上即链路可用”处理，也不能让板子崩溃。
  if (ESP.getFreeHeap() < 36000) {
    Serial.printf("空闲堆 %u 过低，跳过网关 ping（按链路可用处理）\n", (unsigned)ESP.getFreeHeap());
    return true;
  }
  WiFi.setSleep(false);  // 探测前先关闭省电，避免首包被 DTIM 缓存而误判
  uint32_t gateway = (uint32_t)WiFi.gatewayIP();
  if (gateway == 0 || gateway == 0xFFFFFFFF) return false;

  esp_ping_config_t config = ESP_PING_DEFAULT_CONFIG();
  config.count = 1;
  config.interval_ms = 100;
  config.timeout_ms = 900;     // 放宽：无线首包要等 ARP/唤醒，太短会误判失败
  config.data_size = 16;
  config.target_addr.type = IPADDR_TYPE_V4;
  config.target_addr.u_addr.ip4.addr = gateway;

  pingFinished = false;
  esp_ping_callbacks_t callbacks = {};
  callbacks.on_ping_end = onPingEnd;
  esp_ping_handle_t ping = nullptr;
  if (esp_ping_new_session(&config, &callbacks, &ping) != ESP_OK) return false;
  if (esp_ping_start(ping) != ESP_OK) {
    esp_ping_delete_session(ping);
    return false;
  }

  uint32_t started = millis();
  while (!pingFinished && millis() - started < 1500) delay(5);
  uint32_t replies = 0;
  if (pingFinished) {
    esp_ping_get_profile(ping, ESP_PING_PROF_REPLY, &replies, sizeof(replies));
  } else {
    esp_ping_stop(ping);
  }
  esp_ping_delete_session(ping);
  return replies > 0;
}

// 连续探测 times 次，只要有一次通就认为链路可用（容忍单个 ICMP 丢包误判）
bool verifyGateway(uint8_t times)
{
  for (uint8_t i = 0; i < times; i++) {
    if (probeGateway()) return true;
    delay(150);
  }
  return false;
}

void onWifiConnected()
{
  wifiProbeFailCount = 0;
  wifiProbeTimer = millis();
  Serial.print("WiFi 已取得 IP：");
  Serial.println(WiFi.localIP());
  Serial.printf("SSID=%s BSSID=%s MAC=%s 网关=%s RSSI=%d\n",
                WiFi.SSID().c_str(), WiFi.BSSIDstr().c_str(), WiFi.macAddress().c_str(),
                WiFi.gatewayIP().toString().c_str(), (int)WiFi.RSSI());
  arpRefresh();            // ping 对端 IP，强制 lwIP 立刻发 ARP 请求
  sendGratuitousArp();     // 免费 ARP：告诉路由器「我在这个端口」，顺手纠正错乱的桥表项
  applyPairedArp();        // 配对记下的 MAC 直接写死静态 ARP，重启/重连后不用再配对
  // 记住这次拿到的 IP：配网模式（已断开路由器）时页面显示这个，而不是热点 192.168.4.1
  lastStaIp = ipToU32(WiFi.localIP());
  prefs.putUInt("lastip", lastStaIp);
  // 必须在真正连上之后设置：之前 setup 里那次会被 WiFi.mode()/begin() 重置，
  // 省电模式会让接收端按 DTIM 攒包，表现就是声音一阵一阵的
  WiFi.setSleep(false);
  WiFi.setTxPower(WIFI_POWER_19_5dBm);   // 发射功率拉满
  wifiFailCount = 0;
  wifiConnecting = false;
  stopNetworkServices();
  webServer.begin();
  startAudioNet();
}

void startAP()
{
  Serial.println("===== 进入配网模式 =====");
  netReady = false;
  wifiLinkVerified = false;
  wifiProbeFailCount = 0;
  delay(80);
  udp.stop();
  stopNetworkServices();
  flashLedQuick();

  WiFi.disconnect();
  WiFi.mode(WIFI_AP_STA);          // AP + STA，扫描 WiFi 需要 STA
  // 热点名后缀用本机编号，与本机 ID 保持一致，方便对照串口日志
  char idbuf[8];
  sprintf(idbuf, "%04X", (unsigned)myId);
  apSSID = "ESP32-Intercom-" + String(idbuf);
  bool ok = WiFi.softAP(apSSID.c_str());
  if (!ok) {
    Serial.println("softAP 启动失败，500ms 后重试");
    delay(500);
    ok = WiFi.softAP(apSSID.c_str());
  }
  Serial.print("softAP：");
  Serial.println(apSSID + (ok ? " 启动成功" : " 启动失败"));

  isAPMode = true;
  wifiConnecting = false;
  wifiFailCount = 0;
  stopPairing("进入配网");   // 配网时停止 BLE 广播/扫描，LED 恢复配网慢闪
  // 配网模式不能配对（startPairing 会拒绝 isAPMode），把蓝牙释放掉腾出约 70KB 堆，
  // 否则原版无 PSRAM 堆只剩 ~15KB，11KB 配网页发不出去 → 浏览器白屏。
  // 下次联网后按双键，startPairing 会自动重新初始化蓝牙并常驻。
  if (bleReady) {
    BLEDevice::deinit(true);
    bleReady = false;
    Serial.printf("配网模式已释放蓝牙（空闲堆 %u 字节）\n", (unsigned)ESP.getFreeHeap());
  }
  scanRunning = false;
  scanReady = false;
  scanCount = 0;

  Serial.print("AP IP：");
  Serial.println(WiFi.softAPIP());
  dnsServer.start(53, "*", WiFi.softAPIP());
  webServer.begin();
  WiFi.scanDelete();
}

bool connectWifiWithRetry()
{
  if (cfgSSID.length() == 0) {
    startAP();
    return false;
  }

  uint8_t attempt = 0;
  while (true) {
    // 连接过程中长按 KEY1 可急救进入配网（本板没有 IO0）
    if (digitalRead(PIN_KEY1) == LOW) {
      uint32_t hold = millis();
      while (digitalRead(PIN_KEY1) == LOW && millis() - hold < KEY1_CONFIG_HOLD_MS) delay(50);
      if (digitalRead(PIN_KEY1) == LOW) {
        Serial.println("长按 KEY1，强制进入配网");
        startAP();
        return false;
      }
    }

    attempt++;
    Serial.printf("WiFi 连接尝试 %u\n", attempt);
    stopNetworkServices();
    netReady = false;
    wifiLinkVerified = false;
    wifiProbeFailCount = 0;
    WiFi.disconnect();
    WiFi.mode(WIFI_OFF);       // 清掉上次启动残留的 STA/DHCP 状态
    delay(100);
    WiFi.mode(WIFI_STA);
    delay(50);
    isAPMode = false;
    WiFi.begin(cfgSSID.c_str(), cfgPWD.c_str());

    uint32_t t = millis();
    bool gotIp = false;
    while (millis() - t < WIFI_CONNECT_TIMEOUT) {
      if (WiFi.status() == WL_CONNECTED) {
        gotIp = true;
        break;
      }
      ledBlinkSlow();       // 连接过程中让指示灯闪，直观表示“还在连”
      delay(20);
    }

    if (gotIp) {
      // 拿到 IP 就先把 UDP / 网页跑起来，对讲不等 Ping 结果
      onWifiConnected();
      Serial.printf("校验网关 %s ...\n", WiFi.gatewayIP().toString().c_str());
      if (verifyGateway(3)) {
        wifiLinkVerified = true;
        Serial.println("网关链路可用");
      } else {
        // 不重连、不中断音频：只要能收到同伴包就说明链路正常
        Serial.println("网关暂时不可达：继续运行并监听 UDP，恢复后自动判定可用");
      }
      return true;
    }
    Serial.printf("连接超时，状态码=%d\n", (int)WiFi.status());

    if (cfgWifiRetry == 0) {
      delay(500);
      continue;
    }
    if (attempt >= cfgWifiRetry) {
      Serial.println("达到最大重试次数，进入配网");
      startAP();
      return false;
    }
    delay(500);
  }
}

void handleWifiRuntime()
{
  if (isAPMode) return;

  if (WiFi.status() == WL_CONNECTED) {
    wifiFailCount = 0;
    wifiConnecting = false;

    // 断线恢复后重新启动 Web 服务与 UDP；失败时隔 2 秒重试
    if (!netReady) {
      static uint32_t lastRecover = 0;
      if (millis() - lastRecover > 2000) {
        lastRecover = millis();
        onWifiConnected();
      }
    }

    // 收到同频道心跳/音频 = 收发链路确实在通，不需要再依赖 ICMP
    if (g_peerSeenMs && (millis() - g_peerSeenMs) < 6000) {
      if (!wifiLinkVerified) {
        wifiLinkVerified = true;
        wifiProbeFailCount = 0;
        Serial.println("收到同伴数据，链路正常");
      }
      return;
    }

    // 尚未确认过链路时用网关 Ping 确认；失败只影响指示灯，绝不断开 WiFi
    if (!wifiLinkVerified && millis() - wifiProbeTimer >= WIFI_PROBE_INTERVAL) {
      wifiProbeTimer = millis();
      if (verifyGateway(2)) {
        wifiLinkVerified = true;
        wifiProbeFailCount = 0;
        Serial.println("网关链路可用");
      } else if (wifiProbeFailCount < 255) {
        wifiProbeFailCount++;
        if (wifiProbeFailCount == 1 || wifiProbeFailCount % 10 == 0) {
          Serial.printf("网关暂不可达（第 %u 次），继续监听 UDP，不断开 WiFi\n", wifiProbeFailCount);
        }
      }
    }
    return;
  }

  netReady = false;   // 断网立即停止音频收发
  wifiLinkVerified = false;
  wifiProbeFailCount = 0;

  if (!wifiConnecting) {
    if (millis() - wifiReconnTimer > WIFI_RECONN_INTERVAL) {
      wifiConnecting = true;
      wifiConnectStart = millis();
      wifiProbeTimer = millis();
      wifiFailCount++;
      Serial.printf("WiFi 断开，重连尝试 %u\n", wifiFailCount);
      WiFi.disconnect();
      WiFi.begin(cfgSSID.c_str(), cfgPWD.c_str());
    }
    return;
  }

  if (millis() - wifiConnectStart > WIFI_CONNECT_TIMEOUT) {
    Serial.printf("重连超时，状态码=%d\n", (int)WiFi.status());
    wifiConnecting = false;
    wifiReconnTimer = millis();
    if (cfgWifiRetry > 0 && wifiFailCount >= cfgWifiRetry) {
      Serial.println("运行期重连耗尽，进入配网");
      startAP();
    }
  }
}

/* ========================= 按键与 LED ========================= */

// 12ms 去抖。KEY1：短按发送 6 秒（到点自动停），长按 5 秒进配网，长按 10 秒清数据；
// KEY2：按住说话，松开立即停。发送结束后清空尚未发出的音频帧。
void updatePtt()
{
  static bool k1Last = false, k1Stable = false, k1ConfigDone = false, k1ClearDone = false;
  static uint32_t k1ChangeAt = 0, k1PressAt = 0;
  static bool k2Last = false, k2Stable = false;
  static uint32_t k2ChangeAt = 0;

  bool k1 = (digitalRead(PIN_KEY1) == LOW);
  bool k2 = (digitalRead(PIN_KEY2) == LOW);
  uint32_t now = millis();

  if (k1 != k1Last) { k1Last = k1; k1ChangeAt = now; }
  if (k2 != k2Last) { k2Last = k2; k2ChangeAt = now; }

  // KEY1 稳定按下：开启 6 秒发送窗口；稳定松开：窗口自然到期，不做处理
  if (k1 != k1Stable && (now - k1ChangeAt) >= 12) {
    k1Stable = k1;
    if (k1Stable) {
      k1PressAt = now;
      k1ConfigDone = false;
      k1ClearDone = false;
      if (!isAPMode) g_k1TalkUntil = now + KEY1_TALK_MS;
      Serial.println("KEY1 按下");
    }
  }
  if (k2 != k2Stable && (now - k2ChangeAt) >= 12) {
    k2Stable = k2;
    Serial.println(k2Stable ? "KEY2 按住：发送" : "KEY2 松开：停止");
  }

  // KEY1+KEY2 同按 = 蓝牙配对：打开 60 秒 BLE 窗口，LED 快闪；
  // 期间屏蔽说话/配网/恢复出厂，两个键全部松开才允许再次触发。
  static bool bothActive = false;
  if (!bothActive && k1Stable && k2Stable) {
    bothActive = true;
    g_k1TalkUntil = 0;                 // 取消 KEY1 可能已开启的发送窗口
    startPairing();
  }
  if (bothActive && !k1Stable && !k2Stable) bothActive = false;

  // KEY1 长按 5 秒进入配网，同时取消本次发送窗口
  if (k1Stable && !bothActive && !k1ConfigDone && !isAPMode && (now - k1PressAt) >= KEY1_CONFIG_HOLD_MS) {
    k1ConfigDone = true;
    g_k1TalkUntil = 0;
    Serial.println("长按 KEY1 5 秒：进入配网（继续按住到 10 秒可恢复出厂设置）");
    startAP();
  }

  // KEY1 长按 10 秒恢复出厂：清除 WiFi/频道/重试次数/本机编号 + 对端表（含手动添加的 IP）
  if (k1Stable && !bothActive && !k1ClearDone && (now - k1PressAt) >= KEY1_CLEAR_HOLD_MS) {
    k1ClearDone = true;
    pttActive = false;
    if (txStream) xStreamBufferReset(txStream);
    Serial.println("长按 KEY1 10 秒：恢复出厂设置（WiFi、频道、本机编号、对端表全部清除）");
    clearAllPeers();     // 先清对端表（含手动 IP），再清 intercom 命名空间
    prefs.clear();
    flashLedQuick();
    ESP.restart();
  }

  bool userWant = !bothActive && (k2Stable || (!k1ConfigDone && (int32_t)(g_k1TalkUntil - now) > 0));
  if (isAPMode) userWant = false;

  // 半双工信令仲裁：别人正在说话（300ms 内有音频）时不发声，避免互相盖住
  bool busy = !isAPMode && (now - lastPeerAudioMs) < 300;
  static bool busyLogged = false;
  if (busy && !busyLogged) {
    busyLogged = true;
    Serial.println("信道忙：对方正在说话，本机让线");
  } else if (!busy) {
    busyLogged = false;
  }
  bool talk = userWant && !busy;

  if (talk != pttActive) {
    pttActive = talk;
    if (!talk) {
      if (txStream) xStreamBufferReset(txStream);   // 立即停止，不补发缓存
      Serial.println("发送结束");
    } else {
      Serial.println("开始发送");
    }
  }

  // 兜底：按键卡住/松开事件丢失时会一直静音收不到对方，持续 30 秒提示一次
  static uint32_t talkStartAt = 0;
  if (pttActive) {
    if (talkStartAt == 0) talkStartAt = now;
    if (now - talkStartAt > 30000) {
      talkStartAt = now;
      Serial.println("警告：已持续发送 30 秒，若未按住 KEY2 请检查按键是否卡住");
    }
  } else {
    talkStartAt = 0;
  }
}

// 未联网（含配网模式、开机连接中）：500ms 慢闪
static uint32_t ledBlinkTimer = 0;
static bool ledBlinkState = false;
void ledBlinkSlow()
{
  uint32_t now = millis();
  if (now - ledBlinkTimer >= 500) {
    ledBlinkTimer = now;
    ledBlinkState = !ledBlinkState;
    digitalWrite(PIN_LED, ledBlinkState ? LED_ON : LED_OFF);
  }
}

// 说话/收到语音时快闪（100ms），和慢闪共用状态，切换时不会卡在半亮
void ledBlinkFast()
{
  uint32_t now = millis();
  if (now - ledBlinkTimer >= 100) {
    ledBlinkTimer = now;
    ledBlinkState = !ledBlinkState;
    digitalWrite(PIN_LED, ledBlinkState ? LED_ON : LED_OFF);
  }
}

// 蓝牙配对：LED 快闪；未联网/配网：慢闪；收发语音：快闪；已联网待机：常亮
// 配对判断放在最前，不依赖屏幕提示也能明确看到 KEY1+KEY2 已触发。
void updateLed()
{
  if (pairingActive) {
    ledBlinkFast();
    return;
  }
  if (isAPMode || WiFi.status() != WL_CONNECTED || !wifiLinkVerified) {
    ledBlinkSlow();
    return;
  }
  if (pttActive || (millis() - lastRxMs) < 300) {
    ledBlinkFast();
    return;
  }
  digitalWrite(PIN_LED, LED_ON);
}

/* ========================= setup / loop ========================= */

void setup()
{
  // v1.50：给串口发送挂环形缓冲（1KB，省堆）。默认没有 TX 缓冲，Serial.printf 会按 115200
  // 波特率逐字节阻塞；每 10 秒摘要/每 5 秒状态打印会把负责收发语音的 netTask 卡住十几毫秒，
  // 通话时表现为时不时断一下。缓冲放在 begin() 之前才有效。
  Serial.setTxBufferSize(1024);
  Serial.begin(115200);
  delay(200);
  Serial.println("----------------------------------------");
  Serial.printf("ESP32 局域网对讲机 esp32Intercom %s\n", FW_VERSION);
  Serial.println("----------------------------------------");

  pinMode(PIN_KEY1, INPUT_PULLUP);
  pinMode(PIN_KEY2, INPUT_PULLUP);
  pinMode(PIN_LED, OUTPUT);
  digitalWrite(PIN_LED, LED_OFF);

  prefs.begin("intercom", false);
  loadConfig();

  // 蓝牙在开机就初始化好：此时堆最完整，几乎不会失败。
  // 原先要等第一次按双键才 init，堆已被音频缓冲/网页请求切碎，第二次按双键就可能
  // 初始化失败，表现为"按了双键没任何反应"。现在只初始化这一次，之后一直常驻。
  if (BLEDevice::init("IP-Intercom")) {
    bleReady = true;
    Serial.printf("蓝牙已初始化并常驻（空闲堆 %u 字节）\n", (unsigned)ESP.getFreeHeap());
  } else {
    Serial.printf("蓝牙开机初始化失败（空闲堆 %u 字节），按双键时会再试一次\n",
                  (unsigned)ESP.getFreeHeap());
  }

  txStream = xStreamBufferCreate(AUDIO_FRAME_BYTES * AUDIO_QUEUE_FRAMES, AUDIO_FRAME_BYTES);
  rxStream = xStreamBufferCreate(AUDIO_FRAME_BYTES * AUDIO_RX_FRAMES, AUDIO_FRAME_BYTES);
  if (!txStream || !rxStream) {
    Serial.println("音频队列创建失败");
  }

  micOk = initMic();
  spkOk = initSpk();
  Serial.printf("I2S 麦克风：%s，功放：%s\n", micOk ? "OK" : "失败", spkOk ? "OK" : "失败");

  if (txStream && rxStream) {
    xTaskCreatePinnedToCore(micTask,     "mic",  4096, nullptr, 4, nullptr, 0);
    xTaskCreatePinnedToCore(speakerTask, "spk",  4096, nullptr, 4, nullptr, 0);
    xTaskCreatePinnedToCore(netTask,     "net",  4096, nullptr, 3, nullptr, 0);
  }

  registerWebRoutes();

  WiFi.persistent(false);
  WiFi.setAutoReconnect(false);
  WiFi.setSleep(false);   // 关闭 WiFi 省电，避免组播/广播包被延后或漏收

  if (cfgSSID.length() > 0) {
    connectWifiWithRetry();
  } else {
    startAP();
  }
}

void loop()
{
  updatePtt();
  pairTick();     // 配对窗口到点自动停 BLE、应用静态 ARP 并保存对端

  if (triggerSTA) {
    if (millis() - staDelayTimer > 300) {
      triggerSTA = false;
      Serial.println("退出配网，切回 STA");
      connectWifiWithRetry();
    }
  }

  if (isAPMode) {
    processScan();
    dnsServer.processNextRequest();
    webServer.handleClient();
  } else {
    handleWifiRuntime();
    webServer.handleClient();
  }

  updateLed();

  // 每 5 秒打印一次链路状态；收/发后面的数字是这 5 秒内的包数（正常约 250）
  static uint32_t lastStat = 0;
  static uint32_t lastRxCount = 0, lastTxCount = 0;
  if (millis() - lastStat >= 5000) {
    uint32_t rxNow = rxPktCount, txNow = txPktCount;
    uint32_t peerAgo = g_peerSeenMs ? (millis() - g_peerSeenMs) / 1000 : 999;
    Serial.printf("状态：ch=%u id=%04X wifi=%d rssi=%d ptt=%d 收=%u 发=%u 失败=%u 重建=%u 丢=%u 缓冲=%u/%u\r\n",
                  channel, (unsigned)myId, (int)WiFi.status(), (int)WiFi.RSSI(),
                  pttActive ? 1 : 0, rxNow - lastRxCount, txNow - lastTxCount,
                  (unsigned)txFailCount, (unsigned)udpRebuildCount, (unsigned)rxGapCount,
                  (unsigned)txDropCount, (unsigned)rxDropCount);
    {
      PeerEntry pl[MAX_PEERS];
      uint8_t pn = peerSnapshot(pl, false);
      uint8_t fresh = 0;
      for (uint8_t i = 0; i < pn; i++) {
        if (pl[i].lastSeenMs && (millis() - pl[i].lastSeenMs) <= PEER_HOLD_MS) fresh++;
      }
      Serial.printf("对端：共 %u 个，在线 %u 个，最近 %us 前，说话方 %04X\r\n",
                    (unsigned)pn, (unsigned)fresh, (unsigned)peerAgo, (unsigned)lastSpeakerId);
      Serial.printf("本机：%s/%s\r\n",
                    WiFi.localIP().toString().c_str(), WiFi.subnetMask().toString().c_str());
      for (uint8_t i = 0; i < pn; i++) {
        Serial.printf("  #%u %04X %s 无包%lus\r\n", (unsigned)(i + 1), (unsigned)pl[i].id,
                      pl[i].ip.toString().c_str(),
                      pl[i].lastSeenMs ? (unsigned long)((millis() - pl[i].lastSeenMs) / 1000) : 999ul);
      }
    }
    if (peersDirty) {
      peersDirty = false;
      savePeers();   // 只在发现新对端时写 Flash，不阻塞网络任务
    }
    lastRxCount = rxNow;
    lastTxCount = txNow;
    lastStat = millis();
  }

  delay(2);
}
