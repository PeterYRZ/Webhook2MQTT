import json
import time
import requests
import random
from paho.mqtt import client as mqtt_client
import logging
import os
from datetime import datetime
import yaml

# --- 配置管理 ---
CONFIG_FILE = "config_send.yaml"
EXAMPLE_CONFIG_FILE = "config.example.yaml"

def create_example_config():
    """创建示例配置文件"""
    example_config = {
        "mqtt_broker": "你的EMQX_Serverless地址.mqttsnz.com",
        "mqtt_port": 1883,
        "mqtt_topic": "game/logs/bridge",
        "mqtt_user": "你的用户名",
        "mqtt_pass": "你的密码",
        "target_webhook_url": "http://127.0.0.1:8080/webhook",
        "client_id": "cloud-bridge-fixed-001",
        "use_tls": False,
        "ca_cert_path": "./server-ca.crt"
    }
    
    with open(EXAMPLE_CONFIG_FILE, 'w', encoding='utf-8') as f:
        yaml.dump(example_config, f, default_flow_style=False, allow_unicode=True)
    print(f"已创建示例配置文件: {EXAMPLE_CONFIG_FILE}")

def load_config():
    """加载配置文件，如果不存在则创建示例文件"""
    if not os.path.exists(CONFIG_FILE):
        print(f"配置文件 {CONFIG_FILE} 不存在，正在创建...")
        create_example_config()
        # 复制示例配置作为初始配置
        import shutil
        shutil.copy(EXAMPLE_CONFIG_FILE, CONFIG_FILE)
        print(f"已创建默认配置文件: {CONFIG_FILE}，请根据需要修改配置")
    
    with open(CONFIG_FILE, 'r', encoding='utf-8') as f:
        return yaml.safe_load(f)

# 加载配置
config = load_config()

# --- 配置日志 ---
# 创建logs目录
log_dir = "logs"
os.makedirs(log_dir, exist_ok=True)

# 生成带时间戳的日志文件名
timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
log_filename = os.path.join(log_dir, f"mqtt2webhook_{timestamp}.log")

# 配置日志记录器
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler(log_filename, encoding='utf-8'),
        logging.StreamHandler()  # 同时输出到控制台
    ]
)
logger = logging.getLogger(__name__)

# ================= 配置区域 =================
# 从配置文件读取配置
BROKER = config['mqtt_broker']
PORT = config['mqtt_port']
TOPIC = config['mqtt_topic']
USERNAME = config['mqtt_user']
PASSWORD = config['mqtt_pass']
TARGET_WEBHOOK_URL = config['target_webhook_url']
CLIENT_ID = config['client_id']
USE_TLS = config.get('use_tls', False)
CA_CERT_PATH = config.get('ca_cert_path', './server-ca.crt')
# ===========================================

def connect_mqtt() -> mqtt_client:
    def on_connect(client, userdata, flags, rc):
        if rc == 0:
            logger.info(f"✅ 成功连接到 MQTT Broker: {BROKER}")
            # 连接成功后立即订阅
            client.subscribe(TOPIC, qos=1)
            logger.info(f"📡 已订阅主题: {TOPIC}")
        else:
            logger.error(f"❌ 连接失败，返回码: {rc}")

    def on_disconnect(client, userdata, rc):
        logger.warning(f"⚠️ 与 Broker 断开连接 (Code: {rc})，将在 5 秒后尝试重连...")
        # 简单重连逻辑：休眠后 reconnect
        time.sleep(5)
        try:
            client.reconnect()
        except Exception as e:
            logger.error(f"重连触发失败: {e}")

    # 生成随机客户端ID（参考EMQX示例）
    client_id = f'mqtt2webhook-{random.randint(0, 1000)}'
    
    # 使用现代API初始化客户端
    client = mqtt_client.Client(client_id=client_id)
    
    # 设置账号密码
    client.username_pw_set(USERNAME, PASSWORD)
    
    # 配置TLS（如果启用）
    if USE_TLS:
        client.tls_set(ca_certs=CA_CERT_PATH)
    
    # 绑定回调
    client.on_connect = on_connect
    client.on_disconnect = on_disconnect
    
    # 设置自动重连间隔
    try:
        client.reconnect_delay_set(min_delay=1, max_delay=60)
    except AttributeError:
        logger.warning("⚠️ 当前 paho-mqtt 版本不支持 reconnect_delay_set，使用默认重连策略")

    try:
        client.connect(BROKER, PORT, keepalive=60)
    except Exception as e:
        logger.error(f"初始连接异常: {e}")
        
    return client

def handle_webhook_forward(payload_str):
    """
    核心逻辑：解析 MQTT 消息，并向本地 HTTP 服务转发
    """
    try:
        # 1. 解析 JSON
        data = json.loads(payload_str)
        
        # 2. 提取原始数据
        # 兼容两种情况：
        # A. 物理机发了包裹结构 {"original_data": {...}}
        # B. 物理机直接发了原始数据 {...}
        if isinstance(data, dict) and "original_data" in data:
            final_payload = data["original_data"]
            logger.info("📦 检测到包裹格式，提取 original_data")
        else:
            final_payload = data
            logger.info("📄 检测到原始格式，直接使用")

        # 3. 向本地服务发送 Webhook
        # timeout 设置为 5 秒，避免本地服务卡死导致这里阻塞
        response = requests.post(
            TARGET_WEBHOOK_URL,
            json=final_payload,
            headers={"Content-Type": "application/json"},
            timeout=5
        )

        if response.status_code == 200 or response.status_code == 201:
            logger.info(f"✅ 转发成功 | 状态码: {response.status_code}")
        else:
            logger.warning(f"⚠️ 转发响应异常 | 状态码: {response.status_code} | 内容: {response.text[:100]}")

    except json.JSONDecodeError:
        logger.error(f"❌ JSON 解析失败，原始内容: {payload_str[:200]}")
    except requests.exceptions.RequestException as e:
        logger.error(f"❌ HTTP 请求失败: {e}")
    except Exception as e:
        logger.error(f"❌ 未知错误: {e}")

def subscribe(client: mqtt_client):
    def on_message(client, userdata, msg):
        # 收到消息
        try:
            payload_str = msg.payload.decode('utf-8')
            logger.info(f"📩 收到消息 [Topic: {msg.topic}]: {payload_str[:50]}...")
            
            # 调用转发逻辑
            handle_webhook_forward(payload_str)
            
        except Exception as e:
            logger.error(f"处理消息时发生错误: {e}")

    client.on_message = on_message

def run():
    logger.info("🚀 云端桥接服务启动...")
    logger.info(f"🎯 目标地址: {TARGET_WEBHOOK_URL}")
    logger.info(f"📡 MQTT 主题：{TOPIC}")
    logger.info(f"📝 日志文件位置: {log_filename}")
    logger.info(f"🔧 配置文件: {CONFIG_FILE}")
    
    client = connect_mqtt()
    subscribe(client)
    
    try:
        # 开始阻塞循环，处理网络流量
        client.loop_forever()
    except KeyboardInterrupt:
        logger.info("收到停止信号，正在关闭...")
    except Exception as e:
        logger.error(f"应用运行错误: {e}")
    finally:
        if client:
            client.disconnect()
        logger.info("应用已停止")

if __name__ == '__main__':
    run()