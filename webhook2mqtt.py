import asyncio
import json
from aiohttp import web
import paho.mqtt.client as mqtt
import threading
import logging
import os
from datetime import datetime
import yaml
import random

# --- 配置管理 ---
CONFIG_FILE = "config_receive.yaml"
EXAMPLE_CONFIG_FILE = "config.example.yaml"

def create_example_config():
    """创建示例配置文件"""
    example_config = {
        "local_port": 9000,
        "mqtt_broker": "broker.emqx.io",
        "mqtt_port": 1883,
        "mqtt_user": "yourUserName",
        "mqtt_pass": "yourPassword",
        "mqtt_topic": "yourTopic",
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
log_filename = os.path.join(log_dir, f"webhook2mqtt_{timestamp}.log")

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

# --- 配置 ---
LOCAL_PORT = config['local_port']  # 本地监听端口
MQTT_BROKER = config['mqtt_broker']
MQTT_PORT = config['mqtt_port']   # 如果用SSL则是8883
MQTT_USER = config['mqtt_user']
MQTT_PASS = config['mqtt_pass']
MQTT_TOPIC = config['mqtt_topic'] # 自定义主题
USE_TLS = config.get('use_tls', False)
CA_CERT_PATH = config.get('ca_cert_path', './server-ca.crt')

# --- MQTT 客户端初始化 ---
client = None

def on_connect(client, userdata, flags, rc):
    if rc == 0:
        logger.info(f"✅ 已连接到 EMQX Serverless: {MQTT_BROKER}")
    else:
        logger.error(f"❌ MQTT 连接失败: {rc}")

def connect_mqtt():
    global client
    # 生成随机客户端ID（参考EMQX示例）
    client_id = f'webhook2mqtt-{random.randint(0, 1000)}'
    
    # 使用现代API初始化客户端
    client = mqtt.Client(client_id=client_id)
    
    # 设置用户名密码
    client.username_pw_set(MQTT_USER, MQTT_PASS)
    
    # 设置回调函数
    client.on_connect = on_connect
    
    # 配置TLS（如果启用）
    if USE_TLS:
        client.tls_set(ca_certs=CA_CERT_PATH)
    
    # 设置重连参数
    client.reconnect_delay_set(min_delay=1, max_delay=120)
    
    try:
        # 连接到MQTT服务器
        client.connect(MQTT_BROKER, MQTT_PORT, keepalive=60)
        # 启动网络循环
        client.loop_start()
        logger.info(f"MQTT客户端已启动，客户端ID: {client_id}")
    except Exception as e:
        logger.error(f"MQTT连接错误: {e}")
        raise

# --- Webhook 接收处理 ---
async def handle_webhook(request):
    try:
        data = await request.json()
        
        # 封装消息，保留原始信息
        payload = {
            "source": "physical_game_script",
            "original_data": data,
            "timestamp": datetime.now().isoformat()
        }
        
        msg_str = json.dumps(payload, ensure_ascii=False)
        
        # 发布到 MQTT
        if client and client.is_connected():
            result = client.publish(MQTT_TOPIC, msg_str, qos=1)
            status = result.rc
            
            if status == mqtt.MQTT_ERR_SUCCESS:
                logger.info(f"📤 已转发日志到 MQTT，大小: {len(msg_str)} bytes")
                return web.json_response({"status": "forwarded"}, status=200)
            else:
                logger.error(f"MQTT发布失败，错误码: {status}")
                return web.json_response({"status": "publish_failed"}, status=500)
        else:
            logger.warning("⚠️ MQTT 未连接，日志丢失风险！")
            return web.json_response({"status": "mqtt_disconnected"}, status=503)
            
    except Exception as e:
        logger.error(f"处理请求出错: {e}")
        return web.json_response({"error": str(e)}, status=500)

app = web.Application()
app.router.add_post('/webhook', handle_webhook) # 接收路径
app.router.add_post('/', handle_webhook)       # 兼容根路径
app.router.add_post('/send_private_msg', handle_webhook)

if __name__ == '__main__':
    logger.info(f"🚀 本地代理服务启动，监听 http://127.0.0.1:{LOCAL_PORT}")
    logger.info(f"📝 日志文件位置: {log_filename}")
    logger.info(f"🔧 配置文件: {CONFIG_FILE}")
    
    try:
        connect_mqtt()
        web.run_app(app, host='127.0.0.1', port=LOCAL_PORT)
    except KeyboardInterrupt:
        logger.info("收到停止信号，正在关闭...")
    except Exception as e:
        logger.error(f"应用运行错误: {e}")
    finally:
        if client:
            client.loop_stop()
            client.disconnect()
        logger.info("应用已停止")