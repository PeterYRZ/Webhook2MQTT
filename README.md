# webhook-mqtt-middleware

将webhook消息转发到MQTT，将MQTT作为webhook请求的“序列化”容器，在接收端将MQTT消息转换成webhook请求。

## 使用方法

使用uv包管理器同步依赖：

```bash
uv sync
```

按`config.example.yaml`复制创建`config_send.yaml`和`config_receive.yaml`，作为配置文件。

启动服务：

```bash
uv run webhook2mqtt.py
uv run mqtt2webhook.py
```
