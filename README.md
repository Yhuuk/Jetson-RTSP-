# Jetson硬件推流代码
- 这份代码是硬件推流的代码，实测效果是可行的。在有线局域网连接情况下，推流视频延迟低，画质也较清晰。
- 其中帧率兼顾 `30 fps` 和 `50 fps`
- ROS 视频回调 和  GStreamer 相互独立，不会因为下游出现卡顿，导致拖慢 ROS 回调线程
- 低延迟策略：下游来不及时丢旧帧，不把延迟堆起来。
- 把 CPU 内存里的 I420 转为 Jetson 硬件编码器友好的 NVMM/NV12。

## Auto 分辨率

- 分辨率自动跟随实际收到的 ROS Image 宽高，不需要配置尺寸白名单，也不执行强制缩放。
- 当前 BGR → I420 路径要求非零的偶数宽高；最终可用尺寸和帧率受 Jetson 硬件编码器及其驱动限制。不支持的输入会记录错误，不会偷偷裁剪或拉伸。
- 启动先订阅 `image_topic`（默认 `detection_image_osd`），收到有效图像后才开放 RTSP；等待首帧期间 ROS 回调正常执行。
- 无客户端时只接收、缓存最新 ROS 消息，不执行颜色转换或编码；常驻订阅仍有图像消息传输开销。
- 稳定尺寸下沿用原有的独立推流线程、`block=TRUE` 一帧 appsrc 队列、手动时间戳，以及原来的帧率、码率、UDP、GOP 和 RTP 配置。`queue_buffers` 参数保留兼容性，实际 appsrc 队列仍固定为一帧。
- 运行中尺寸改变时停止向旧管线送帧，并重建媒体管线。所有客户端需要重新连接同一个 RTSP URL；切换会短暂中断，尺寸稳定时不重建编码器。
- `auto_i420_layout.h` 处理 I420 平面行对齐，支持 `854×480`、`852×482` 等布局；内存补齐不改变可见宽高。`640×512`、`1280×720` 等紧凑布局继续使用一次 `memcpy`。
- caps 明确使用与 OpenCV I420 转换一致的 BT.601 色彩信息，避免高清输入被错误标记为 BT.709。

### 编译依赖

把 `auto_i420_layout.h` 与 `image_rtsp_node.cpp` 放在同一目录。原有 ROS、cv_bridge、OpenCV 和 GStreamer 依赖继续保留，并在构建配置中加入 **`gstreamer-video-1.0`**（用于 `GstVideoInfo`）。本仓库未包含实际 ROS 包的 CMakeLists.txt，因此需要在部署工程现有的 pkg-config 模块列表中加入该项，并沿用其 include/link 配置。

### 验证

不依赖 ROS/Jetson 的 I420 布局测试：

```sh
g++ -std=c++11 -Wall -Wextra -Werror -pedantic tests/test_auto_i420_layout.cpp -o /tmp/test_auto_i420_layout
/tmp/test_auto_i420_layout
```

目标 Jetson 上可使用 `tests/rtsp_auto_resolution_smoke.py` 验证真实推流。先启动 ROS master，再将节点的 `_image_topic` 设置为 `/rtsp_auto_test_image`，然后在同一 ROS 环境运行：

```sh
python3 tests/rtsp_auto_resolution_smoke.py --topic /rtsp_auto_test_image --url rtsp://127.0.0.1:8554/video
```

脚本需要 ROS1 Python 环境与 `ffprobe`，使用隔离测试话题，检查输出尺寸、帧数量、重连、多个客户端及持续连接时的尺寸切换。硬件端稳定性、实际延迟和最大分辨率下的资源占用仍需在目标 Jetson 与实际播放器上验证；本地 Windows 环境不包含这些运行依赖。

##  RTSP URL
1. 拉流的 `URL` 格式
```text
rtsp://Jetson_IP:8554/video 
```
> 比如: `rtsp://192.168.144.26:8554/video` 

> 其中 `URL` 的全称是 `Uniform Resource Locator` 中文名为 统一资源定位符； `RTSP` 全称是：`Real Time Streaming Protocol` 中文名为 实时流协议；`RTP` 全称是：`Real-time Transport Protocol` 中文名为 实时传输协议
