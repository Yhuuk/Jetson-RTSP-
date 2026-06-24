# Jetson硬件推流代码
- 这份代码是硬件推流的代码，实测效果是可行的。在有线局域网连接情况下，推流视频延迟低，画质也较清晰。
- 其中帧率兼顾 `30 fps` 和 `50 fps`
- ROS 视频回调 和  GStreamer 相互独立，不会因为下游出现卡顿，导致拖慢 ROS 回调线程
- 低延迟策略：下游来不及时丢旧帧，不把延迟堆起来。
- 把 CPU 内存里的 I420 转为 Jetson 硬件编码器友好的 NVMM/NV12。

##  RTSP URL
1. 拉流的 `URL` 格式
```text
rtsp://Jetson_IP:8554/video 
```
> 比如: `rtsp://192.168.144.26:8554/video` 

> 其中 `URL` 的全称是 `Uniform Resource Locator` 中文名为 统一资源定位符； `RTSP` 全称是：`Real Time Streaming Protocol` 中文名为 实时流协议；`RTP` 全称是：`Real-time Transport Protocol` 中文名为 实时传输协议