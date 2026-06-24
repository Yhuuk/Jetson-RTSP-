#include <ros/ros.h>
#include <image_transport/image_transport.h>
#include <cv_bridge/cv_bridge.h>

#include <gst/gst.h>
#include <gst/app/gstappsrc.h>
#include <gst/rtsp-server/rtsp-server.h>

#include <opencv2/opencv.hpp>

#include <thread>
#include <chrono>
#include <atomic>
#include <mutex>
#include <condition_variable>
#include <sstream>
#include <string>

/*
 * 功能说明
 * --------
 * 这个节点运行在 Jetson Orin NX 上，把 ROS 图像话题转换成 RTSP 视频流。
 * 外部电脑/播放器不是向这个节点“推流”，而是通过 rtsp://Jetson_IP:8554/video 拉流。
 *
 * 整体数据流：
 *   ROS Image(detection_image_osd)
 *     -> 只缓存最新一帧
 *     -> 独立推流线程取最新帧
 *     -> OpenCV 转成 BGR/I420
 *     -> GStreamer appsrc
 *     -> nvvideoconvert
 *     -> nvv4l2h264enc(Jetson 硬件 H.264 编码)
 *     -> rtph264pay
 *     -> RTSP 客户端拉流
 *
 * 为什么使用“最新帧缓存 + 独立推流线程”：
 *   ROS 回调只负责保存最新帧，马上返回。
 *   网络抖动、播放器断开重连、编码器短暂阻塞时，不会直接拖慢上游热成像/检测链路。
 *   推流端只取最新帧，宁可丢旧帧，也不把延迟越积越大。
 */

#define DEFAULT_RTSP_PORT  "8554"
#define DEFAULT_MOUNT_POINT "/video"

// -------------------- GStreamer 全局变量 --------------------
// appsrc 是 C++ 代码向 GStreamer 管线“喂原始图像”的入口。
// RTSP 客户端连接后，GStreamer 才会真正创建媒体 pipeline，media_configure() 里才能拿到 appsrc。
GstElement        *appsrc  = nullptr;
GstRTSPServer     *server  = nullptr;
GstRTSPMediaFactory *factory = nullptr;
GMainLoop         *loop    = nullptr;
std::thread        gst_thread;
std::atomic<bool>  gst_running{false};
std::atomic<bool>  gst_ready{false};   // pipeline 配置完成标志
std::mutex         appsrc_mutex;        // 保护 appsrc，避免断连清理和 ROS 回调同时访问

// 独立推流线程。ROS 回调不直接 push GStreamer，避免推流链路影响 ROS 图像接收。
std::thread        streaming_thread;
std::atomic<bool>  streaming_thread_running{false};

// -------------------- 推流参数 --------------------
const int STREAM_WIDTH     = 640;
const int STREAM_HEIGHT    = 512;
const int DEFAULT_STREAM_FRAMERATE = 50;

// 默认监听所有网卡。播放器仍然使用 Jetson 在数传局域网中的实际 IP 来拉流。
// 绑定 0.0.0.0 不会多跑一路视频，也不会明显增加资源占用；它只是接受任意网卡上的 RTSP 连接。
std::string g_bind_address = "0.0.0.0";

// auto_framerate=true 时，stream_framerate 是“最大输出帧率/caps 帧率”。
// 例如：30fps 热成像进来就约 30fps 输出，50fps 热成像进来就约 50fps 输出。
// auto_framerate=false 时，stream_framerate 是固定输出帧率。
int         g_stream_framerate = DEFAULT_STREAM_FRAMERATE;

// H.264 码率，单位 bps。码率越高画面越清晰，但更占数传带宽。
// 640x512@30fps 可先用 2500000~3500000；50fps 可先用 3500000~5000000。
int         g_encoder_bitrate = 3500000;  // H.264 码率，单位 bps

// 低延迟场景不要缓存太多帧。值越大越不容易丢帧，但延迟可能上升。
int         g_queue_buffers = 2;          // 低延迟场景只保留少量旧帧

// RTP 单包大小。数传链路上适当降低 MTU 能减少 IP 分片，兼容性通常更好。
int         g_rtp_mtu = 1200;             // 减少数传网络上的 IP 分片概率

// 关键帧间隔。0 表示参数加载后自动设为 g_stream_framerate，也就是约 1 秒一个关键帧。
// 关键帧越频繁，播放器起播/恢复更快，但码率开销稍大。
int         g_iframe_interval = 0;         // 默认在参数加载后设为 1 秒一个关键帧
bool        g_auto_framerate = true;      // 按 ROS 输入新帧节奏推流，兼容 30/50fps 热成像

// 每帧 I420 数据大小 (W*H*3/2)
const gsize FRAME_DATA_SIZE = STREAM_WIDTH * STREAM_HEIGHT * 3 / 2;

// 手动时间戳比从系统时钟取值更稳定；客户端重连时会重置。
std::mutex    timestamp_mutex;
GstClockTime  next_timestamp = 0;
guint64       next_frame_index = 0;

// -------------------- ROS 全局变量 --------------------
image_transport::Subscriber       image_sub;
image_transport::ImageTransport  *it        = nullptr;
ros::NodeHandle                  *global_nh = nullptr;

// -------------------- 最新帧缓存 --------------------
// 缓存的是 ROS 原始消息指针，不在回调里做 cv_bridge/resize/颜色转换。
// latest_image_seq 用来判断有没有新帧；latest_image_arrival 用来估算真实输入帧间隔。
std::mutex latest_frame_mutex;
std::condition_variable latest_frame_cv;
sensor_msgs::ImageConstPtr latest_image_msg;
guint64 latest_image_seq = 0;
std::chrono::steady_clock::time_point latest_image_arrival;

// 读取 ROS 私有参数。启动时可以用：
//   rosrun 包名 可执行文件名 _auto_framerate:=true _stream_framerate:=50 _encoder_bitrate:=3500000
//
// 常用参数：
//   bind_address      默认 0.0.0.0；如需只监听某个网卡 IP，可设成 Jetson 数传 IP。
//   auto_framerate    true=跟随 ROS 输入新帧；false=固定 stream_framerate 输出。
//   stream_framerate  自适应模式下是上限；固定模式下是固定输出帧率。
//   encoder_bitrate   H.264 码率，数传带宽不足时优先降低它。
//   queue_buffers     低延迟建议 1~3，越大越可能积累延迟。
//   rtp_mtu           RTP 包大小，数传链路建议 1200 左右。
//   iframe_interval   关键帧间隔，默认约 1 秒一个关键帧。
void load_stream_params(ros::NodeHandle &nh)
{
    nh.param<std::string>("bind_address", g_bind_address, g_bind_address);
    nh.param("auto_framerate", g_auto_framerate, g_auto_framerate);
    nh.param("stream_framerate", g_stream_framerate, g_stream_framerate);
    nh.param("encoder_bitrate", g_encoder_bitrate, g_encoder_bitrate);
    nh.param("queue_buffers", g_queue_buffers, g_queue_buffers);
    nh.param("rtp_mtu", g_rtp_mtu, g_rtp_mtu);
    nh.param("iframe_interval", g_iframe_interval, g_iframe_interval);

    if (g_stream_framerate <= 0) {
        ROS_WARN("Invalid stream_framerate, fallback to %d", DEFAULT_STREAM_FRAMERATE);
        g_stream_framerate = DEFAULT_STREAM_FRAMERATE;
    }
    if (g_encoder_bitrate <= 0) {
        ROS_WARN("Invalid encoder_bitrate, fallback to 3500000");
        g_encoder_bitrate = 3500000;
    }
    if (g_queue_buffers <= 0) {
        ROS_WARN("Invalid queue_buffers, fallback to 2");
        g_queue_buffers = 2;
    }
    if (g_rtp_mtu < 500) {
        ROS_WARN("Invalid rtp_mtu, fallback to 1200");
        g_rtp_mtu = 1200;
    }
    if (g_iframe_interval <= 0) {
        g_iframe_interval = g_stream_framerate;
    }
}

void reset_timestamps()
{
    std::lock_guard<std::mutex> lock(timestamp_mutex);
    next_timestamp = 0;
    next_frame_index = 0;
}

void clear_latest_frame_cache()
{
    std::lock_guard<std::mutex> lock(latest_frame_mutex);
    latest_image_msg.reset();
    latest_image_seq = 0;
    latest_image_arrival = std::chrono::steady_clock::time_point();
}

// -------------------- 图像回调 --------------------
// 回调只保存最新 ROS 图像，不直接做颜色转换和 GStreamer push。
// 这样网络抖动、播放器重连或编码器短暂阻塞时，不会拖慢 ROS 回调线程。
void imageCallback(const sensor_msgs::ImageConstPtr &msg)
{
    {
        std::lock_guard<std::mutex> lock(latest_frame_mutex);
        latest_image_msg = msg;
        latest_image_seq += 1;
        latest_image_arrival = std::chrono::steady_clock::now();
    }
    latest_frame_cv.notify_one();
}

bool pushImageToAppsrc(const sensor_msgs::ImageConstPtr &msg,
                       GstClockTime frame_duration)
{
    if (!gst_ready.load()) {
        return false;
    }

    if (frame_duration == 0) {
        frame_duration = GST_SECOND / g_stream_framerate;
    }

    GstElement *local_appsrc = nullptr;
    {
        std::lock_guard<std::mutex> lock(appsrc_mutex);
        if (appsrc) {
            // ref 一份局部引用，避免 media_unprepared() 同时释放全局 appsrc。
            local_appsrc = GST_ELEMENT(gst_object_ref(appsrc));
        }
    }

    if (!local_appsrc) {
        ROS_WARN_THROTTLE(5, "appsrc is null, skipping frame");
        return false;
    }

    cv_bridge::CvImagePtr cv_ptr;
    try {
        // 当前输入按 bgr8 处理。如果上游已经是 I420/NV12，可以进一步优化掉这一步 CPU 转换。
        cv_ptr = cv_bridge::toCvCopy(msg, "bgr8");
    } catch (cv_bridge::Exception &e) {
        ROS_ERROR("cv_bridge exception: %s", e.what());
        gst_object_unref(local_appsrc);
        return false;
    }

    cv::Mat bgr = cv_ptr->image;

    // 确保尺寸一致
    if (bgr.cols != STREAM_WIDTH || bgr.rows != STREAM_HEIGHT) {
        cv::resize(bgr, bgr, cv::Size(STREAM_WIDTH, STREAM_HEIGHT));
    }

    // BGR -> I420。
    // appsrc caps 声明输入是 I420，因此这里先在 CPU 上完成颜色空间转换。
    // 后面的 nvvideoconvert 会把 I420 转成 Jetson 编码器更适合的 NVMM/NV12。
    cv::Mat i420;
    cv::cvtColor(bgr, i420, cv::COLOR_BGR2YUV_I420);

    // 分配 GStreamer buffer（大小固定为一帧 I420 数据）
    GstBuffer *buffer = gst_buffer_new_allocate(nullptr, FRAME_DATA_SIZE, nullptr);
    if (!buffer) {
        ROS_ERROR("Failed to allocate GStreamer buffer");
        gst_object_unref(local_appsrc);
        return false;
    }

    bool pushed = false;
    GstMapInfo map;
    if (gst_buffer_map(buffer, &map, GST_MAP_WRITE)) {
        if (map.size < FRAME_DATA_SIZE) {
            ROS_ERROR("GStreamer buffer is smaller than I420 frame data!");
            gst_buffer_unmap(buffer, &map);
            gst_buffer_unref(buffer);
            gst_object_unref(local_appsrc);
            return false;
        }

        // 只拷贝实际一帧数据大小，避免越界读取
        memcpy(map.data, i420.data, FRAME_DATA_SIZE);
        gst_buffer_unmap(buffer, &map);

        // 使用推流线程计算出的帧间隔生成 PTS/DTS/DURATION。
        // 不使用 do-timestamp=true 的自动时间戳，是为了自适应帧率和重连时更可控。
        GstClockTime timestamp = 0;
        guint64 frame_index = 0;
        {
            std::lock_guard<std::mutex> lock(timestamp_mutex);
            timestamp = next_timestamp;
            frame_index = next_frame_index;
            next_timestamp += frame_duration;
            next_frame_index += 1;
        }

        GST_BUFFER_PTS(buffer)        = timestamp;
        GST_BUFFER_DTS(buffer)        = timestamp;
        GST_BUFFER_DURATION(buffer)   = frame_duration;
        GST_BUFFER_OFFSET(buffer)     = frame_index;
        GST_BUFFER_OFFSET_END(buffer) = frame_index + 1;

        // 推送到 appsrc。block=false + leaky queue 会尽量避免这里长期阻塞。
        GstFlowReturn ret = gst_app_src_push_buffer(GST_APP_SRC(local_appsrc), buffer);
        if (ret != GST_FLOW_OK) {
            ROS_WARN_THROTTLE(5, "Failed to push buffer to appsrc: %d", ret);
            if (ret == GST_FLOW_FLUSHING) {
                // pipeline 在 FLUSHING 状态，客户端可能已断开
                // 让 media_unprepared 回调来处理 gst_ready 标志
            }
        } else {
            pushed = true;
        }
    } else {
        gst_buffer_unref(buffer);
        ROS_ERROR("Failed to map GStreamer buffer");
    }

    gst_object_unref(local_appsrc);
    return pushed;
}

GstClockTime clampFrameDuration(GstClockTime duration)
{
    // 自适应帧率下，输入帧间隔可能偶尔抖动。
    // 这里限制 duration 的范围：太小会超过声明的最大 fps，太大会让播放器时间轴跳变明显。
    const GstClockTime min_duration = GST_SECOND / g_stream_framerate;
    const GstClockTime max_duration = GST_SECOND / 5;  // 长时间卡顿后不要生成过大的单帧 duration

    if (duration == 0) {
        return min_duration;
    }
    if (duration < min_duration) {
        return min_duration;
    }
    if (duration > max_duration) {
        return max_duration;
    }
    return duration;
}

// -------------------- 独立推流线程：自适应输入帧率 --------------------
// auto_framerate=true 时，只在 ROS 输入有新帧时推流。
// 30fps 热成像会输出约 30fps，50fps 热成像会输出约 50fps，不重复旧帧。
// 这是默认模式，适合你现在 30fps、后续可能换 50fps 的场景。
void streaming_loop_auto()
{
    guint64 last_pushed_seq = 0;
    std::chrono::steady_clock::time_point last_pushed_arrival;
    const auto min_frame_period =
        std::chrono::nanoseconds(1000000000LL / g_stream_framerate);

    while (ros::ok() && streaming_thread_running.load()) {
        sensor_msgs::ImageConstPtr msg;
        guint64 seq = 0;
        std::chrono::steady_clock::time_point arrival;
        {
            std::unique_lock<std::mutex> lock(latest_frame_mutex);
            // 等待“客户端已连接且有新帧”。没有客户端时不会做无意义的转换和编码。
            latest_frame_cv.wait_for(
                lock,
                std::chrono::milliseconds(100),
                [&] {
                    return !streaming_thread_running.load() ||
                           !ros::ok() ||
                           (gst_ready.load() &&
                            latest_image_msg &&
                            latest_image_seq != last_pushed_seq);
                });

            if (!streaming_thread_running.load() || !ros::ok()) {
                break;
            }

            if (!gst_ready.load() || !latest_image_msg ||
                latest_image_seq == last_pushed_seq) {
                continue;
            }

            msg = latest_image_msg;
            seq = latest_image_seq;
            arrival = latest_image_arrival;
        }

        // stream_framerate 在自适应模式下是输出上限；输入超过上限时不追发旧帧。
        const auto earliest_next_frame = last_pushed_arrival + min_frame_period;
        if (last_pushed_seq != 0 &&
            std::chrono::steady_clock::now() < earliest_next_frame) {
            std::this_thread::sleep_until(earliest_next_frame);
            continue;
        }

        GstClockTime frame_duration = GST_SECOND / g_stream_framerate;
        if (last_pushed_seq != 0 && arrival > last_pushed_arrival) {
            const auto delta =
                std::chrono::duration_cast<std::chrono::nanoseconds>(
                    arrival - last_pushed_arrival);
            frame_duration = clampFrameDuration((GstClockTime)delta.count());
        }

        if (msg) {
            pushImageToAppsrc(msg, frame_duration);
        }

        last_pushed_seq = seq;
        last_pushed_arrival = arrival;
    }
}

// -------------------- 独立推流线程：固定输出帧率 --------------------
// auto_framerate=false 时，按 stream_framerate 固定节奏推流。
// 如果上游低于该帧率，会重复使用最新帧；如果上游高于该帧率，会丢掉旧帧。
// 如果某些播放器对自适应帧率表现不好，可以切到这个模式。
void streaming_loop_fixed()
{
    const auto frame_period =
        std::chrono::nanoseconds(1000000000LL / g_stream_framerate);
    const GstClockTime frame_duration = GST_SECOND / g_stream_framerate;
    auto next_frame_time = std::chrono::steady_clock::now();

    while (ros::ok() && streaming_thread_running.load()) {
        if (!gst_ready.load()) {
            std::unique_lock<std::mutex> lock(latest_frame_mutex);
            latest_frame_cv.wait_for(lock, std::chrono::milliseconds(100));
            next_frame_time = std::chrono::steady_clock::now();
            continue;
        }

        sensor_msgs::ImageConstPtr msg;
        {
            std::unique_lock<std::mutex> lock(latest_frame_mutex);
            if (!latest_image_msg) {
                latest_frame_cv.wait_for(
                    lock,
                    std::chrono::milliseconds(100),
                    [] {
                        return latest_image_msg ||
                               !streaming_thread_running.load() ||
                               !ros::ok();
                    });
            }

            if (!streaming_thread_running.load() || !ros::ok()) {
                break;
            }
            msg = latest_image_msg;
        }

        if (msg) {
            pushImageToAppsrc(msg, frame_duration);
        }

        next_frame_time += frame_period;
        auto now = std::chrono::steady_clock::now();
        if (next_frame_time > now) {
            std::this_thread::sleep_until(next_frame_time);
        } else {
            // 如果转换或编码耗时超过一帧周期，直接追到当前时间，避免累积延迟。
            next_frame_time = now;
        }
    }
}

void streaming_loop()
{
    // 根据参数选择推流策略。默认自适应，方便同时兼容 30fps/50fps 热成像。
    if (g_auto_framerate) {
        streaming_loop_auto();
    } else {
        streaming_loop_fixed();
    }
}

// -------------------- GStreamer 主循环线程 --------------------
void gst_main_loop()
{
    // GStreamer/RTSP server 的事件循环独立运行。
    // ROS 主线程继续 ros::spin()，两边互不阻塞。
    loop = g_main_loop_new(nullptr, FALSE);  // 使用默认主上下文
    if (loop) {
        g_main_loop_run(loop);
    }
}

// -------------------- 媒体 unprepared 回调 --------------------
// 当最后一个客户端断开，媒体 pipeline 被 unprepare 时触发
static void media_unprepared(GstRTSPMedia *media, gpointer user_data)
{
    ROS_INFO("RTSP media unprepared, stopping frame push");

    gst_ready.store(false);

    // 释放 appsrc 引用
    {
        std::lock_guard<std::mutex> lock(appsrc_mutex);
        if (appsrc) {
            gst_object_unref(appsrc);
            appsrc = nullptr;
        }
    }

    // 关闭图像订阅，避免无意义计算
    if (image_sub) {
        image_sub.shutdown();
    }

    // 断开后清掉旧帧，避免下次重连时先推上一轮连接的残留画面。
    clear_latest_frame_cache();
}

// -------------------- 媒体 configure 回调 --------------------
// 有 RTSP 客户端连接时，GStreamer 会创建实际媒体 pipeline，然后触发这个回调。
// 这里拿到 appsrc，并开始订阅 ROS 图像话题；没有客户端时不订阅，节省 CPU。
static void media_configure(GstRTSPMediaFactory *factory,
                            GstRTSPMedia        *media,
                            gpointer             user_data)
{
    // RTSP server 已经为本次连接创建好 pipeline
    GstElement *element = gst_rtsp_media_get_element(media);
    GstElement *appsrc_elem = gst_bin_get_by_name(GST_BIN(element), "mysrc");

    if (appsrc_elem) {
        // 设置 appsrc 属性：
        //   is-live=true       告诉 GStreamer 这是实时视频源。
        //   format=time        buffer 使用时间戳。
        //   do-timestamp=false 时间戳由代码手动写入。
        //   block=false        appsrc 内部队列满时不要长时间阻塞推流线程。
        guint64 max_bytes = (guint64)FRAME_DATA_SIZE * g_queue_buffers;

        g_object_set(appsrc_elem,
                     "stream-type", 0,
                     "format", GST_FORMAT_TIME,
                     "is-live", TRUE,
                     "do-timestamp", FALSE, // 代码里已经手动设置 PTS/DTS/DURATION
                     "block", FALSE,       // 不阻塞 upstream（即 ROS 回调）
                     "max-bytes", max_bytes,
                     nullptr);

        // 设置 appsrc 输入 caps：I420 + 固定分辨率 + 最大/固定帧率。
        // 注意：自适应模式下，实际输出可能是 30fps，但 caps 用 50fps 作为能力上限。
        GstCaps *caps = gst_caps_new_simple("video/x-raw",
                                            "format",  G_TYPE_STRING, "I420",
                                            "width",   G_TYPE_INT,   STREAM_WIDTH,
                                            "height",  G_TYPE_INT,   STREAM_HEIGHT,
                                            "framerate", GST_TYPE_FRACTION, g_stream_framerate, 1,
                                            nullptr);
        gst_app_src_set_caps(GST_APP_SRC(appsrc_elem), caps);
        gst_caps_unref(caps);

        // 保存全局 appsrc 引用
        {
            std::lock_guard<std::mutex> lock(appsrc_mutex);
            if (appsrc) {
                gst_object_unref(appsrc);
                appsrc = nullptr;
            }
            appsrc = GST_ELEMENT(gst_object_ref(appsrc_elem));
        }

        // 媒体 unprepared 时清理
        g_signal_connect(media, "unprepared", (GCallback)media_unprepared, nullptr);

        reset_timestamps();
        gst_ready.store(true);
        ROS_INFO("appsrc configured and ready");

        // 在第一次真正有 pipeline 时再订阅图像话题。
        // image_topic 是私有参数，默认 detection_image_osd。
        if (global_nh && it) {
            std::string image_topic = "detection_image_osd";
            global_nh->param("image_topic", image_topic, image_topic);
            image_sub = it->subscribe(image_topic, 1, imageCallback);
            ROS_INFO_STREAM("Subscribed to: " << image_topic);
        }
    } else {
        ROS_ERROR("Failed to get appsrc element from media pipeline");
    }

    if (appsrc_elem) {
        gst_object_unref(appsrc_elem);
    }
    gst_object_unref(element);
}

// -------------------- 初始化 RTSP 服务器 --------------------
bool init_rtsp_server()
{
    gst_init(nullptr, nullptr);

    server = gst_rtsp_server_new();
    if (!server) {
        ROS_ERROR("Failed to create RTSP server");
        return false;
    }

    g_object_set(server,
                 "service", DEFAULT_RTSP_PORT,
                 "address", g_bind_address.c_str(),
                 nullptr);

    factory = gst_rtsp_media_factory_new();
    if (!factory) {
        ROS_ERROR("Failed to create RTSP media factory");
        return false;
    }

    // pipeline launch：
    //   appsrc
    //     C++ 代码把 I420 原始帧推入 GStreamer。
    //   queue leaky=downstream
    //     低延迟策略：下游来不及时丢旧帧，不把延迟堆起来。
    //   nvvideoconvert + video/x-raw(memory:NVMM),format=NV12
    //     把 CPU 内存里的 I420 转为 Jetson 硬件编码器友好的 NVMM/NV12。
    //   nvv4l2h264enc
    //     Jetson 硬件 H.264 编码器，比 x264enc 软编码更省 CPU。
    //   h264parse + rtph264pay
    //     打包成 RTP/H.264，供 RTSP 客户端拉流。
    //
    // config-interval=1 会周期性发送 SPS/PPS，VLC/ffplay 等播放器更容易起播和重连。
    // mtu=1200 是为了减少数传网络上的 IP 分片概率。
    std::ostringstream launch;
    launch << "( appsrc name=mysrc is-live=true do-timestamp=false format=time block=false ! "
           << "queue leaky=downstream max-size-buffers=" << g_queue_buffers
           << " max-size-bytes=0 max-size-time=0 ! "
           << "nvvideoconvert ! "
           << "video/x-raw(memory:NVMM),format=NV12,width=" << STREAM_WIDTH
           << ",height=" << STREAM_HEIGHT
           << ",framerate=" << g_stream_framerate << "/1 ! "
           << "nvv4l2h264enc bitrate=" << g_encoder_bitrate
           << " control-rate=1 maxperf-enable=1 insert-sps-pps=true "
           << "preset-level=1 profile=0 iframeinterval=" << g_iframe_interval << " ! "
           << "h264parse ! "
           << "rtph264pay config-interval=1 mtu=" << g_rtp_mtu
           << " name=pay0 pt=96 )";
    gst_rtsp_media_factory_set_launch(factory, launch.str().c_str());

    // 多个客户端共享同一条 pipeline，避免每个客户端都单独启动一套编码器。
    gst_rtsp_media_factory_set_shared(factory, TRUE);

    g_signal_connect(factory, "media-configure", (GCallback)media_configure, nullptr);

    // 挂载到指定 mount point
    GstRTSPMountPoints *mounts = gst_rtsp_server_get_mount_points(server);
    gst_rtsp_mount_points_add_factory(mounts, DEFAULT_MOUNT_POINT, factory);
    g_object_unref(mounts);

    // 将 server 挂载到主上下文（默认）
    if (gst_rtsp_server_attach(server, nullptr) == 0) {
        ROS_ERROR("Failed to attach RTSP server to main context");
        return false;
    }

    // 启动 GMainLoop 线程
    gst_running.store(true);
    gst_thread = std::thread(gst_main_loop);

    ROS_INFO_STREAM("RTSP server bind address: " << g_bind_address);
    ROS_INFO_STREAM("RTSP stream path: rtsp://<jetson_data_link_ip>:"
                    << DEFAULT_RTSP_PORT << DEFAULT_MOUNT_POINT);
    ROS_INFO_STREAM("Stream params: " << STREAM_WIDTH << "x" << STREAM_HEIGHT
                    << ", auto_framerate="
                    << (g_auto_framerate ? "true" : "false")
                    << ", caps/max_fps=" << g_stream_framerate
                    << ", bitrate=" << g_encoder_bitrate << "bps, queue_buffers="
                    << g_queue_buffers << ", rtp_mtu=" << g_rtp_mtu);
    ROS_INFO("Waiting for client connection to initialize pipeline...");
    return true;
}

// -------------------- main --------------------
int main(int argc, char **argv)
{
    ros::init(argc, argv, "rtsp_streamer");
    ros::NodeHandle nh;
    ros::NodeHandle private_nh("~");
    global_nh = &private_nh;

    // 使用私有参数，启动时可以用 _参数名:=值 覆盖默认配置。
    load_stream_params(private_nh);

    // 初始化 image_transport
    it = new image_transport::ImageTransport(nh);

    if (!init_rtsp_server()) {
        ROS_ERROR("Failed to initialize RTSP server");
        delete it;
        it = nullptr;
        return -1;
    }

    // 启动独立推流线程。它会等待客户端连接和 ROS 新帧，不会一启动就空转编码。
    streaming_thread_running.store(true);
    streaming_thread = std::thread(streaming_loop);

    ros::spin();

    // -------------------- 退出时清理 --------------------
    streaming_thread_running.store(false);
    latest_frame_cv.notify_all();
    if (streaming_thread.joinable()) {
        streaming_thread.join();
    }

    if (loop) {
        g_main_loop_quit(loop);
    }
    if (gst_thread.joinable()) {
        gst_thread.join();
    }

    {
        std::lock_guard<std::mutex> lock(appsrc_mutex);
        if (appsrc) {
            gst_object_unref(appsrc);
            appsrc = nullptr;
        }
    }
    if (factory) {
        gst_object_unref(factory);
        factory = nullptr;
    }
    if (server) {
        gst_object_unref(server);
        server = nullptr;
    }
    if (loop) {
        g_main_loop_unref(loop);
        loop = nullptr;
    }

    if (it) {
        delete it;
        it = nullptr;
    }

    gst_deinit();
    return 0;
}
