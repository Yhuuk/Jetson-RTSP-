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

#define DEFAULT_RTSP_PORT  "8554"
#define DEFAULT_MOUNT_POINT "/video"
#define Address            "192.168.144.91"

// -------------------- GStreamer 全局变量 --------------------
GstElement        *appsrc  = nullptr;
GstRTSPServer     *server  = nullptr;
GstRTSPMediaFactory *factory = nullptr;
GMainLoop         *loop    = nullptr;
std::thread        gst_thread;
std::atomic<bool>  gst_running{false};
std::atomic<bool>  gst_ready{false};   // pipeline 配置完成标志

// -------------------- 推流参数 --------------------
const int STREAM_WIDTH     = 640;
const int STREAM_HEIGHT    = 512;
const int STREAM_FRAMERATE = 30;

// 每帧 I420 数据大小 (W*H*3/2)
const gsize FRAME_DATA_SIZE = STREAM_WIDTH * STREAM_HEIGHT * 3 / 2;

// -------------------- ROS 全局变量 --------------------
image_transport::Subscriber       image_sub;
image_transport::ImageTransport  *it        = nullptr;
ros::NodeHandle                  *global_nh = nullptr;

// -------------------- 图像回调 --------------------
void imageCallback(const sensor_msgs::ImageConstPtr &msg)
{
    if (!gst_ready.load()) {
        ROS_WARN_THROTTLE(5, "Pipeline not ready, skipping frame");
        return;
    }

    if (!appsrc) {
        ROS_WARN_THROTTLE(5, "appsrc is null, skipping frame");
        return;
    }

    cv_bridge::CvImagePtr cv_ptr;
    try {
        cv_ptr = cv_bridge::toCvCopy(msg, "bgr8");
    } catch (cv_bridge::Exception &e) {
        ROS_ERROR("cv_bridge exception: %s", e.what());
        return;
    }

    cv::Mat bgr = cv_ptr->image;

    // 确保尺寸一致
    if (bgr.cols != STREAM_WIDTH || bgr.rows != STREAM_HEIGHT) {
        cv::resize(bgr, bgr, cv::Size(STREAM_WIDTH, STREAM_HEIGHT));
    }

    // BGR -> I420
    cv::Mat i420;
    cv::cvtColor(bgr, i420, cv::COLOR_BGR2YUV_I420);

    // 分配 GStreamer buffer（大小固定为一帧 I420 数据）
    GstBuffer *buffer = gst_buffer_new_allocate(nullptr, FRAME_DATA_SIZE, nullptr);
    if (!buffer) {
        ROS_ERROR("Failed to allocate GStreamer buffer");
        return;
    }

    GstMapInfo map;
    if (gst_buffer_map(buffer, &map, GST_MAP_WRITE)) {
        if (map.size < FRAME_DATA_SIZE) {
            ROS_ERROR("GStreamer buffer is smaller than I420 frame data!");
            gst_buffer_unmap(buffer, &map);
            gst_buffer_unref(buffer);
            return;
        }

        // 只拷贝实际一帧数据大小，避免越界读取
        memcpy(map.data, i420.data, FRAME_DATA_SIZE);
        gst_buffer_unmap(buffer, &map);

        // 使用帧计数生成时间戳，避免每帧获取系统时钟导致泄漏
        static GstClockTime timestamp      = 0;
        static const GstClockTime frame_duration = GST_SECOND / STREAM_FRAMERATE;
        static guint64 frame_index         = 0;

        GST_BUFFER_PTS(buffer)       = timestamp;
        GST_BUFFER_DTS(buffer)       = timestamp;
        GST_BUFFER_DURATION(buffer)  = frame_duration;
        GST_BUFFER_OFFSET(buffer)    = frame_index;
        GST_BUFFER_OFFSET_END(buffer)= frame_index + 1;

        timestamp   += frame_duration;
        frame_index += 1;

        // 推送到 appsrc
        GstFlowReturn ret = gst_app_src_push_buffer(GST_APP_SRC(appsrc), buffer);
        if (ret != GST_FLOW_OK) {
            ROS_WARN_THROTTLE(5, "Failed to push buffer to appsrc: %d", ret);
            if (ret == GST_FLOW_FLUSHING) {
                // pipeline 在 FLUSHING 状态，客户端可能已断开
                // 让 media_unprepared 回调来处理 gst_ready 标志
            }
        }
    } else {
        gst_buffer_unref(buffer);
        ROS_ERROR("Failed to map GStreamer buffer");
    }
}

// -------------------- GStreamer 主循环线程 --------------------
void gst_main_loop()
{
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
    if (appsrc) {
        gst_object_unref(appsrc);
        appsrc = nullptr;
    }

    // 关闭图像订阅，避免无意义计算
    if (image_sub) {
        image_sub.shutdown();
    }
}

// -------------------- 媒体 configure 回调 --------------------
static void media_configure(GstRTSPMediaFactory *factory,
                            GstRTSPMedia        *media,
                            gpointer             user_data)
{
    // RTSP server 已经为本次连接创建好 pipeline
    GstElement *element = gst_rtsp_media_get_element(media);
    GstElement *appsrc_elem = gst_bin_get_by_name(GST_BIN(element), "mysrc");

    if (appsrc_elem) {
        // 设置 appsrc 属性
        guint64 max_bytes = (guint64)FRAME_DATA_SIZE * 4;  // 最多缓存约 4 帧

        g_object_set(appsrc_elem,
                     "stream-type", 0,
                     "format", GST_FORMAT_TIME,
                     "is-live", TRUE,
                     "do-timestamp", TRUE,
                     "block", FALSE,       // 不阻塞 upstream（即 ROS 回调）
                     "max-bytes", max_bytes,
                     nullptr);

        // 设置 caps：I420 + 固定分辨率 + 帧率
        GstCaps *caps = gst_caps_new_simple("video/x-raw",
                                            "format",  G_TYPE_STRING, "I420",
                                            "width",   G_TYPE_INT,   STREAM_WIDTH,
                                            "height",  G_TYPE_INT,   STREAM_HEIGHT,
                                            "framerate", GST_TYPE_FRACTION, STREAM_FRAMERATE, 1,
                                            nullptr);
        gst_app_src_set_caps(GST_APP_SRC(appsrc_elem), caps);
        gst_caps_unref(caps);

        // 保存全局 appsrc 引用
        if (appsrc) {
            gst_object_unref(appsrc);
            appsrc = nullptr;
        }
        appsrc = GST_ELEMENT(gst_object_ref(appsrc_elem));

        // 媒体 unprepared 时清理
        g_signal_connect(media, "unprepared", (GCallback)media_unprepared, nullptr);

        gst_ready.store(true);
        ROS_INFO("appsrc configured and ready");

        // 在第一次真正有 pipeline 时再订阅图像话题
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
                 "address", Address,
                 nullptr);

    factory = gst_rtsp_media_factory_new();
    if (!factory) {
        ROS_ERROR("Failed to create RTSP media factory");
        return false;
    }

    // pipeline launch：
    // appsrc(I420) -> leaky queue -> nvvideoconvert -> nvv4l2h264enc -> h264parse -> rtph264pay
    gst_rtsp_media_factory_set_launch(
        factory,
        "( appsrc name=mysrc is-live=true do-timestamp=true format=time ! "
        "queue leaky=downstream max-size-buffers=10 ! "
        "nvvideoconvert ! "
        "nvv4l2h264enc bitrate=2000000 control-rate=1 maxperf-enable=1 "
        "insert-sps-pps=true preset-level=1 profile=0 iframeinterval=30 ! "
        "h264parse ! rtph264pay name=pay0 pt=96 )");

    // 多个客户端共享同一条 pipeline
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

    ROS_INFO_STREAM("RTSP stream available at rtsp://"
                    << Address << ":" << DEFAULT_RTSP_PORT << DEFAULT_MOUNT_POINT);
    ROS_INFO("Waiting for client connection to initialize pipeline...");
    return true;
}

// -------------------- main --------------------
int main(int argc, char **argv)
{
    ros::init(argc, argv, "rtsp_streamer");
    ros::NodeHandle nh;
    global_nh = &nh;

    // 初始化 image_transport
    it = new image_transport::ImageTransport(nh);

    if (!init_rtsp_server()) {
        ROS_ERROR("Failed to initialize RTSP server");
        delete it;
        it = nullptr;
        return -1;
    }

    ros::spin();

    // -------------------- 退出时清理 --------------------
    if (loop) {
        g_main_loop_quit(loop);
    }
    if (gst_thread.joinable()) {
        gst_thread.join();
    }

    if (appsrc) {
        gst_object_unref(appsrc);
        appsrc = nullptr;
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
