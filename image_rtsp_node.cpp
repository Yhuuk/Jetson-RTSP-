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

#define DEFAULT_RTSP_PORT "8554"
#define DEFAULT_MOUNT_POINT "/video"
#define Address "192.168.144.91"

// GStreamer全局变量
GstElement *appsrc = nullptr;
GstRTSPServer *server = nullptr;
GstRTSPMediaFactory *factory = nullptr;
GMainLoop *loop = nullptr;
std::thread gst_thread;
std::atomic<bool> gst_running{false};
std::atomic<bool> gst_ready{false}; // pipeline 配置完成标志

const int STREAM_WIDTH = 640;
const int STREAM_HEIGHT = 512;
const int STREAM_FRAMERATE = 30;

// ROS 相关变量
image_transport::Subscriber image_sub;  // 统一使用 image_transport::Subscriber
image_transport::ImageTransport *it = nullptr;
ros::NodeHandle* global_nh = nullptr;

// 图像回调函数
void imageCallback(const sensor_msgs::ImageConstPtr& msg) {
    if (!gst_ready) {
        ROS_WARN_THROTTLE(5, "Pipeline not ready, skipping frame");
        return;
    }

    cv_bridge::CvImagePtr cv_ptr;
    try {
        cv_ptr = cv_bridge::toCvCopy(msg, "bgr8");
    } catch (cv_bridge::Exception& e) {
        ROS_ERROR("cv_bridge exception: %s", e.what());
        return;
    }

    cv::Mat bgr = cv_ptr->image;

    // 确保尺寸一致
    if (bgr.cols != STREAM_WIDTH || bgr.rows != STREAM_HEIGHT) {
        cv::resize(bgr, bgr, cv::Size(STREAM_WIDTH, STREAM_HEIGHT));
    }

    // BGR -> I420 转换
    cv::Mat i420;
    cv::cvtColor(bgr, i420, cv::COLOR_BGR2YUV_I420);

    // libyuv
    
    // cv::cuda::GpuMat bgr_gpu, i420_gpu;
    // bgr_gpu.upload(bgr);
    // cv::cuda::cvtColor(bgr_gpu, i420_gpu, cv::COLOR_BGR2YUV_I420);

    // 分配 GStreamer buffer
    GstBuffer *buffer = gst_buffer_new_allocate(nullptr, STREAM_WIDTH * STREAM_HEIGHT * 3 / 2, nullptr);
    if (!buffer) {
        ROS_ERROR("Failed to allocate GStreamer buffer");
        return;
    }

    GstMapInfo map;
    if (gst_buffer_map(buffer, &map, GST_MAP_WRITE)) {
        memcpy(map.data, i420.data, map.size);
        gst_buffer_unmap(buffer, &map);

        // 设置时间戳
        GST_BUFFER_PTS(buffer) = gst_util_uint64_scale(gst_clock_get_time(gst_system_clock_obtain()), 1, GST_SECOND);
        
        // 推送到 appsrc
        GstFlowReturn ret = gst_app_src_push_buffer(GST_APP_SRC(appsrc), buffer);
        if (ret != GST_FLOW_OK) {
            ROS_WARN_THROTTLE(5, "Failed to push buffer to appsrc: %d", ret);
        }
    } else {
        gst_buffer_unref(buffer);
        ROS_ERROR("Failed to map GStreamer buffer");
    }
}

// GStreamer主循环线程函数
void gst_main_loop() {
    loop = g_main_loop_new(nullptr, FALSE);
    if (loop) {
        g_main_loop_run(loop);
    }
}

// 媒体配置回调函数
static void media_configure(GstRTSPMediaFactory *factory, GstRTSPMedia *media, gpointer user_data) {
    GstElement *element, *appsrc_elem;
    element = gst_rtsp_media_get_element(media);
    appsrc_elem = gst_bin_get_by_name(GST_BIN(element), "mysrc");

    if (appsrc_elem) {
        // 配置 appsrc
        g_object_set(appsrc_elem,
            "stream-type", 0,
            "format", GST_FORMAT_TIME,
            "is-live", TRUE,
            "do-timestamp", TRUE,
            NULL);

        // 设置 caps 为 I420
        GstCaps *caps = gst_caps_new_simple("video/x-raw",
            "format", G_TYPE_STRING, "I420",
            "width", G_TYPE_INT, STREAM_WIDTH,
            "height", G_TYPE_INT, STREAM_HEIGHT,
            "framerate", GST_TYPE_FRACTION, STREAM_FRAMERATE, 1,
            NULL);
        gst_app_src_set_caps(GST_APP_SRC(appsrc_elem), caps);
        gst_caps_unref(caps);

        // 保存全局 appsrc 引用
        if (appsrc) gst_object_unref(appsrc);
        appsrc = GST_ELEMENT(gst_object_ref(appsrc_elem));

        gst_ready = true; // pipeline 配置完成
        ROS_INFO("appsrc configured and ready");
        
        // 现在可以开始订阅图像话题了
        if (global_nh && it) {
            std::string image_topic = "detection_image_osd";
            global_nh->param("image_topic", image_topic, image_topic);
            image_sub = it->subscribe(image_topic, 1, imageCallback);
            ROS_INFO_STREAM("Subscribed to: " << image_topic);
        }
    }

    if (appsrc_elem) gst_object_unref(appsrc_elem);
    gst_object_unref(element);
}

// 初始化 RTSP 服务器
bool init_rtsp_server() {
    gst_init(nullptr, nullptr);

    server = gst_rtsp_server_new();
    if (!server) {
        ROS_ERROR("Failed to create RTSP server");
        return false;
    }

    g_object_set(server,
        "service", DEFAULT_RTSP_PORT,
        "address", Address,
        NULL);

    factory = gst_rtsp_media_factory_new();
    if (!factory) {
        ROS_ERROR("Failed to create RTSP media factory");
        return false;
    }

    // pipeline launch
    gst_rtsp_media_factory_set_launch(factory,
        "( appsrc name=mysrc is-live=true do-timestamp=true !  "
        "nvvideoconvert ! nvv4l2h264enc bitrate=1000000 maxperf-enable=1 insert-sps-pps=true preset-level=1 profile=0 iframeinterval=15 ! "
        "h264parse ! rtph264pay name=pay0 pt=96 )");

    gst_rtsp_media_factory_set_shared(factory, TRUE);
    g_signal_connect(factory, "media-configure", (GCallback)media_configure, nullptr);

    GstRTSPMountPoints *mounts = gst_rtsp_server_get_mount_points(server);
    gst_rtsp_mount_points_add_factory(mounts, DEFAULT_MOUNT_POINT, factory);
    g_object_unref(mounts);

    gst_running = true;
    gst_thread = std::thread(gst_main_loop);

    std::this_thread::sleep_for(std::chrono::milliseconds(500));

    if (gst_rtsp_server_attach(server, nullptr) == 0) {
        ROS_ERROR("Failed to attach RTSP server to main context");
        return false;
    }

    ROS_INFO_STREAM("RTSP stream available at rtsp://" << Address << ":" << DEFAULT_RTSP_PORT << DEFAULT_MOUNT_POINT);
    ROS_INFO("Waiting for client connection to initialize pipeline...");
    return true;
}

int main(int argc, char** argv) {
    ros::init(argc, argv, "rtsp_streamer");
    ros::NodeHandle nh;
    global_nh = &nh;

    // 初始化 image_transport
    it = new image_transport::ImageTransport(nh);

    if (!init_rtsp_server()) {
        ROS_ERROR("Failed to initialize RTSP server");
        delete it;
        return -1;
    }

    ros::spin();

    // 清理
    if (loop) g_main_loop_quit(loop);
    if (gst_thread.joinable()) gst_thread.join();

    if (appsrc) gst_object_unref(appsrc);
    if (factory) gst_object_unref(factory);
    if (server) gst_object_unref(server);
    if (loop) g_main_loop_unref(loop);

    delete it;
    gst_deinit();
    return 0;
}