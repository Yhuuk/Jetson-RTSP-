#include <ros/ros.h>
#include <image_transport/image_transport.h>
#include <cv_bridge/cv_bridge.h>

#include "vision_general_config.h"

#include <gst/gst.h>
#include <gst/app/gstappsrc.h>
#include <gst/rtsp-server/rtsp-server.h>
#include <gst/rtsp/gstrtsptransport.h>
#include <gst/video/video.h>


#include <opencv2/opencv.hpp>

#include <thread>
#include <chrono>
#include <atomic>
#include <mutex>
#include <condition_variable>
#include <sstream>
#include <string>
#include <limits>
#include <cstddef>
#include <cstdint>
#include <cstring>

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


#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <stdio.h>
#include <iostream>
#include <fstream>
#include <sstream>
#include <string>
#include <openssl/sha.h>
#include <memory>
#include <stdexcept>
#include <array>

// -------------------- I420 内存布局与安全复制 --------------------
// 实现保留在本 CPP 内，无需额外的 I420 辅助头文件。
namespace auto_i420 {

// OpenCV 的 I420 数据是紧凑的 Y、U、V 三个平面。GStreamer 可以为每行
// 添加对齐字节；这些字节仅影响内存布局，不会改变视频的可见宽高。
// 在创建媒体会话时建立并校验布局，稳定推流时不再重复计算布局。
class I420CopyLayout {
public:
    I420CopyLayout() : valid_(false), source_bytes_(0), destination_bytes_(0), compact_(false) {
        for (std::size_t plane = 0; plane < 3; ++plane) {
            offsets_[plane] = strides_[plane] = row_bytes_[plane] = rows_[plane] = 0;
        }
    }

    static bool Create(std::size_t width, std::size_t height,
                       std::size_t destination_bytes,
                       const std::size_t offsets[3],
                       const std::ptrdiff_t strides[3],
                       I420CopyLayout& output, std::string* error = NULL) {
        output = I420CopyLayout();
        if (error) error->clear();
        if (!offsets || !strides) return Fail(error, "missing plane layout");
        if (width == 0 || height == 0 || (width % 2) != 0 || (height % 2) != 0)
            return Fail(error, "I420 requires nonzero even width and height");

        I420CopyLayout plan;
        plan.destination_bytes_ = destination_bytes;
        plan.row_bytes_[0] = width;
        plan.row_bytes_[1] = plan.row_bytes_[2] = width / 2;
        plan.rows_[0] = height;
        plan.rows_[1] = plan.rows_[2] = height / 2;

        std::size_t source_plane_bytes[3];
        std::size_t ends[3];
        for (std::size_t plane = 0; plane < 3; ++plane) {
            if (!Multiply(plan.row_bytes_[plane], plan.rows_[plane], source_plane_bytes[plane]))
                return Fail(error, "source plane size overflow");
            if (!Add(plan.source_bytes_, source_plane_bytes[plane], plan.source_bytes_))
                return Fail(error, "source frame size overflow");
            if (strides[plane] <= 0 ||
                static_cast<std::size_t>(strides[plane]) < plan.row_bytes_[plane])
                return Fail(error, "plane stride is smaller than the visible row");
            plan.offsets_[plane] = offsets[plane];
            plan.strides_[plane] = static_cast<std::size_t>(strides[plane]);

            std::size_t plane_bytes;
            if (!Multiply(plan.strides_[plane], plan.rows_[plane], plane_bytes) ||
                !Add(plan.offsets_[plane], plane_bytes, ends[plane]))
                return Fail(error, "destination plane size overflow");
            if (ends[plane] > destination_bytes)
                return Fail(error, "destination plane exceeds buffer capacity");
        }
        // 禁止 plane（包括行尾 padding）重叠，避免一次复制覆盖另一个 plane。
        for (std::size_t first = 0; first < 3; ++first) {
            for (std::size_t second = first + 1; second < 3; ++second) {
                if (plan.offsets_[first] < ends[second] && plan.offsets_[second] < ends[first])
                    return Fail(error, "destination planes overlap");
            }
        }

        plan.compact_ = destination_bytes == plan.source_bytes_ &&
            offsets[0] == 0 && offsets[1] == source_plane_bytes[0] &&
            offsets[2] == source_plane_bytes[0] + source_plane_bytes[1] &&
            plan.strides_[0] == plan.row_bytes_[0] &&
            plan.strides_[1] == plan.row_bytes_[1] &&
            plan.strides_[2] == plan.row_bytes_[2];
        plan.valid_ = true;
        output = plan;
        return true;
    }

    std::size_t source_bytes() const { return source_bytes_; }
    std::size_t destination_bytes() const { return destination_bytes_; }
    bool compact() const { return compact_; }

    bool Copy(const std::uint8_t* source, std::size_t source_capacity,
              std::uint8_t* destination, std::size_t destination_capacity,
              std::string* error = NULL) const {
        if (error) error->clear();
        if (!valid_) return Fail(error, "copy plan has not been initialized");
        if (!source || !destination) return Fail(error, "missing frame buffer");
        if (source_capacity < source_bytes_ || destination_capacity < destination_bytes_)
            return Fail(error, "frame buffer capacity is insufficient");

        // 非紧凑布局需要清零 padding，源与目标不能共享或重叠这块内存。
        const std::uintptr_t source_address = reinterpret_cast<std::uintptr_t>(source);
        const std::uintptr_t destination_address = reinterpret_cast<std::uintptr_t>(destination);
        if (source_address <= destination_address) {
            if (destination_address - source_address < source_bytes_)
                return Fail(error, "source and destination buffers overlap");
        } else if (source_address - destination_address < destination_bytes_) {
            return Fail(error, "source and destination buffers overlap");
        }

        // 640x512、1280x720 等无需行对齐补齐的布局，保留一次 memcpy 快路径。
        if (compact_) {
            std::memcpy(destination, source, source_bytes_);
            return true;
        }

        // 清零行尾、plane 间隙和尾部 padding，避免发送未初始化的内存。
        std::memset(destination, 0, destination_bytes_);
        std::size_t source_offset = 0;
        for (std::size_t plane = 0; plane < 3; ++plane) {
            std::uint8_t* destination_row = destination + offsets_[plane];
            for (std::size_t row = 0; row < rows_[plane]; ++row) {
                std::memcpy(destination_row, source + source_offset, row_bytes_[plane]);
                source_offset += row_bytes_[plane];
                destination_row += strides_[plane];
            }
        }
        return true;
    }

private:
    static bool Fail(std::string* error, const char* message) {
        if (error) *error = message;
        return false;
    }
    static bool Multiply(std::size_t left, std::size_t right, std::size_t& result) {
        if (right != 0 && left > std::numeric_limits<std::size_t>::max() / right) return false;
        result = left * right;
        return true;
    }
    static bool Add(std::size_t left, std::size_t right, std::size_t& result) {
        if (left > std::numeric_limits<std::size_t>::max() - right) return false;
        result = left + right;
        return true;
    }

    bool valid_;
    std::size_t source_bytes_;
    std::size_t destination_bytes_;
    bool compact_;
    std::size_t offsets_[3];
    std::size_t strides_[3];
    std::size_t row_bytes_[3];
    std::size_t rows_[3];
};

inline bool CopyCompactI420(const I420CopyLayout& layout,
                            const std::uint8_t* source, std::size_t source_capacity,
                            std::uint8_t* destination, std::size_t destination_capacity,
                            std::string* error = NULL) {
    return layout.Copy(source, source_capacity, destination, destination_capacity, error);
}

} // namespace auto_i420

int is_being_traced() {
    FILE *f = fopen("/proc/self/status", "r");
    if (!f) return 0;

    char line[256];
    while (fgets(line, sizeof(line), f)) {
        if (strncmp(line, "TracerPid:", 10) == 0) {
            int tracer_pid = atoi(line + 10);
            fclose(f);
            return tracer_pid != 0;
        }
    }

    fclose(f);
    return 0;
}

// 读取指定路径下的内容
std::string read_file(const std::string& path) {
    std::ifstream file(path);
    if (!file.is_open()) return "";
    std::string content;
    std::getline(file, content);
    return content;
}

// 计算 SHA256 哈希（返回 hex 字符串）
std::string sha256(const std::string& data) {
    unsigned char hash[SHA256_DIGEST_LENGTH];
    SHA256((unsigned char*)data.c_str(), data.size(), hash);
    std::stringstream ss;
    for (int i = 0; i < SHA256_DIGEST_LENGTH; ++i)
        ss << std::hex << std::uppercase << (int)hash[i];
    return ss.str();
}

std::string get_nvme_serial() {
    const char* cmd = "sudo nvme id-ctrl /dev/nvme0 | grep 'sn' | awk '{print $3}'";
    FILE* pipe = popen(cmd, "r");
    if (!pipe) return "ERROR";

    char buffer[128];
    std::string result = "";
    while (fgets(buffer, sizeof(buffer), pipe)) {
        result += buffer;
    }
    pclose(pipe);

    // 清理结尾换行符
    result.erase(result.find_last_not_of(" \n\r\t")+1);
    return result;
}

bool verify_hardware() {
    // 读取序列号
    std::string jetson_serial = read_file("/proc/device-tree/serial-number");
    std::string disk_serial = get_nvme_serial();

    if (jetson_serial.empty() || disk_serial.empty()) {
        // std::cerr << "无法读取序列号\n";
        return false;
    }

    // 合并字符串再 hash
    std::string combined = jetson_serial + "|" + disk_serial;
    std::string hash = sha256(combined);

    const std::string expected_hash = "838D14B89CB3B64821C846A6518BC57742D45D60B53DF45215224E803B99F7";

    // std::cout << "Jetson Serial: " << jetson_serial << std::endl;
    // std::cout << "SSD Serial: " << disk_serial << std::endl;
    // std::cout << "hash: " << hash << std::endl;

    return hash == expected_hash;
}


// -------------------- GStreamer 全局变量 --------------------
// appsrc 是 C++ 代码向 GStreamer 管线“喂原始图像”的入口。
// RTSP 客户端连接后，GStreamer 才会真正创建媒体 pipeline，media_configure() 里才能拿到 appsrc。
GstRTSPServer     *server  = nullptr;
GstRTSPMediaFactory *factory = nullptr;
GMainLoop         *loop    = nullptr;
std::thread        gst_thread;
std::atomic<bool>  gst_running{false};
std::atomic<bool>  gst_ready{false};
std::mutex         appsrc_mutex;        // 只保护会话快照；绝不跨阻塞 push 持有此锁
std::atomic<bool>  shutting_down{false};
guint              server_source_id = 0;
guint              resolution_source_id = 0;

// 宽高打包为一个原子值，避免两次独立读写得到“旧宽度 + 新高度”。
guint64 dimensions_key(guint32 width, guint32 height)
{
    return (static_cast<guint64>(width) << 32) | height;
}
std::atomic<guint64> requested_dimensions{0};
std::atomic<guint64> configured_dimensions{0};
std::atomic<guint64> media_generation{0};
std::atomic<guint64> push_epoch{0};   // 每次新媒体连接均递增，重置推流线程的帧间隔跟踪

// 每个 factory / media 使用不可变的尺寸配置。输入切换时创建新配置，
// 不在正在编码的 pipeline 上修改宽高，防止 caps、buffer 与编码器尺寸不一致。
struct StreamFormat;
struct MediaSession;
std::shared_ptr<MediaSession> active_session;

// 独立推流线程。ROS 回调不直接 push GStreamer，避免推流链路影响 ROS 图像接收。
std::thread        streaming_thread;
std::atomic<bool>  streaming_thread_running{false};

// -------------------- 推流参数 --------------------
const int DEFAULT_STREAM_FRAMERATE = VISION_FRAME_RATE_;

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

// 保留旧启动参数兼容性；当前已验证版本的 appsrc 始终使用一帧阻塞队列。
int         g_queue_buffers = 1;

// RTP 单包大小。数传链路上适当降低 MTU 能减少 IP 分片，兼容性通常更好。
int         g_rtp_mtu = 1200;             // 减少数传网络上的 IP 分片概率

// 关键帧间隔。0 表示参数加载后自动设为 g_stream_framerate，也就是约 1 秒一个关键帧。
// 关键帧越频繁，播放器起播/恢复更快，但码率开销稍大。
int         g_iframe_interval = 0;         // 默认在参数加载后设为 1 秒一个关键帧
bool        g_auto_framerate = false;      // 按 ROS 输入新帧节奏推流，兼容 30/50fps 热成像

struct StreamFormat
{
    int width = 0;
    int height = 0;
    GstVideoInfo video_info;
    auto_i420::I420CopyLayout copy_layout;
};

struct MediaSession
{
    GstElement *source = nullptr;      // 自有引用，允许推流线程安全持有旧会话快照
    GstRTSPMedia *media = nullptr;
    std::shared_ptr<const StreamFormat> format;
    guint64 generation = 0;
    guint64 minimum_sequence = 0;     // 新连接只接收连接之后到达的新帧，避免残留画面
    std::atomic<bool> active{true};
    std::mutex timestamp_mutex;
    GstClockTime next_timestamp = 0;
    guint64 next_frame_index = 0;

    ~MediaSession()
    {
        if (source) gst_object_unref(source);
        if (media) g_object_unref(media);
    }
};

struct FactoryConfig
{
    std::shared_ptr<const StreamFormat> format;
    guint64 generation;
};

// -------------------- ROS 全局变量 --------------------
image_transport::Subscriber       image_sub;
image_transport::ImageTransport  *it        = nullptr;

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
//   queue_buffers     保留参数兼容性；实际 appsrc 队列继续固定为一帧。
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

bool valid_image_message(const sensor_msgs::ImageConstPtr &msg)
{
    // 不枚举分辨率。当前 BGR -> I420 路径要求非零、偶数宽高；
    // OpenCV / GstVideoInfo 使用 int 表示尺寸，因此先拒绝溢出及残缺消息。
    if (!msg || msg->width == 0 || msg->height == 0 ||
        (msg->width & 1) || (msg->height & 1) ||
        msg->width > static_cast<guint32>(std::numeric_limits<int>::max()) ||
        msg->height > static_cast<guint32>(std::numeric_limits<int>::max()) ||
        msg->step == 0 ||
        static_cast<guint64>(msg->step) * msg->height != msg->data.size()) {
        ROS_WARN_THROTTLE(5, "Skipping invalid image: I420 requires positive even dimensions and complete data");
        return false;
    }
    try {
        const size_t row_bytes = static_cast<size_t>(msg->width) *
                                 CV_ELEM_SIZE(cv_bridge::getCvType(msg->encoding));
        if (row_bytes > msg->step) {
            ROS_WARN_THROTTLE(5, "Skipping image: step is smaller than a pixel row");
            return false;
        }
    } catch (const cv_bridge::Exception &e) {
        ROS_WARN_THROTTLE(5, "Skipping unsupported image encoding: %s", e.what());
        return false;
    }
    return true;
}

std::shared_ptr<const StreamFormat> make_stream_format(guint32 width, guint32 height)
{
    std::shared_ptr<StreamFormat> result = std::make_shared<StreamFormat>();
    result->width = static_cast<int>(width);
    result->height = static_cast<int>(height);
    gst_video_info_init(&result->video_info);
    if (!gst_video_info_set_format(&result->video_info, GST_VIDEO_FORMAT_I420,
                                   result->width, result->height)) {
        ROS_ERROR("Cannot represent I420 resolution %ux%u", width, height);
        return nullptr;
    }
    result->video_info.fps_n = g_stream_framerate;
    result->video_info.fps_d = 1;
    result->video_info.par_n = 1;
    result->video_info.par_d = 1;
    // OpenCV BGR2YUV_I420 使用 BT.601 limited range；不能让 GstVideoInfo
    // 按720p/1080p高度自动标成 BT.709，否则播放器/转换器可能错误解释颜色。
    if (!gst_video_colorimetry_from_string(&result->video_info.colorimetry, "bt601")) {
        ROS_ERROR("Failed to configure I420 BT.601 colorimetry");
        return nullptr;
    }

    // GstVideoInfo 的平面 stride/offset 包含内存对齐。例如 854 像素宽
    // 不能直接用 W*H*3/2 memcpy；按标准布局复制，同时保留可见宽高。
    size_t offsets[3];
    ptrdiff_t strides[3];
    for (int plane = 0; plane < 3; ++plane) {
        offsets[plane] = GST_VIDEO_INFO_PLANE_OFFSET(&result->video_info, plane);
        strides[plane] = GST_VIDEO_INFO_PLANE_STRIDE(&result->video_info, plane);
    }
    std::string error;
    if (!auto_i420::I420CopyLayout::Create(width, height,
            GST_VIDEO_INFO_SIZE(&result->video_info), offsets, strides,
            result->copy_layout, &error)) {
        ROS_ERROR("Invalid I420 layout for %ux%u: %s", width, height, error.c_str());
        return nullptr;
    }
    return result;
}

// -------------------- 图像回调 --------------------
// 回调只保存最新 ROS 图像，不直接做颜色转换和 GStreamer push。
// 这样网络抖动、播放器重连或编码器短暂阻塞时，不会拖慢 ROS 回调线程。
void imageCallback(const sensor_msgs::ImageConstPtr &msg)
{
    if (!valid_image_message(msg)) {
        return;
    }
    {
        std::lock_guard<std::mutex> lock(latest_frame_mutex);
        latest_image_msg = msg;
        latest_image_seq += 1;
        latest_image_arrival = std::chrono::steady_clock::now();
        const guint64 input_size = dimensions_key(msg->width, msg->height);
        requested_dimensions.store(input_size);
        if (configured_dimensions.load() != 0 &&
            configured_dimensions.load() != input_size) {
            // 尺寸变化时立即停送旧管线；实际重建由 GLib 控制回调执行。
            // ROS 回调不等待网络、编码器或媒体关闭，继续只缓存最新帧。
            gst_ready.store(false);
        }
    }
    latest_frame_cv.notify_one();

    if (is_being_traced()){
        exit(1);
    }
}

bool pushImageToAppsrc(const sensor_msgs::ImageConstPtr &msg,
                       GstClockTime frame_duration, guint64 sequence)
{
    if (!gst_ready.load()) {
        return false;
    }

    if (frame_duration == 0) {
        frame_duration = GST_SECOND / g_stream_framerate;
    }

    std::shared_ptr<MediaSession> session;
    {
        std::lock_guard<std::mutex> lock(appsrc_mutex);
        session = active_session;
    }

    if (!session || !session->active.load() || sequence <= session->minimum_sequence ||
        session->generation != media_generation.load() ||
        msg->width != static_cast<guint32>(session->format->width) ||
        msg->height != static_cast<guint32>(session->format->height)) {
        return false;
    }

    cv_bridge::CvImagePtr cv_ptr;
    try {
        // 当前输入按 bgr8 处理。如果上游已经是 I420/NV12，可以进一步优化掉这一步 CPU 转换。
        cv_ptr = cv_bridge::toCvCopy(msg, "bgr8");
    } catch (cv_bridge::Exception &e) {
        ROS_ERROR_THROTTLE(5, "cv_bridge exception: %s", e.what());
        return false;
    } catch (const cv::Exception &e) {
        ROS_ERROR_THROTTLE(5, "BGR conversion failed: %s", e.what());
        return false;
    }

    cv::Mat bgr = cv_ptr->image;

    // auto 分辨率：保留原尺寸，绝不通过 resize 掩盖消息与配置的错误。
    if (bgr.cols != session->format->width || bgr.rows != session->format->height) {
        ROS_ERROR_THROTTLE(5, "Converted image dimensions do not match the active media");
        return false;
    }

    // BGR -> I420。
    // appsrc caps 声明输入是 I420，因此这里先在 CPU 上完成颜色空间转换。
    // 后面的 nvvideoconvert 会把 I420 转成 Jetson 编码器更适合的 NVMM/NV12。
    cv::Mat i420;
    try {
        cv::cvtColor(bgr, i420, cv::COLOR_BGR2YUV_I420);
        if (!i420.isContinuous()) i420 = i420.clone();
    } catch (const cv::Exception &e) {
        ROS_ERROR_THROTTLE(5, "I420 conversion failed: %s", e.what());
        return false;
    }

    // 使用该媒体的标准 I420 布局大小，尺寸切换不会改变旧媒体的配置。
    const gsize frame_data_size = GST_VIDEO_INFO_SIZE(&session->format->video_info);
    GstBuffer *buffer = gst_buffer_new_allocate(nullptr, frame_data_size, nullptr);
    if (!buffer) {
        ROS_ERROR("Failed to allocate GStreamer buffer");
        return false;
    }

    bool pushed = false;
    GstMapInfo map;
    if (gst_buffer_map(buffer, &map, GST_MAP_WRITE)) {
        std::string error;
        if (!auto_i420::CopyCompactI420(session->format->copy_layout,
                i420.data, i420.total() * i420.elemSize(), map.data, map.size, &error)) {
            ROS_ERROR("Cannot copy I420 frame: %s", error.c_str());
            gst_buffer_unmap(buffer, &map);
            gst_buffer_unref(buffer);
            return false;
        }

        gst_buffer_unmap(buffer, &map);

        // 转换过程中可能已断连或切换尺寸。丢弃该旧会话帧，避免送入新媒体。
        if (!gst_ready.load() || !session->active.load() ||
            session->generation != media_generation.load() ||
            requested_dimensions.load() != dimensions_key(msg->width, msg->height)) {
            gst_buffer_unref(buffer);
            return false;
        }

        // 使用推流线程计算出的帧间隔生成 PTS/DTS/DURATION。
        // 不使用 do-timestamp=true 的自动时间戳，是为了自适应帧率和重连时更可控。
        GstClockTime timestamp = 0;
        guint64 frame_index = 0;
        {
            std::lock_guard<std::mutex> lock(session->timestamp_mutex);
            timestamp = session->next_timestamp;
            frame_index = session->next_frame_index;
            session->next_timestamp += frame_duration;
            session->next_frame_index += 1;
        }

        GST_BUFFER_PTS(buffer)        = timestamp;
        GST_BUFFER_DTS(buffer)        = timestamp;
        GST_BUFFER_DURATION(buffer)   = frame_duration;
        GST_BUFFER_OFFSET(buffer)     = frame_index;
        GST_BUFFER_OFFSET_END(buffer) = frame_index + 1;

        // 保留现已验证的 block=TRUE + 一帧队列。只有推流线程可能等待，
        // ROS 仍只缓存最新帧。切换/退出时 EOS 会唤醒等待中的 push。
        GstFlowReturn ret = gst_app_src_push_buffer(GST_APP_SRC(session->source), buffer);
        if (ret != GST_FLOW_OK) {
            if (session->active.load() && !shutting_down.load()) {
                ROS_WARN_THROTTLE(5, "Failed to push buffer to appsrc: %d", ret);
            }
        } else {
            pushed = true;
        }
    } else {
        gst_buffer_unref(buffer);
        ROS_ERROR("Failed to map GStreamer buffer");
    }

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
// 仅在 auto_framerate=true 时启用；保留当前默认的固定帧率策略。
void streaming_loop_auto()
{
    guint64 last_pushed_seq = 0;
    guint64 last_epoch = 0;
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

        // 新媒体的时间戳从零开始，帧间隔估算也必须重新开始。
        // ROS 序号保持单调，不能在断连时清零后与上一会话序号碰撞。
        const guint64 epoch = push_epoch.load();
        if (epoch != last_epoch) {
            last_epoch = epoch;
            last_pushed_seq = 0;
            last_pushed_arrival = std::chrono::steady_clock::time_point();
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
            pushImageToAppsrc(msg, frame_duration, seq);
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
        guint64 seq = 0;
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
            seq = latest_image_seq;
        }

        if (msg) {
            pushImageToAppsrc(msg, frame_duration, seq);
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
    // 保留已有参数和默认值；分辨率 auto 与此帧率选择相互独立。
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
    if (loop) {
        g_main_loop_run(loop);
    }
}

// -------------------- 媒体 unprepared 回调 --------------------
// 当最后一个客户端断开，媒体 pipeline 被 unprepare 时触发
static void media_unprepared(GstRTSPMedia *media, gpointer user_data)
{
    (void)user_data;
    std::shared_ptr<MediaSession> old_session;
    {
        std::lock_guard<std::mutex> lock(appsrc_mutex);
        // 旧媒体的迟到回调不能停止新媒体或释放新 appsrc。
        if (active_session && active_session->media == media) {
            gst_ready.store(false);
            active_session->active.store(false);
            old_session.swap(active_session);
        }
    }
    if (old_session) {
        ROS_INFO("RTSP media unprepared, stopping its frame push");
    }
    // 输入订阅常驻，用于发现下一次尺寸；无客户端时仍不转换、不编码。
    // 不清零 ROS 序号；新媒体的 minimum_sequence 会过滤连接前的缓存帧。
    latest_frame_cv.notify_all();
}

// -------------------- 媒体 configure 回调 --------------------
// factory 携带不可变的尺寸配置。此回调可能运行在 RTSP 工作线程，
// 因此最后发布会话时必须再次核对 generation，拒绝重建期间迟到的旧媒体。
static void media_configure(GstRTSPMediaFactory *media_factory,
                            GstRTSPMedia *media, gpointer user_data)
{
    (void)media_factory;
    const FactoryConfig &config = *static_cast<FactoryConfig *>(user_data);
    GstElement *element = gst_rtsp_media_get_element(media);
    if (!element) {
        ROS_ERROR("Failed to get RTSP media element");
        return;
    }
    GstElement *source = gst_bin_get_by_name(GST_BIN(element), "mysrc");
    if (!source) {
        ROS_ERROR("Failed to get appsrc element from media pipeline");
        gst_object_unref(element);
        return;
    }

    std::shared_ptr<MediaSession> session = std::make_shared<MediaSession>();
    session->source = source; // 接管 gst_bin_get_by_name 返回的引用
    session->media = GST_RTSP_MEDIA(g_object_ref(media));
    session->format = config.format;
    session->generation = config.generation;

    // 保留当前版本实际使用的一帧阻塞队列，不新增 leaky queue。
    // max-bytes 跟随本媒体的对齐后 I420 大小，不受其他媒体切换影响。
    g_object_set(source,
                 "stream-type", 0,
                 "format", GST_FORMAT_TIME,
                 "is-live", TRUE,
                 "do-timestamp", FALSE,
                 "block", TRUE,
                 "max-bytes", static_cast<guint64>(GST_VIDEO_INFO_SIZE(&config.format->video_info)),
                 nullptr);
    GstCaps *caps = gst_video_info_to_caps(&config.format->video_info);
    if (!caps) {
        ROS_ERROR("Failed to create appsrc video caps");
        session->active.store(false);
        gst_app_src_end_of_stream(GST_APP_SRC(source));
        gst_object_unref(element);
        return;
    }
    gst_app_src_set_caps(GST_APP_SRC(source), caps);
    gst_caps_unref(caps);
    g_signal_connect(media, "unprepared", G_CALLBACK(media_unprepared), nullptr);

    // 等待连接之后的新帧，避免上游停帧后重连播放上次缓存画面。
    {
        std::lock_guard<std::mutex> lock(latest_frame_mutex);
        session->minimum_sequence = latest_image_seq;
    }
    bool accepted = false;
    {
        std::lock_guard<std::mutex> lock(appsrc_mutex);
        const guint64 size = dimensions_key(config.format->width, config.format->height);
        if (!shutting_down.load() && config.generation == media_generation.load() &&
            size == configured_dimensions.load() && size == requested_dimensions.load() &&
            !active_session) {
            active_session = session;
            push_epoch.fetch_add(1);
            gst_ready.store(true);
            accepted = true;
        }
    }
    if (accepted) {
        ROS_INFO("appsrc ready: %dx%d, blocking one-frame queue",
                 config.format->width, config.format->height);
        latest_frame_cv.notify_all();
    } else {
        // 只结束自身；不能把新媒体的 gst_ready 清掉，也不能复活旧管线。
        session->active.store(false);
        gst_app_src_end_of_stream(GST_APP_SRC(source));
    }
    gst_object_unref(element);
}

static void destroy_factory_config(gpointer data, GClosure *)
{
    delete static_cast<FactoryConfig *>(data);
}

GstRTSPMediaFactory *make_media_factory(const std::shared_ptr<const StreamFormat> &format,
                                       guint64 generation)
{
    GstRTSPMediaFactory *new_factory = gst_rtsp_media_factory_new();
    if (!new_factory) return nullptr;

    // 保留当前硬件编码、码率、GOP、无 B 帧、SPS/PPS 与 RTP 参数。
    // 输入 I420 与输出 NVMM/NV12 使用同一宽高，不进行缩放。
    std::ostringstream launch;
    launch << "( appsrc name=mysrc is-live=true do-timestamp=false format=time ! "
           << "nvvideoconvert ! "
           << "video/x-raw(memory:NVMM),format=NV12,colorimetry=bt601,width=" << format->width
           << ",height=" << format->height
           << ",framerate=" << g_stream_framerate << "/1 ! "
           << "nvv4l2h264enc bitrate=" << g_encoder_bitrate
           << " control-rate=1 maxperf-enable=1 preset-level=1 profile=0"
           << " num-B-Frames=0 insert-aud=true insert-sps-pps=true"
           << " iframeinterval=" << g_iframe_interval << " ! "
           << "h264parse ! video/x-h264,stream-format=byte-stream,alignment=au ! "
           << "rtph264pay config-interval=1 mtu=" << g_rtp_mtu
           << " name=pay0 pt=96 )";
    gst_rtsp_media_factory_set_launch(new_factory, launch.str().c_str());
    // 同时允许 UDP 与 TCP interleaved，由拉流客户端在 RTSP SETUP 时选择。
    gst_rtsp_media_factory_set_protocols(new_factory,
        static_cast<GstRTSPLowerTrans>(GST_RTSP_LOWER_TRANS_UDP | GST_RTSP_LOWER_TRANS_TCP));
    gst_rtsp_media_factory_set_shared(new_factory, TRUE);

    FactoryConfig *config = new FactoryConfig{format, generation};
    g_signal_connect_data(new_factory, "media-configure", G_CALLBACK(media_configure),
                          config, destroy_factory_config, GConnectFlags(0));
    return new_factory;
}

std::shared_ptr<MediaSession> detach_active_session()
{
    std::shared_ptr<MediaSession> old_session;
    {
        std::lock_guard<std::mutex> lock(appsrc_mutex);
        gst_ready.store(false);
        if (active_session) active_session->active.store(false);
        old_session.swap(active_session);
    }
    latest_frame_cv.notify_all();
    return old_session;
}

void close_rtsp_clients()
{
    if (!server) return;
    // nullptr filter 返回带引用的客户端快照。close 必须放在 server 锁外，
    // 否则 close 触发的清理可能再次访问 server 而死锁。
    GList *clients = gst_rtsp_server_client_filter(server, nullptr, nullptr);
    for (GList *item = clients; item; item = item->next) {
        gst_rtsp_client_close(GST_RTSP_CLIENT(item->data));
        g_object_unref(item->data);
    }
    g_list_free(clients);
}

// 仅在 GLib 控制线程（或启动阶段尚未创建线程时）调用。
// 更换整个 factory，避免 shared factory 的缓存继续返回旧分辨率媒体。
bool install_stream_format(const std::shared_ptr<const StreamFormat> &format)
{
    const guint64 generation = media_generation.load() + 1;
    GstRTSPMediaFactory *new_factory = make_media_factory(format, generation);
    if (!new_factory) {
        ROS_ERROR("Failed to create RTSP media factory");
        return false;
    }

    GstRTSPMountPoints *mounts = gst_rtsp_server_get_mount_points(server);
    if (factory) gst_rtsp_mount_points_remove_factory(mounts, DEFAULT_MOUNT_POINT);

    std::shared_ptr<MediaSession> old_session;
    {
        std::lock_guard<std::mutex> lock(appsrc_mutex);
        // 先使旧 configure 失效，再释放锁并关闭 GStreamer 媒体。
        gst_ready.store(false);
        media_generation.store(generation);
        configured_dimensions.store(dimensions_key(format->width, format->height));
        if (active_session) active_session->active.store(false);
        old_session.swap(active_session);
    }

    // EOS 设置 appsrc 的结束标志并唤醒 block=TRUE 中等待的 push。
    // 不能先 join 推流线程，也不能在 appsrc_mutex 内调用关闭/反初始化。
    if (old_session) gst_app_src_end_of_stream(GST_APP_SRC(old_session->source));
    if (factory) close_rtsp_clients();
    if (old_session) gst_rtsp_media_unprepare(old_session->media);

    // mount 接管一份引用；全局 factory 另外保留 new() 的自有引用。
    gst_rtsp_mount_points_add_factory(mounts, DEFAULT_MOUNT_POINT,
                                     GST_RTSP_MEDIA_FACTORY(g_object_ref(new_factory)));
    g_object_unref(mounts);
    if (factory) g_object_unref(factory);
    factory = new_factory;
    ROS_INFO("Auto resolution configured: %dx%d, I420 buffer=%zu bytes",
             format->width, format->height,
             static_cast<size_t>(GST_VIDEO_INFO_SIZE(&format->video_info)));
    if (generation > 1) {
        ROS_INFO("Resolution changed: reconnect clients to the same RTSP URL");
    }
    latest_frame_cv.notify_all();
    return true;
}

static gboolean resolution_watch(gpointer)
{
    if (shutting_down.load()) {
        resolution_source_id = 0;
        return G_SOURCE_REMOVE;
    }
    const guint64 requested = requested_dimensions.load();
    if (requested == 0) return G_SOURCE_CONTINUE;
    if (requested == configured_dimensions.load()) {
        if (gst_ready.load()) return G_SOURCE_CONTINUE;
        // 输入短暂改变又恢复原尺寸时，无需销毁仍然可用的管线。
        std::lock_guard<std::mutex> lock(appsrc_mutex);
        if (active_session && active_session->active.load() &&
            active_session->generation == media_generation.load() &&
            requested == requested_dimensions.load()) {
            gst_ready.store(true);
            latest_frame_cv.notify_all();
        }
        return G_SOURCE_CONTINUE;
    }

    static guint64 invalid_dimensions = 0;
    if (requested == invalid_dimensions) return G_SOURCE_CONTINUE;
    std::shared_ptr<const StreamFormat> format = make_stream_format(
        static_cast<guint32>(requested >> 32), static_cast<guint32>(requested));
    if (!format) {
        invalid_dimensions = requested;
        return G_SOURCE_CONTINUE;
    }
    if (!install_stream_format(format)) {
        ROS_ERROR_THROTTLE(5, "Cannot rebuild RTSP media for the new resolution");
    }
    return G_SOURCE_CONTINUE;
}

std::mutex shutdown_mutex;
std::condition_variable shutdown_cv;
bool rtsp_stopped = false;

static gboolean stop_rtsp_on_main_context(gpointer)
{
    gst_running.store(false);
    if (resolution_source_id) {
        g_source_remove(resolution_source_id);
        resolution_source_id = 0;
    }
    if (server_source_id) {
        g_source_remove(server_source_id);
        server_source_id = 0;
    }
    if (server && factory) {
        GstRTSPMountPoints *mounts = gst_rtsp_server_get_mount_points(server);
        gst_rtsp_mount_points_remove_factory(mounts, DEFAULT_MOUNT_POINT);
        g_object_unref(mounts);
    }
    std::shared_ptr<MediaSession> old_session = detach_active_session();
    if (old_session) gst_app_src_end_of_stream(GST_APP_SRC(old_session->source));
    close_rtsp_clients();
    if (old_session) gst_rtsp_media_unprepare(old_session->media);
    if (factory) {
        g_object_unref(factory);
        factory = nullptr;
    }
    if (server) {
        g_object_unref(server);
        server = nullptr;
    }
    if (loop) g_main_loop_quit(loop);
    {
        std::lock_guard<std::mutex> lock(shutdown_mutex);
        rtsp_stopped = true;
    }
    shutdown_cv.notify_all();
    return G_SOURCE_REMOVE;
}

void shutdown_rtsp_server()
{
    shutting_down.store(true);
    streaming_thread_running.store(false);
    gst_ready.store(false);
    latest_frame_cv.notify_all();
    if (gst_thread.joinable()) {
        // 使用 idle source，保证关闭在 GLib 线程执行；不在 ROS 线程重建/关闭媒体。
        g_idle_add(stop_rtsp_on_main_context, nullptr);
        {
            std::unique_lock<std::mutex> lock(shutdown_mutex);
            shutdown_cv.wait(lock, [] { return rtsp_stopped; });
        }
        gst_thread.join();
    } else {
        stop_rtsp_on_main_context(nullptr);
    }
    // 此时 EOS/unprepare 已解除阻塞 push，才等待推流线程退出。
    if (streaming_thread.joinable()) streaming_thread.join();
    // 还需等待 RTSP 内部的 CLIENT/MEDIA 工作线程完成迟到回调，
    // 避免只 join 自建线程后立刻 gst_deinit，造成清理期间访问已释放状态。
    gst_rtsp_thread_pool_cleanup();
    if (loop) {
        g_main_loop_unref(loop);
        loop = nullptr;
    }
}

// -------------------- 初始化 RTSP 服务器 --------------------
bool init_rtsp_server()
{
    gst_init(nullptr, nullptr);
    const guint64 input_size = requested_dimensions.load();
    std::shared_ptr<const StreamFormat> format = make_stream_format(
        static_cast<guint32>(input_size >> 32), static_cast<guint32>(input_size));
    if (!format) return false;

    // 在创建线程前建立 loop，消除启动与退出时 loop 指针的竞争。
    loop = g_main_loop_new(nullptr, FALSE);
    server = gst_rtsp_server_new();
    if (!loop || !server) {
        ROS_ERROR("Failed to create RTSP server/main loop");
        return false;
    }
    g_object_set(server, "service", DEFAULT_RTSP_PORT,
                 "address", g_bind_address.c_str(), nullptr);
    if (!install_stream_format(format)) return false;
    server_source_id = gst_rtsp_server_attach(server, nullptr);
    if (server_source_id == 0) {
        ROS_ERROR("Failed to attach RTSP server to main context");
        return false;
    }

    // 控制检查每100ms一次；每帧只读写宽高，不逐帧重设 caps/重建编码器。
    resolution_source_id = g_timeout_add(100, resolution_watch, nullptr);
    gst_running.store(true);
    gst_thread = std::thread(gst_main_loop);
    ROS_INFO_STREAM("RTSP server bind address: " << g_bind_address);
    ROS_INFO_STREAM("RTSP stream path: rtsp://<jetson_data_link_ip>:"
                    << DEFAULT_RTSP_PORT << DEFAULT_MOUNT_POINT);
    ROS_INFO_STREAM("Stream params: resolution=auto, auto_framerate="
                    << (g_auto_framerate ? "true" : "false")
                    << ", caps/max_fps=" << g_stream_framerate
                    << ", bitrate=" << g_encoder_bitrate << "bps, appsrc_queue=1 frame"
                    << ", rtp_mtu=" << g_rtp_mtu);
    ROS_INFO("Waiting for client connection to initialize pipeline...");
    return true;
}

// -------------------- main --------------------
int main(int argc, char **argv)
{
      if (!verify_hardware()) {
        // std::cerr << "设备验证失败，程序终止\n";
        exit(1);
    }

    if (is_being_traced()){
        exit(1);
    }
    ros::init(argc, argv, "rtsp_streamer");
    ros::NodeHandle nh;
    ros::NodeHandle private_nh("~");

    // 使用私有参数，启动时可以用 _参数名:=值 覆盖默认配置。
    load_stream_params(private_nh);

    // 初始化 image_transport
    it = new image_transport::ImageTransport(nh);

    // 先订阅、处理 ROS 回调并识别首个有效尺寸，再开放 RTSP。
    // 必须 spinOnce：直接在 ros::spin() 前阻塞等待，会永远收不到首帧。
    // 订阅常驻仅保存最新消息；无客户端时不执行颜色转换或硬件编码。
    std::string image_topic = "detection_image_osd";
    private_nh.param("image_topic", image_topic, image_topic);
    image_sub = it->subscribe(image_topic, 1, imageCallback);
    ROS_INFO_STREAM("Subscribed to: " << image_topic << "; waiting for first valid image resolution");
    ros::WallRate wait_rate(50);
    while (ros::ok() && requested_dimensions.load() == 0) {
        ros::spinOnce();
        wait_rate.sleep();
    }
    if (!ros::ok()) {
        image_sub.shutdown();
        delete it;
        it = nullptr;
        return 0;
    }

    if (!init_rtsp_server()) {
        ROS_ERROR("Failed to initialize RTSP server");
        image_sub.shutdown();
        shutdown_rtsp_server();
        delete it;
        it = nullptr;
        gst_deinit();
        return -1;
    }

    // 启动独立推流线程。它会等待客户端连接和 ROS 新帧，不会一启动就空转编码。
    streaming_thread_running.store(true);
    streaming_thread = std::thread(streaming_loop);

    ros::spin();

    // -------------------- 退出时清理 --------------------
    image_sub.shutdown();
    shutdown_rtsp_server();
    {
        std::lock_guard<std::mutex> lock(latest_frame_mutex);
        latest_image_msg.reset();
    }

    if (it) {
        delete it;
        it = nullptr;
    }

    gst_deinit();
    return 0;
}
