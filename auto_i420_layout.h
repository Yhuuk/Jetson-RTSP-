#ifndef AUTO_I420_LAYOUT_H
#define AUTO_I420_LAYOUT_H

#include <cstddef>
#include <cstdint>
#include <cstring>
#include <limits>
#include <string>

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

#endif // AUTO_I420_LAYOUT_H
