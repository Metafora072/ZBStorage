#include "volume_bundle.h"
#include "volume_manager.h"
#include "serializer.h"
#include <algorithm>
#include <array>
#include <cerrno>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>
#include <zlib.h>

namespace volumemanager {
namespace {
using File = std::unique_ptr<FILE, decltype(&std::fclose)>;
using Record = std::array<uint64_t, 4>;
// 与 V4 一样按本机字节序逐字段存储。首条是版本标识、卷号、镜像长度和元文件长度。
// 后续每条对应一个非空数据区间，依次为源编号、源偏移、长度和逻辑卷内偏移。
constexpr uint64_t manifestV1 = 0x5a42504c414e0001ULL;
constexpr size_t recordBytes = 4 * sizeof(uint64_t);

std::string PartPath(const std::string& root, uint64_t id) {
    return root + "/" + std::to_string(id) + ".zst";
}

bool WriteRecord(FILE* out, const Record& r) {
    return std::fwrite(r.data(), 1, recordBytes, out) == recordBytes;
}

bool Finish(File& f) {
    if (std::fflush(f.get()) || ::fsync(::fileno(f.get()))) return false;
    return std::fclose(f.release()) == 0;
}

bool SyncDirectory(const std::string& path) {
    const int fd = ::open(path.c_str(), O_DIRECTORY | O_RDONLY | O_CLOEXEC);
    if (fd < 0) return false;
    const bool ok = ::fsync(fd) == 0;
    return ::close(fd) == 0 && ok;
}

// 只回收本次独占创建的目录。构建期间源路径保持有效，失败可重用原批次。
struct PendingDirectory {
    std::string path;
    bool owned = false;
    ~PendingDirectory() {
        if (owned) {
            std::error_code ec;
            std::filesystem::remove_all(path, ec);
        }
    }
};

File OpenRegular(const std::string& path, uint64_t& bytes) {
    const int fd = ::open(path.c_str(), O_RDONLY | O_NOFOLLOW | O_CLOEXEC | O_NONBLOCK);
    if (fd < 0) return {nullptr, std::fclose};
    struct stat st{};
    if (::fstat(fd, &st) == 0 && S_ISREG(st.st_mode)) {
        bytes = static_cast<uint64_t>(st.st_size);
        if (auto* file = ::fdopen(fd, "rb")) return {file, std::fclose};
    }
    ::close(fd);
    return {nullptr, std::fclose};
}
} // namespace

uint32_t PackReport::ComputeHandoffCrc(uint32_t metadata_crc, uint64_t extent_count) const {
    // 与 V4 一样按本机字节序追加。空列表不调用 crc32(nullptr)，避免重置累计值。
    const auto crc = ::crc32(metadata_crc, reinterpret_cast<const Bytef*>(&extent_count), sizeof(extent_count));
    if (inode_ids.empty()) return crc;
    return ::crc32_z(crc, reinterpret_cast<const Bytef*>(inode_ids.data()), inode_ids.size() * sizeof(uint64_t));
}

ErrorCode VolumeManager::PublishBundle(const std::string& directory, const VolumeMetadata& volume,
                                        const std::vector<PackEntry>& batch, uint32_t& metadata_crc) {
    PendingDirectory tmp{directory + ".building.XXXXXX"};
    if (!::mkdtemp(tmp.path.data())) return ErrorCode::IO_ERROR;
    tmp.owned = true;
    File meta(std::fopen((tmp.path + "/volume.meta").c_str(), "wbx"), std::fclose);
    File plan(std::fopen((tmp.path + "/manifest").c_str(), "wbx"), std::fclose);
    if (!meta || !plan) return ErrorCode::IO_ERROR;
    const uint64_t size = volume.user_data_offset + volume.user_data_size;
    if (!WriteRecord(plan.get(), {manifestV1, volume.volume_id, size, volume.user_data_offset}))
        return ErrorCode::IO_ERROR;

    std::vector<uint8_t> buffer;
    metadata_crc = 0;
    auto append = [&] {
        if (std::fwrite(buffer.data(), 1, buffer.size(), meta.get()) != buffer.size()) return false;
        metadata_crc = ::crc32_z(metadata_crc, buffer.data(), buffer.size());
        return true;
    };
    auto status = Serializer::SerializeVolumeMetadata(volume, buffer);
    if (status != ErrorCode::SUCCESS) return status;
    if (!append()) return ErrorCode::IO_ERROR;
    uint64_t cursor = volume.user_data_offset;
    // 一个暂存段可能被多个条目引用，甚至跨卷。每卷仅为每个源文件建立一个名字。
    std::unordered_map<const StagingFile*, uint64_t> sources;
    auto add = [&](const std::string& path, const StagingRef& file, uint64_t offset, uint64_t length) {
        if (!file || offset > file->bytes || length > file->bytes - offset || length > size - cursor)
            return false;
        if (!length) return file->synced.get() == ErrorCode::SUCCESS;
        const auto [it, inserted] = sources.emplace(file.get(), sources.size());
        if (inserted) {
            const auto link = PartPath(tmp.path, it->second);
            if (::link(path.c_str(), link.c_str()) != 0) return false;
            struct stat st{};
            if (::lstat(link.c_str(), &st) || !S_ISREG(st.st_mode) || st.st_dev != file->device ||
                st.st_ino != file->inode || static_cast<uint64_t>(st.st_size) != file->bytes)
                return false;
        }
        if (!WriteRecord(plan.get(), {it->second, offset, length, cursor})) return false;
        cursor += length;
        return true;
    };

    for (const auto& entry : batch) {
        const auto& m = entry.metadata;
        status = Serializer::SerializeFileMetadata(m, buffer);
        if (status != ErrorCode::SUCCESS) return status;
        if (!append() || cursor != m.offset_in_volume) return ErrorCode::IO_ERROR;
        if (entry.file) {
            const auto& source = entry.segment ? entry.segment->path : entry.staging_path;
            if (!add(source, entry.file, entry.segment_offset, m.compressed_size))
                return ErrorCode::IO_ERROR;
        } else {
            for (const auto& frame : entry.frames)
                if (!add(frame.path, frame.file, 0, frame.compressed_bytes)) return ErrorCode::IO_ERROR;
        }
        if (cursor - m.offset_in_volume != m.compressed_size) return ErrorCode::IO_ERROR;
    }
    if (cursor != size || ::ftello(meta.get()) != static_cast<off_t>(volume.user_data_offset))
        return ErrorCode::SERIALIZATION_ERROR;
    for (const auto& source : sources)
        if (source.first->synced.get() != ErrorCode::SUCCESS) return ErrorCode::IO_ERROR;
    if (!Finish(meta) || !Finish(plan) || !SyncDirectory(tmp.path)) return ErrorCode::IO_ERROR;

    std::string published = directory;
    if (::renameat2(AT_FDCWD, tmp.path.c_str(), AT_FDCWD, directory.c_str(), RENAME_NOREPLACE))
        return errno == EEXIST ? ErrorCode::INVALID_VOLUME_ID : ErrorCode::IO_ERROR;
    tmp.path.swap(published);
    if (!SyncDirectory(temp_dir_)) return ErrorCode::IO_ERROR;
    tmp.owned = false;
    return ErrorCode::SUCCESS;
}

// 检查和刻录使用同一套区间规则。检查模式不打开 .zst，刻录模式用实际读取的 fd 复核。
static ErrorCode WalkVolumeBundle(const std::string& directory, uint64_t volume_id,
                                  const VolumeSink& sink, VolumeBundleInfo& info,
                                  const VolumeBundleInfo* expected) try {
    if (!volume_id || directory.empty() || directory.find('\0') != std::string::npos)
        return ErrorCode::INVALID_PARAMETER;
    uint64_t planBytes, metaBytes;
    auto plan = OpenRegular(directory + "/manifest", planBytes);
    auto meta = OpenRegular(directory + "/volume.meta", metaBytes);
    if (!plan || !meta) return ErrorCode::IO_ERROR;
    Record header{};
    if (planBytes < recordBytes || planBytes % recordBytes ||
        std::fread(header.data(), 1, recordBytes, plan.get()) != recordBytes ||
        header[0] != manifestV1 || header[1] != volume_id || header[3] != metaBytes ||
        metaBytes < VOLUME_METADATA_SIZE || metaBytes > header[2])
        return ErrorCode::INVALID_VOLUME_FORMAT;
    const uint64_t size = header[2];
    if (expected && size != expected->image_size) return ErrorCode::INVALID_VOLUME_FORMAT;
    info = {size, 0, static_cast<uint32_t>(::crc32(0, reinterpret_cast<const Bytef*>(header.data()), recordBytes))};

    VolumeMetadata volume;
    std::vector<uint8_t> block(VOLUME_METADATA_SIZE);
    if (ReadExactAt(::fileno(meta.get()), 0, block.data(), block.size()) != ErrorCode::SUCCESS ||
        Serializer::DeserializeVolumeMetadata(block, volume) != ErrorCode::SUCCESS ||
        !Serializer::ValidateVolumeMetadata(volume) || volume.volume_id != volume_id ||
        volume.user_data_offset != metaBytes || volume.user_data_size != size - metaBytes ||
        size > volume.volume_size) return ErrorCode::INVALID_VOLUME_FORMAT;
    block.resize(sink ? 1 << 20 : 1 << 14);
    auto emit = [&](FILE* file, uint64_t offset, uint64_t count) {
        while (count) {
            const size_t n = std::min<uint64_t>(count, block.size());
            auto ret = ReadExactAt(::fileno(file), offset, block.data(), n);
            if (ret != ErrorCode::SUCCESS) return ret;
            if (file == meta.get()) info.metadata_crc = ::crc32(info.metadata_crc, block.data(), n);
            if (sink) {
                ret = sink(block.data(), n);
                if (ret != ErrorCode::SUCCESS) return ret;
            }
            offset += n;
            count -= n;
        }
        return ErrorCode::SUCCESS;
    };
    auto ret = emit(meta.get(), 0, metaBytes);
    if (ret != ErrorCode::SUCCESS) return ret;
    if (expected && info.metadata_crc != expected->metadata_crc) return ErrorCode::INVALID_VOLUME_FORMAT;
    uint64_t cursor = metaBytes;
    for (uint64_t i = 1; i < planBytes / recordBytes; ++i) {
        Record r{};
        if (std::fread(r.data(), 1, recordBytes, plan.get()) != recordBytes)
            return ErrorCode::IO_ERROR;
        const auto [id, offset, length, target] = r;
        if (target != cursor || !length || length > size - cursor) return ErrorCode::INVALID_VOLUME_FORMAT;
        const auto path = PartPath(directory, id);
        struct stat st {};
        File source(nullptr, std::fclose);
        if (sink) {
            uint64_t bytes;
            source = OpenRegular(path, bytes);
            if (!source || ::fstat(::fileno(source.get()), &st)) return ErrorCode::IO_ERROR;
        } else if (::lstat(path.c_str(), &st)) {
            return ErrorCode::IO_ERROR;
        }
        if (!S_ISREG(st.st_mode) || st.st_size < 0) return ErrorCode::INVALID_VOLUME_FORMAT;
        const auto bytes = static_cast<uint64_t>(st.st_size);
        if (offset > bytes || length > bytes - offset) return ErrorCode::INVALID_VOLUME_FORMAT;
        // ctime 和链接数会随其他卷的交接、释放改变，不能用来判定压缩源变化。
        const std::array<uint64_t, 5> identity{st.st_dev, st.st_ino, bytes,
            static_cast<uint64_t>(st.st_mtim.tv_sec), static_cast<uint64_t>(st.st_mtim.tv_nsec)};
        info.plan_crc = ::crc32(info.plan_crc, reinterpret_cast<const Bytef*>(r.data()), recordBytes);
        info.plan_crc = ::crc32(info.plan_crc, reinterpret_cast<const Bytef*>(identity.data()), sizeof(identity));
        if (sink) {
            ret = emit(source.get(), offset, length);
            if (ret != ErrorCode::SUCCESS) return ret;
        }
        cursor += length;
    }
    if (cursor != size || (expected && info.plan_crc != expected->plan_crc))
        return ErrorCode::INVALID_VOLUME_FORMAT;
    return ErrorCode::SUCCESS;
} catch (const std::bad_alloc&) {
    return ErrorCode::OUT_OF_MEMORY;
} catch (...) {
    return ErrorCode::IO_ERROR;
}

ErrorCode InspectVolumeBundle(const std::string& directory, uint64_t volume_id, VolumeBundleInfo& info) {
    return WalkVolumeBundle(directory, volume_id, {}, info, nullptr);
}

ErrorCode StreamVolumeBundle(const std::string& directory, uint64_t volume_id,
                             const VolumeSink& sink, const VolumeBundleInfo* expected) {
    if (!sink) return ErrorCode::INVALID_PARAMETER;
    VolumeBundleInfo actual;
    return WalkVolumeBundle(directory, volume_id, sink, actual, expected);
}

} // namespace volumemanager
